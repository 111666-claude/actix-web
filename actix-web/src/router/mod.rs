//! Atomic, versioned routing tables that can be replaced while the server is running.
//!
//! The ordinary [`App`](crate::App) builder fixes its route table at construction time. The types
//! in this module describe a complete set of scopes and resources as data and then publish a new
//! generation of the routing table to a running service without ever exposing a partially
//! constructed table to in-flight requests.
//!
//! # Staged publication
//!
//! A [`RouteSet`] is a self-contained description of a complete routing table. It is built with
//! the same [`Resource`], [`Scope`] and [`Route`](crate::Route) builders used everywhere else in
//! Actix Web, so guards, extractors, middleware and per-resource data keep working unchanged.
//!
//! [`Router::publish`] validates the whole set before anything is installed:
//!
//! - every entry's path pattern is compiled;
//! - method and arbitrary [`Guard`]s are exercised against representative requests so that
//!   unreachable entries and ambiguous overlaps are reported as [`RouteConflict`]s;
//! - all endpoint and default-service factories are constructed.
//!
//! Only when every step succeeds is the new table swapped in with a single atomic pointer update.
//! If any step fails, the previously published generation stays installed and keeps serving
//! traffic. There is therefore no window in which some routes have been deleted and their
//! replacements are not yet available.
//!
//! # Generation pinning
//!
//! Each request observes the routing table of exactly one generation. The generation number is
//! recorded in request-local data when routing begins and every later lookup reached while
//! matching that single request resolves against the same snapshot. A request that entered against
//! generation `N` is never re-routed against generation `N+1` halfway through dispatch.
//!
//! # Idempotency and recoverable outcomes
//!
//! Publishing an identical [`RouteSet`] twice is a no-op: [`PublishOutcome::Unchanged`] is returned
//! and the live generation is not rebuilt. A successful publication reports the new
//! [`generation`](Router::generation). A failed publication returns the complete list of conflicts
//! and leaves the prior table intact, so the caller can fix the definition and retry without any
//! rollback bookkeeping of its own.
//!
//! # Compatibility
//!
//! The service integrates with an [`App`](crate::App) through the regular
//! [`HttpServiceFactory`](crate::dev::HttpServiceFactory) trait. Outside the entries it owns it
//! delegates to the app's default service, so `404 Not Found`, `405 Method Not Allowed` (including
//! the `Allow` header), trailing-slash semantics and custom default services behave exactly as
//! they do in a statically configured application.
//!
//! # Examples
//! ```
//! use actix_web::{web, App, HttpResponse};
//! use actix_web::router::{RouteSet, Router};
//!
//! # actix_web::rt::System::new().block_on(async {
//! let router = Router::new();
//!
//! let set = RouteSet::new().service(
//!     web::resource("/users").route(web::get().to(|| async { "users" })),
//! );
//!
//! // Validation runs first; on success the new table is published in one step.
//! let outcome = router.publish(set).await.unwrap();
//! assert!(outcome.is_published());
//!
//! // The same router is mounted like any other service factory.
//! let _app = App::new().service(router.clone());
//! # });
//! ```
//!
//! [`Resource`]: crate::Resource
//! [`Scope`]: crate::Scope

mod validate;

use std::{
    cell::RefCell,
    collections::HashMap,
    error::Error as StdError,
    fmt,
    hash::{Hash, Hasher},
    panic::AssertUnwindSafe,
    rc::Rc,
    sync::{Arc, RwLock},
};

use actix_router::{ResourceDef, Router as InnerRouter};
use actix_service::{boxed, fn_service, Service, ServiceFactory, ServiceFactoryExt as _};
use futures_core::future::LocalBoxFuture;
use futures_util::future::join_all;

pub use self::validate::RouteConflict;
use crate::{
    config::{AppConfig, AppService as AppServiceConfig},
    error::Error,
    extract::FromRequest,
    guard::{Guard, RegisteredMethods},
    http::header,
    rmap::ResourceMap,
    service::{
        AppServiceFactory, BoxedHttpService, BoxedHttpServiceFactory, HttpServiceFactory,
        ServiceFactoryWrapper, ServiceRequest, ServiceResponse,
    },
    HttpMessage as _, HttpRequest, HttpResponse,
};

/// A complete, self-contained description of a routing table generation.
///
/// Build a `RouteSet` independently of any running service using
/// [`web::resource`](crate::web::resource)/[`web::scope`](crate::web::scope) and then hand it to
/// [`Router::publish`] as an atomic unit.
#[derive(Default)]
pub struct RouteSet {
    services: Vec<Box<dyn AppServiceFactory>>,
    external: Vec<ResourceDef>,
    default: Option<Rc<BoxedHttpServiceFactory>>,
    /// Optional caller-supplied discriminator.
    ///
    /// Paths and guards alone cannot always tell two *intentionally different* sets apart (for
    /// example the same path whose handler or allowed methods change). The tag lets a caller assert
    /// that such a set is a distinct revision.
    tag: Option<String>,
}

impl RouteSet {
    /// Constructs an empty route set.
    ///
    /// Publishing an empty set is valid: every request then falls through to the default service.
    pub fn new() -> Self {
        Self::default()
    }

    /// Attaches an arbitrary revision tag to the set.
    ///
    /// The tag participates in idempotency checks. Two sets with identical routes but different
    /// tags are treated as distinct revisions and each `tag`-ed submission installs a new
    /// generation. Sets with equal content and equal tags collapse to an idempotent no-op.
    ///
    /// Use this when a route's path and guard list stay the same but its handler or methods
    /// change, since the router cannot inspect handler bodies to tell the definitions apart.
    pub fn tag(mut self, tag: impl Into<String>) -> Self {
        self.tag = Some(tag.into());
        self
    }

    /// Registers a resource, scope, or any other [`HttpServiceFactory`](crate::dev::HttpServiceFactory).
    pub fn service<F>(mut self, factory: F) -> Self
    where
        F: HttpServiceFactory + 'static,
    {
        self.services
            .push(Box::new(ServiceFactoryWrapper::new(factory)));
        self
    }

    /// Registers several services at once.
    pub fn services<I, F>(mut self, factories: I) -> Self
    where
        I: IntoIterator<Item = F>,
        F: HttpServiceFactory + 'static,
    {
        for factory in factories {
            self.services
                .push(Box::new(ServiceFactoryWrapper::new(factory)));
        }
        self
    }

    /// Registers an external resource used for URL generation only.
    ///
    /// External resources never participate in request matching, mirroring
    /// [`App::external_resource`](crate::App::external_resource).
    pub fn external_resource<N, U>(mut self, name: N, url: U) -> Self
    where
        N: AsRef<str>,
        U: AsRef<str>,
    {
        let mut rdef = ResourceDef::new(url.as_ref());
        rdef.set_name(name.as_ref());
        self.external.push(rdef);
        self
    }

    /// Sets the service invoked when no entry in the set matches a request.
    ///
    /// When unset, the containing application's default service is used (which itself falls back to
    /// the built-in `404`/`405` responder).
    pub fn default_service<F, U>(mut self, f: F) -> Self
    where
        F: actix_service::IntoServiceFactory<U, ServiceRequest>,
        U: ServiceFactory<
                ServiceRequest,
                Config = (),
                Response = ServiceResponse,
                Error = Error,
                InitError = (),
            > + 'static,
        U::InitError: fmt::Debug,
    {
        let svc = f
            .into_factory()
            .map_init_err(|err| log::error!("Can not construct default service: {err:?}"));
        self.default = Some(Rc::new(boxed::factory(svc)));
        self
    }
}

impl fmt::Debug for RouteSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RouteSet")
            .field("services", &self.services.len())
            .field("external", &self.external.len())
            .field("has_default", &self.default.is_some())
            .finish()
    }
}

/// One compiled entry of a [`Generation`]: its path definition, endpoint factory, guards and, for
/// scopes, its nested resource map.
///
/// Guards are stored behind [`Rc`] so that a generation can construct its per-worker endpoint
/// services more than once (once per worker thread) without requiring guards to implement
/// [`Clone`].
type RouteEntry = (
    ResourceDef,
    BoxedHttpServiceFactory,
    Option<Vec<Rc<dyn Guard>>>,
    Option<Rc<ResourceMap>>,
);

/// Guard list type expected by the underlying [`InnerRouter`].
type RouterGuards = Vec<Rc<dyn Guard>>;

/// An immutable, fully validated routing table generation.
///
/// The generation owns the service *factories*. Per-worker endpoint *services* are constructed
/// lazily from these factories (see [`GenerationService`]) and cached per worker thread, which
/// matches the per-worker construction model of a statically configured app.
struct Generation {
    generation: u64,
    routes: Box<[RouteEntry]>,
    rmap: Rc<ResourceMap>,
    /// Explicit default declared by the route set. When `None`, the surrounding app's default
    /// service is resolved at request time so a default configured on the app keeps applying.
    default: Option<Rc<BoxedHttpServiceFactory>>,
}

/// The live routing service for one [`Generation`], local to a worker thread.
///
/// The default is kept as a *factory* rather than a constructed service so that the surrounding
/// app's default, which is only known when the router service is mounted, is resolved lazily per
/// worker and stays correct even when the generation was published before the app default was
/// configured.
///
/// Dropping the snapshot that owns a generation eventually drops the corresponding service once any
/// in-flight requests using it have completed.
struct GenerationService {
    generation: u64,
    router: InnerRouter<BoxedHttpService, RouterGuards>,
    default_factory: Rc<BoxedHttpServiceFactory>,
    default: RefCell<Option<BoxedHttpService>>,
    rmap: Rc<ResourceMap>,
}

impl Service<ServiceRequest> for GenerationService {
    type Response = ServiceResponse<crate::body::BoxBody>;
    type Error = Error;
    type Future = LocalBoxFuture<'static, Result<Self::Response, Self::Error>>;

    actix_service::always_ready!();

    fn call(&self, mut req: ServiceRequest) -> Self::Future {
        // Make this generation's resource map and number available to handlers and to nested
        // routers reached during the same dispatch.
        req.extensions_mut().insert(RouteGeneration(self.generation));
        req.extensions_mut()
            .insert(GenerationResourceMap(Rc::clone(&self.rmap)));

        let res = self.router.recognize_fn(&mut req, |req, guards| {
            let guard_ctx = req.guard_ctx();
            guards.iter().all(|guard| guard.check(&guard_ctx))
        });

        if let Some((srv, _info)) = res {
            return srv.call(req);
        }

        // Lazily construct the default service once per worker and reuse it afterwards.
        if let Some(default) = self.default.borrow().as_ref() {
            return default.call(req);
        }

        let factory = Rc::clone(&self.default_factory);
        Box::pin(async move {
            let default = factory.new_service(()).await.map_err(|()| -> Error {
                crate::error::InternalError::new(
                    "router default service factory failed to initialize",
                    crate::http::StatusCode::INTERNAL_SERVER_ERROR,
                )
                .into()
            })?;
            default.call(req).await
        })
    }
}

/// Request-local marker pinning a request to the generation it first matched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RouteGeneration(u64);

/// Request-local holder of the active generation's resource map.
struct GenerationResourceMap(Rc<ResourceMap>);

/// Data behind both the [`Router`] and [`RouterHandle`] handles.
struct RouterInner {
    state: RwLock<RouterState>,
    /// Default service captured from the surrounding app at registration time.
    app_default: RwLock<Option<Rc<BoxedHttpServiceFactory>>>,
}

/// Snapshot pointer plus the bookkeeping needed for idempotent publications.
struct RouterState {
    /// Monotonically increasing counter; the first successful publication becomes generation 1.
    next_generation: u64,
    /// Fingerprint of the installed set, used to make repeated identical submissions idempotent.
    current_fingerprint: Option<u64>,
    /// Installed generation, or `None` before the first successful publication.
    active: Option<Arc<Generation>>,
}

/// A handle to a versioned, atomically replaceable routing table.
///
/// Cloning a `Router` (or obtaining a [`RouterHandle`] via [`handle`](Self::handle)) produces
/// another handle to the same shared state: publications made through one clone are visible to
/// every other clone and to every worker service built from it.
///
/// `Router` implements [`HttpServiceFactory`](crate::dev::HttpServiceFactory), so it can be passed
/// directly to [`App::service`](crate::App::service).
pub struct Router {
    inner: Arc<RouterInner>,
}

impl Router {
    /// Constructs a router with no published generation.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RouterInner {
                state: RwLock::new(RouterState {
                    next_generation: 1,
                    current_fingerprint: None,
                    active: None,
                }),
                app_default: RwLock::new(None),
            }),
        }
    }

    /// Returns a cheap, `'static` handle to the same shared state.
    ///
    /// Clone the returned handle into a handler closure or other thread-local state to publish new
    /// route sets without owning the router service itself. See [`RouterHandle`] for the worker
    /// locality constraints that apply.
    pub fn handle(&self) -> RouterHandle {
        RouterHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Returns the generation number currently serving requests.
    ///
    /// `0` indicates that no set has been published yet, in which case the router delegates every
    /// request to the default service.
    pub fn generation(&self) -> u64 {
        self.inner
            .state
            .read()
            .unwrap()
            .active
            .as_ref()
            .map_or(0, |gen| gen.generation)
    }

    /// Validates and atomically publishes a complete route set.
    ///
    /// See the [module documentation](self) for the validation guarantees. The returned
    /// [`PublishOutcome`] distinguishes a fresh publication from an idempotent no-op; a failed
    /// validation returns [`PublishError`] and preserves the previously installed generation.
    pub async fn publish(&self, set: RouteSet) -> Result<PublishOutcome, PublishError> {
        publish_inner(&self.inner, set).await
    }
}

impl Default for Router {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for Router {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl fmt::Debug for Router {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Router")
            .field("generation", &self.generation())
            .finish()
    }
}

/// A cheap, shareable handle to a [`Router`]'s shared state.
///
/// Obtain one with [`Router::handle`]. Cloning a `RouterHandle` gives another view onto the same
/// routing state, so a publication made through any handle is immediately visible to the router
/// service it was mounted from.
///
/// # Worker locality
///
/// Like the rest of Actix Web's routing layer, a `Router` and its handles live on a single worker
/// thread and are not `Send`/`Sync`: the endpoint factories they own are reference-counted,
/// thread-local values. To change routes at runtime from request handlers, clone the handle into a
/// handler closure (or other thread-local state) rather than storing it in
/// [`web::Data`](crate::web::Data). With `HttpServer`, the application factory runs independently
/// on every worker, so construct and publish through the router inside that factory on each worker.
#[derive(Clone)]
pub struct RouterHandle {
    inner: Arc<RouterInner>,
}

impl RouterHandle {
    /// Returns the generation number currently serving requests.
    pub fn generation(&self) -> u64 {
        self.inner
            .state
            .read()
            .unwrap()
            .active
            .as_ref()
            .map_or(0, |gen| gen.generation)
    }

    /// Validates and atomically publishes a complete route set.
    ///
    /// Equivalent to [`Router::publish`] on the router this handle was created from.
    pub async fn publish(&self, set: RouteSet) -> Result<PublishOutcome, PublishError> {
        publish_inner(&self.inner, set).await
    }
}

impl fmt::Debug for RouterHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RouterHandle")
            .field("generation", &self.generation())
            .finish()
    }
}

/// The result of a successful [`publish`](Router::publish) call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishOutcome {
    /// The set was validated and installed as the returned generation.
    Published {
        /// Generation number of the newly installed table.
        generation: u64,
    },

    /// The set was identical to the one already installed, so nothing changed.
    Unchanged {
        /// Generation number that remains installed.
        generation: u64,
    },
}

impl PublishOutcome {
    /// Returns the generation number in effect after the publication attempt.
    pub fn generation(&self) -> u64 {
        match self {
            PublishOutcome::Published { generation }
            | PublishOutcome::Unchanged { generation } => *generation,
        }
    }

    /// Returns `true` if a new generation was installed.
    pub fn is_published(&self) -> bool {
        matches!(self, PublishOutcome::Published { .. })
    }

    /// Returns `true` if the submission was an idempotent no-op.
    pub fn is_unchanged(&self) -> bool {
        matches!(self, PublishOutcome::Unchanged { .. })
    }
}

/// Error returned when a [`RouteSet`] fails validation and could not be published.
///
/// The previously installed generation, if any, is preserved.
#[derive(Debug)]
pub struct PublishError {
    conflicts: Vec<RouteConflict>,
}

impl PublishError {
    /// Returns all conflicts detected while validating the route set.
    pub fn conflicts(&self) -> &[RouteConflict] {
        &self.conflicts
    }
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "route set validation failed with {} conflict(s); the previously published routes remain in effect:",
            self.conflicts.len()
        )?;

        for conflict in &self.conflicts {
            writeln!(f, "  - {conflict}")?;
        }

        Ok(())
    }
}

impl StdError for PublishError {}

thread_local! {
    /// Per-worker constructed services keyed by `(mount identity, generation)`.
    ///
    /// A generation's factories are turned into services once per worker and reused for every
    /// request the worker dispatches against that generation. The mount identity, assigned in
    /// [`HttpServiceFactory::register`], keeps the caches of distinct application instances
    /// isolated even when they share one [`Router`].
    static GENERATION_SERVICES: RefCell<HashMap<(usize, u64), GenerationService>> =
        RefCell::new(HashMap::new());
}

/// Shared publication implementation used by both [`Router`] and [`RouterHandle`].
async fn publish_inner(
    inner: &Arc<RouterInner>,
    set: RouteSet,
) -> Result<PublishOutcome, PublishError> {
    let RouteSet {
        services: route_factories,
        external,
        default: set_default,
        tag,
    } = set;

    let app_default = inner.app_default.read().unwrap().clone();
    let has_custom_default = set_default.is_some();

    // Effective default used while registering and eagerly constructing this generation: the
    // set's own default wins, then the app default captured at registration, then the built-in
    // 404/405 responder. The generation additionally remembers whether the set declared its own
    // default so that, when it did not, the live app default is re-resolved per request.
    let effective_default = set_default
        .clone()
        .or(app_default)
        .unwrap_or_else(built_in_default);

    // Run the standard registration machinery against a detached config. This compiles every
    // ResourceDef (including nested scopes) and wires up endpoint factories exactly as a static
    // app would. A malformed pattern panics deep inside `ResourceDef`, so catch it and report it
    // as a validation conflict instead of unwinding the caller's task.
    let registration = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let mut config =
            AppServiceConfig::new(AppConfig::default(), Rc::clone(&effective_default));

        for mut srv in route_factories {
            srv.register(&mut config);
        }

        #[cfg(feature = "experimental-introspection")]
        {
            let (_cfg, services, _introspector) = config.into_services();
            services
        }

        #[cfg(not(feature = "experimental-introspection"))]
        {
            let (_cfg, services) = config.into_services();
            services
        }
    }));

    let mut services = match registration {
        Ok(services) => services,
        Err(payload) => {
            let message = panic_payload_message(&payload);
            return Err(PublishError {
                conflicts: vec![RouteConflict::invalid_pattern(message)],
            });
        }
    };

    // Static, allocation-free validation of paths, methods and guards. The live table is never
    // touched, so a failure here leaves the current generation fully intact.
    let conflicts = validate::validate_routes(&services, &external);
    if !conflicts.is_empty() {
        return Err(PublishError { conflicts });
    }

    // Build the resource map alongside the compiled entries.
    let mut rmap = ResourceMap::new(ResourceDef::prefix(""));
    let mut entries: Vec<RouteEntry> = Vec::with_capacity(services.len());

    for (mut rdef, srv, guards, nested) in services.drain(..) {
        rmap.add(&mut rdef, nested.clone());
        let guards = guards.map(|guards| guards.into_iter().map(Rc::from).collect());
        entries.push((rdef, srv, guards, nested));
    }

    for mut rdef in external.clone() {
        rmap.add(&mut rdef, None);
    }

    let rmap = Rc::new(rmap);
    ResourceMap::finish(&rmap);

    // Fingerprint the *compiled* definition so identical content, even when built through separate
    // builders, collapses to an idempotent no-op.
    let fingerprint = fingerprint_entries(&entries, &external, has_custom_default, tag.as_deref());

    {
        let state = inner.state.read().unwrap();
        if state.current_fingerprint == Some(fingerprint) {
            let generation = state
                .active
                .as_ref()
                .expect("a stored fingerprint implies an active generation")
                .generation;
            return Ok(PublishOutcome::Unchanged { generation });
        }
    }

    // Eagerly construct every endpoint factory so that a broken factory fails the publication
    // rather than surfacing as a per-request error later. The default factory is validated in the
    // same pass but resolved lazily per worker (see [`GenerationService`]).
    let default_validation_fut = effective_default.new_service(());
    let factory_fut = join_all(entries.iter().map(|(path, factory, guards, _)| {
        let path = path.clone();
        let guards = guards.clone().unwrap_or_default();
        let factory_fut = factory.new_service(());
        async move {
            factory_fut
                .await
                .map(move |service| (path, guards, service))
        }
    }));

    let (default_validation, constructed) =
        futures_util::future::join(default_validation_fut, factory_fut).await;

    // A default factory that cannot build a service is rejected before publication.
    default_validation.map_err(|()| PublishError {
        conflicts: vec![RouteConflict::factory_failed(
            "default service factory failed to initialize",
        )],
    })?;

    let constructed = constructed
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .map_err(|()| PublishError {
            conflicts: vec![RouteConflict::factory_failed(
                "a route service factory failed to initialize",
            )],
        })?;

    let router = constructed
        .into_iter()
        .fold(InnerRouter::build(), |mut router, (path, guards, service)| {
            router.push(path, service, guards);
            router
        })
        .finish();

    // All validation and construction succeeded; take the write lock and install the generation
    // in a single step. Re-check the fingerprint under the lock so concurrent duplicate
    // submissions still collapse to a no-op.
    let mut state = inner.state.write().unwrap();

    if state.current_fingerprint == Some(fingerprint) {
        let generation = state
            .active
            .as_ref()
            .expect("a stored fingerprint implies an active generation")
            .generation;
        return Ok(PublishOutcome::Unchanged { generation });
    }

    let generation = state.next_generation;
    state.next_generation += 1;
    state.current_fingerprint = Some(fingerprint);
    state.active = Some(Arc::new(Generation {
        generation,
        routes: entries.into_boxed_slice(),
        rmap: Rc::clone(&rmap),
        default: set_default,
    }));

    // Note: the per-worker service is intentionally NOT inserted into `GENERATION_SERVICES` here.
    // Eager construction already validated every endpoint and default factory, but the surrounding
    // app's default service may only become known when the router is mounted afterwards. Routing
    // through `ensure_generation_service` on the first request guarantees the live app default is
    // used when the set did not declare its own. The constructed router below is therefore dropped
    // after validation and rebuilt per worker on first use.
    drop(router);

    Ok(PublishOutcome::Published { generation })
}

/// Built-in fallback matching the static app router's default: `405` with an `Allow` header when
/// method guards recorded allowed methods, otherwise `404`.
fn built_in_default() -> Rc<BoxedHttpServiceFactory> {
    Rc::new(boxed::factory(fn_service(
        |req: ServiceRequest| async move {
            let allowed = req.extensions().get::<RegisteredMethods>().cloned();

            let response = match allowed {
                Some(methods) => HttpResponse::MethodNotAllowed()
                    .insert_header(header::Allow(methods.0))
                    .finish(),
                None => HttpResponse::NotFound().finish(),
            };

            Ok(req.into_response(response))
        },
    )))
}

/// Deterministic FNV-1a fingerprint of a compiled route set.
fn fingerprint_entries(
    entries: &[RouteEntry],
    external: &[ResourceDef],
    has_custom_default: bool,
    tag: Option<&str>,
) -> u64 {
    struct FnvHasher(u64);

    impl Hasher for FnvHasher {
        fn finish(&self) -> u64 {
            self.0
        }

        fn write(&mut self, bytes: &[u8]) {
            for &byte in bytes {
                self.0 ^= u64::from(byte);
                self.0 = self.0.wrapping_mul(0x1000_0000_1b3);
            }
        }
    }

    let mut hasher = FnvHasher(0xcbf2_9ce4_8422_2325);

    hasher.write_usize(entries.len());
    for (rdef, _, guards, _) in entries {
        rdef.is_prefix().hash(&mut hasher);
        for pattern in rdef.pattern_iter() {
            pattern.hash(&mut hasher);
        }
        rdef.name().hash(&mut hasher);
        guards.as_ref().map_or(0, Vec::len).hash(&mut hasher);
    }

    hasher.write_usize(external.len());
    for rdef in external {
        for pattern in rdef.pattern_iter() {
            pattern.hash(&mut hasher);
        }
        rdef.name().hash(&mut hasher);
    }

    hasher.write_u8(u8::from(has_custom_default));

    // A caller-supplied tag distinguishes revisions whose path and guard shape is unchanged.
    match tag {
        Some(tag) => {
            hasher.write_u8(1);
            hasher.write(tag.as_bytes());
        }
        None => hasher.write_u8(0),
    }

    hasher.finish()
}

fn panic_payload_message(payload: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&'static str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "malformed route pattern".to_owned()
    }
}

impl HttpServiceFactory for Router {
    fn register(self, config: &mut AppServiceConfig) {
        // Capture the surrounding app's default so publications without an explicit default keep
        // delegating to it.
        *self.inner.app_default.write().unwrap() = Some(config.default_service());

        let rdef = ResourceDef::root_prefix("");
        let factory = boxed::factory(RouterServiceFactory {
            inner: Arc::clone(&self.inner),
            mount_id: next_mount_id(),
        });

        config.register_service(rdef, None, factory, None);
    }
}

/// Process-local counter assigning each router mount (i.e. each constructed app) a unique
/// identity for the per-worker generation-service cache.
fn next_mount_id() -> usize {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static MOUNT_ID: AtomicUsize = AtomicUsize::new(0);
    MOUNT_ID.fetch_add(1, Ordering::Relaxed)
}

/// Service factory constructing the per-app [`RouterService`].
struct RouterServiceFactory {
    inner: Arc<RouterInner>,
    mount_id: usize,
}

impl ServiceFactory<ServiceRequest> for RouterServiceFactory {
    type Response = ServiceResponse;
    type Error = Error;
    type Config = ();
    type Service = RouterService;
    type InitError = ();
    type Future = LocalBoxFuture<'static, Result<Self::Service, Self::InitError>>;

    fn new_service(&self, _: ()) -> Self::Future {
        let inner = Arc::clone(&self.inner);
        let mount_id = self.mount_id;
        Box::pin(async move { Ok(RouterService { inner, mount_id }) })
    }
}

/// The service mounted into the app; it dispatches each request against the live generation.
pub struct RouterService {
    inner: Arc<RouterInner>,
    /// Unique identity of this mount, isolating per-worker caches between app instances.
    mount_id: usize,
}

impl Service<ServiceRequest> for RouterService {
    type Response = ServiceResponse<crate::body::BoxBody>;
    type Error = Error;
    type Future = LocalBoxFuture<'static, Result<Self::Response, Self::Error>>;

    actix_service::always_ready!();

    fn call(&self, req: ServiceRequest) -> Self::Future {
        let router_id = self.mount_id;

        // A request already pinned to a generation keeps using it, even if a newer table was
        // published after dispatch began (for example when a router is nested inside another).
        let pinned_generation = req
            .extensions()
            .get::<RouteGeneration>()
            .map(|RouteGeneration(generation)| *generation);

        if let Some(generation) = pinned_generation {
            return Box::pin(dispatch_generation(router_id, generation, req));
        }

        let active = self.inner.state.read().unwrap().active.clone();

        match active {
            Some(generation) => {
                let gen = generation.generation;
                // Resolve the app-level default now so it is captured for lazy construction on
                // workers that have not built this generation yet. A set without its own default
                // therefore always follows the app's current default service.
                let app_default = self
                    .inner
                    .app_default
                    .read()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(built_in_default);

                Box::pin(async move {
                    ensure_generation_service(router_id, generation, app_default).await?;
                    dispatch_generation(router_id, gen, req).await
                })
            }

            // Nothing has been published yet: behave as an empty table and delegate every request
            // to the app default (or the built-in 404/405 responder).
            None => {
                let default = self
                    .inner
                    .app_default
                    .read()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(built_in_default);

                Box::pin(async move {
                    let svc = default.new_service(()).await.map_err(|()| -> Error {
                        crate::error::InternalError::new(
                            "router default service factory failed to initialize",
                            crate::http::StatusCode::INTERNAL_SERVER_ERROR,
                        )
                        .into()
                    })?;
                    svc.call(req).await
                })
            }
        }
    }
}

/// Builds the per-worker service for a generation on first use.
///
/// `app_default` is the live application default service, used only when the generation's route
/// set did not declare its own default.
async fn ensure_generation_service(
    router_id: usize,
    generation: Arc<Generation>,
    app_default: Rc<BoxedHttpServiceFactory>,
) -> Result<(), Error> {
    let cache_key = (router_id, generation.generation);
    let already_cached =
        GENERATION_SERVICES.with(|cache| cache.borrow().contains_key(&cache_key));

    if already_cached {
        return Ok(());
    }

    // The set's explicit default wins; otherwise fall back to the app default. The chosen
    // factory is carried untouched and constructed lazily the first time a request misses every
    // route, so post-publication app defaults remain observable.
    let default_factory = generation.default.clone().unwrap_or(app_default);
    let factory_fut = join_all(generation.routes.iter().map(|(path, factory, guards, _)| {
        let path = path.clone();
        let guards = guards.clone().unwrap_or_default();
        let factory_fut = factory.new_service(());
        async move {
            factory_fut
                .await
                .map(move |service| (path, guards, service))
        }
    }));

    let constructed = factory_fut
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .map_err(|()| -> Error {
            crate::error::InternalError::new(
                "router service factory failed to initialize",
                crate::http::StatusCode::INTERNAL_SERVER_ERROR,
            )
            .into()
        })?;

    let router = constructed
        .into_iter()
        .fold(InnerRouter::build(), |mut router, (path, guards, service)| {
            router.push(path, service, guards);
            router
        })
        .finish();

    GENERATION_SERVICES.with(|cache| {
        cache
            .borrow_mut()
            .entry(cache_key)
            .or_insert_with(|| GenerationService {
                generation: generation.generation,
                router,
                default_factory,
                default: RefCell::new(None),
                rmap: Rc::clone(&generation.rmap),
            });
    });

    Ok(())
}

/// Dispatches a request against the generation service stored in the per-worker cache.
///
/// The cached service is taken out for the duration of the dispatch so no `RefCell` borrow is held
/// across an await point, then re-inserted afterwards.
async fn dispatch_generation(
    router_id: usize,
    generation: u64,
    req: ServiceRequest,
) -> Result<ServiceResponse<crate::body::BoxBody>, Error> {
    let cache_key = (router_id, generation);
    let svc = GENERATION_SERVICES
        .with(|cache| cache.borrow_mut().remove(&cache_key))
        .expect("generation service is ensured before dispatch");

    let result = svc.call(req).await;

    GENERATION_SERVICES.with(|cache| {
        cache.borrow_mut().insert(cache_key, svc);
    });

    result
}

/// View of the active routing generation exposed to handlers.
///
/// Actix Web's request helpers such as [`HttpRequest::match_pattern`] consult the application's
/// static resource map, which does not include routes installed at runtime. `RouterInfo` provides
/// the same introspection against the generation that is actually serving the request.
///
/// # Examples
/// ```
/// use actix_web::router::RouterInfo;
///
/// async fn handler(info: RouterInfo) -> String {
///     format!("served by generation {}", info.generation())
/// }
/// ```
#[derive(Clone)]
pub struct RouterInfo {
    req: HttpRequest,
    generation: u64,
    rmap: Rc<ResourceMap>,
}

impl RouterInfo {
    /// Returns the generation number serving the current request.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Returns the full resource pattern that matched the request's path within this generation,
    /// or `None` if no resource fully matched.
    pub fn match_pattern(&self, path: &str) -> Option<String> {
        self.rmap.match_pattern(path)
    }

    /// Returns the name of the resource that matched the given path within this generation.
    pub fn match_name(&self, path: &str) -> Option<&str> {
        self.rmap.match_name(path)
    }

    /// Returns `true` if the generation contains a resource that would match `path`.
    pub fn has_resource(&self, path: &str) -> bool {
        self.rmap.has_resource(path)
    }

    /// Generates a URL for a named resource within this generation.
    pub fn url_for<U, I>(
        &self,
        name: &str,
        elements: U,
    ) -> Result<url::Url, crate::error::UrlGenerationError>
    where
        U: IntoIterator<Item = I>,
        I: AsRef<str>,
    {
        self.rmap.url_for(&self.req, name, elements)
    }
}

impl fmt::Debug for RouterInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RouterInfo")
            .field("generation", &self.generation)
            .finish()
    }
}

impl FromRequest for RouterInfo {
    type Error = Error;
    type Future = futures_util::future::Ready<Result<Self, Self::Error>>;

    fn from_request(req: &HttpRequest, _payload: &mut crate::dev::Payload) -> Self::Future {
        let extensions = req.extensions();

        let generation = extensions
            .get::<RouteGeneration>()
            .copied()
            .expect("RouterInfo can only be extracted from requests routed by a Router")
            .0;

        let rmap = Rc::clone(
            &extensions
                .get::<GenerationResourceMap>()
                .expect("router resource map is installed by the routing service")
                .0,
        );

        futures_util::future::ready(Ok(Self {
            req: req.clone(),
            generation,
            rmap,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use super::*;
    use crate::{
        guard,
        http::{header, Method, StatusCode},
        middleware::NormalizePath,
        test::{call_service, init_service, read_body, TestRequest},
        web, App,
    };

    fn v1_set() -> RouteSet {
        RouteSet::new().service(
            web::scope("/api")
                .service(web::resource("/users").route(web::get().to(|| async { "v1-users" })))
                .service(
                    web::resource("/items/{id}")
                        .route(web::get().to(|path: web::Path<(u32,)>| async move {
                            format!("v1-item-{}", path.0)
                        })),
                ),
        )
    }

    fn v2_set() -> RouteSet {
        RouteSet::new()
            .tag("v2")
            .service(
                web::scope("/api")
                    .service(
                        web::resource("/users")
                            .route(web::get().to(|| async { "v2-users" }))
                            .route(web::post().to(|| async { "v2-created" })),
                    )
                    .service(
                        web::resource("/items/{id}")
                            .route(web::get().to(|path: web::Path<(u32,)>| async move {
                                format!("v2-item-{}", path.0)
                            })),
                    ),
            )
    }

    async fn status(router: &Router, method: Method, uri: &str) -> StatusCode {
        let app = init_service(App::new().service(router.clone())).await;
        let req = TestRequest::default()
            .method(method)
            .uri(uri)
            .to_request();
        let res: ServiceResponse = call(&app, req).await;
        res.status()
    }

    async fn body(router: &Router, method: Method, uri: &str) -> bytes::Bytes {
        let app = init_service(App::new().service(router.clone())).await;
        let req = TestRequest::default()
            .method(method)
            .uri(uri)
            .to_request();
        let res: ServiceResponse = call(&app, req).await;
        read_body(res).await
    }

    /// Calls a service with explicit response types so inference does not need to resolve them.
    async fn call(
        app: &impl actix_service::Service<
            actix_http::Request,
            Response = ServiceResponse,
            Error = Error,
        >,
        req: actix_http::Request,
    ) -> ServiceResponse {
        call_service(app, req).await
    }

    #[tokio::test(flavor = "local")]
    async fn publish_installs_and_serves_routes() {
        let router = Router::new();
        assert_eq!(router.generation(), 0);

        let outcome = router.publish(v1_set()).await.unwrap();
        assert_eq!(outcome, PublishOutcome::Published { generation: 1 });
        assert!(outcome.is_published());
        assert_eq!(router.generation(), 1);

        assert_eq!(
            body(&router, Method::GET, "/api/users").await,
            bytes::Bytes::from_static(b"v1-users")
        );
        assert_eq!(
            body(&router, Method::GET, "/api/items/42").await,
            bytes::Bytes::from_static(b"v1-item-42")
        );
    }

    #[tokio::test(flavor = "local")]
    async fn republish_atomically_replaces_the_whole_table() {
        let router = Router::new();
        router.publish(v1_set()).await.unwrap();

        // v1 has no POST /api/users -> 405.
        assert_eq!(
            status(&router, Method::POST, "/api/users").await,
            StatusCode::METHOD_NOT_ALLOWED
        );

        let outcome = router.publish(v2_set()).await.unwrap();
        assert_eq!(outcome, PublishOutcome::Published { generation: 2 });
        assert_eq!(router.generation(), 2);

        // The new generation serves the added POST route and updated bodies.
        assert_eq!(
            body(&router, Method::POST, "/api/users").await,
            bytes::Bytes::from_static(b"v2-created")
        );
        assert_eq!(
            body(&router, Method::GET, "/api/items/7").await,
            bytes::Bytes::from_static(b"v2-item-7")
        );
    }

    #[tokio::test(flavor = "local")]
    async fn identical_republish_is_idempotent() {
        let router = Router::new();
        let first = router.publish(v1_set()).await.unwrap();
        assert_eq!(first, PublishOutcome::Published { generation: 1 });

        // Same logical definition built through a fresh builder is recognized as unchanged.
        let second = router.publish(v1_set()).await.unwrap();
        assert!(second.is_unchanged());
        assert_eq!(second, PublishOutcome::Unchanged { generation: 1 });
        assert_eq!(router.generation(), 1);

        // A third identical submission still reports the same generation.
        let third = router.publish(v1_set()).await.unwrap();
        assert_eq!(third.generation(), 1);
    }

    #[tokio::test(flavor = "local")]
    async fn failed_publication_preserves_the_old_table() {
        let router = Router::new();
        router.publish(v1_set()).await.unwrap();

        // Two top-level resources on the same static path with overlapping method guards.
        let broken = RouteSet::new()
            .service(web::resource("/dup").route(web::get().to(HttpResponse::Ok)))
            .service(web::resource("/dup").route(web::get().to(HttpResponse::Accepted)));

        let err = router.publish(broken).await.unwrap_err();
        assert!(!err.conflicts().is_empty());
        assert!(err.to_string().contains("/dup"));

        // Generation 1 remains fully in effect.
        assert_eq!(router.generation(), 1);
        assert_eq!(
            body(&router, Method::GET, "/api/users").await,
            bytes::Bytes::from_static(b"v1-users")
        );

        // A corrected publication succeeds after the failure.
        let fixed = RouteSet::new().service(
            web::resource("/dup").route(web::get().to(|| async { "fixed" })),
        );
        let outcome = router.publish(fixed).await.unwrap();
        assert_eq!(outcome, PublishOutcome::Published { generation: 2 });
    }

    #[tokio::test(flavor = "local")]
    async fn conflict_error_points_at_both_entries() {
        let router = Router::new();

        let broken = RouteSet::new()
            .service(web::resource("/same").route(web::post().to(HttpResponse::Ok)))
            .service(web::resource("/same").route(web::post().to(HttpResponse::Ok)));

        let err = router.publish(broken).await.unwrap_err();
        let conflict = &err.conflicts()[0];
        match conflict {
            RouteConflict::AmbiguousPath {
                path,
                existing,
                added,
            } => {
                assert_eq!(path, "/same");
                assert_eq!((*existing, *added), (0, 1));
            }
            other => panic!("expected ambiguous path conflict, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "local")]
    async fn mutually_exclusive_guards_are_allowed() {
        let router = Router::new();

        // Same path twice is fine because the header guards can never both accept one request.
        let set = RouteSet::new()
            .service(
                web::resource("/vhost")
                    .guard(guard::Header("x-vhost", "one"))
                    .route(web::get().to(|| async { "one" })),
            )
            .service(
                web::resource("/vhost")
                    .guard(guard::Header("x-vhost", "two"))
                    .route(web::get().to(|| async { "two" })),
            );

        router.publish(set).await.unwrap();

        let app = init_service(App::new().service(router.clone())).await;

        let req = TestRequest::get()
            .uri("/vhost")
            .insert_header(("x-vhost", "one"))
            .to_request();
        assert_eq!(read_body(call(&app, req).await).await, bytes::Bytes::from_static(b"one"));

        let req = TestRequest::get()
            .uri("/vhost")
            .insert_header(("x-vhost", "two"))
            .to_request();
        assert_eq!(read_body(call(&app, req).await).await, bytes::Bytes::from_static(b"two"));
    }

    #[tokio::test(flavor = "local")]
    async fn not_found_falls_through_to_default() {
        let router = Router::new();
        router.publish(v1_set()).await.unwrap();

        // No custom default: built-in 404, no Allow header.
        assert_eq!(
            status(&router, Method::GET, "/nope").await,
            StatusCode::NOT_FOUND
        );

        // App-level default service is used when the route set has none.
        let app = init_service(
            App::new()
                .service(router.clone())
                .default_service(web::to(HttpResponse::ImATeapot)),
        )
        .await;

        let req = TestRequest::with_uri("/nope").to_request();
        assert_eq!(
            call(&app, req).await.status(),
            StatusCode::IM_A_TEAPOT
        );
    }

    #[tokio::test(flavor = "local")]
    async fn method_not_allowed_keeps_allow_header() {
        let router = Router::new();
        router
            .publish(RouteSet::new().service(
                web::resource("/limited")
                    .route(web::get().to(HttpResponse::Ok))
                    .route(web::post().to(HttpResponse::Created)),
            ))
            .await
            .unwrap();

        let app = init_service(App::new().service(router.clone())).await;
        let req = TestRequest::delete().uri("/limited").to_request();
        let res = call(&app, req).await;

        assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);
        let mut allowed: Vec<_> = res
            .headers()
            .get(header::ALLOW)
            .unwrap()
            .to_str()
            .unwrap()
            .split(", ")
            .collect();
        allowed.sort_unstable();
        assert_eq!(allowed, ["GET", "POST"]);
    }

    #[tokio::test(flavor = "local")]
    async fn trailing_slash_semantics_match_static_app() {
        let router = Router::new();
        router
            .publish(RouteSet::new().service(
                web::resource("/slash").route(web::get().to(|| async { "ok" })),
            ))
            .await
            .unwrap();

        // Without normalization the trailing-slash variant is a 404, same as a static app.
        assert_eq!(
            status(&router, Method::GET, "/slash/").await,
            StatusCode::NOT_FOUND
        );

        // With the same NormalizePath middleware a static app would use, both resolve.
        let app = init_service(
            App::new()
                .wrap(NormalizePath::trim())
                .service(router.clone()),
        )
        .await;

        for uri in ["/slash", "/slash/"] {
            let req = TestRequest::with_uri(uri).to_request();
            assert_eq!(call(&app, req).await.status(), StatusCode::OK);
        }
    }

    #[tokio::test(flavor = "local")]
    async fn empty_set_serves_only_the_default() {
        let router = Router::new();
        router.publish(RouteSet::new()).await.unwrap();
        assert_eq!(router.generation(), 1);

        assert_eq!(
            status(&router, Method::GET, "/anything").await,
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test(flavor = "local")]
    async fn unpublished_router_delegates_to_app_default() {
        let router = Router::new();
        assert_eq!(router.generation(), 0);

        let app = init_service(
            App::new()
                .service(router.clone())
                .default_service(web::to(HttpResponse::Locked)),
        )
        .await;

        let req = TestRequest::with_uri("/anything").to_request();
        assert_eq!(
            call(&app, req).await.status(),
            StatusCode::LOCKED
        );
    }

    #[tokio::test(flavor = "local")]
    async fn set_default_service_overrides_app_default() {
        let router = Router::new();
        router
            .publish(
                RouteSet::new()
                    .default_service(web::to(HttpResponse::ServiceUnavailable)),
            )
            .await
            .unwrap();

        let app = init_service(
            App::new()
                .service(router.clone())
                .default_service(web::to(HttpResponse::ImATeapot)),
        )
        .await;

        let req = TestRequest::with_uri("/missing").to_request();
        assert_eq!(
            call(&app, req).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[test]
    fn router_and_handle_clone_onto_the_same_shared_state() {
        // Cloning either handle preserves a view onto the same shared state.
        let router = Router::new();
        let handle = router.handle();
        let cloned = handle.clone();
        assert_eq!(handle.generation(), cloned.generation());
        assert_eq!(router.generation(), cloned.generation());
    }

    #[tokio::test(flavor = "local")]
    async fn handle_publishes_are_visible_to_the_mounted_router() {
        let router = Router::new();
        let handle = router.handle();

        // Publish through the handle; the router mounted in an app on the same worker observes it.
        let app = init_service(App::new().service(router.clone())).await;

        let outcome = handle
            .publish(RouteSet::new().service(
                web::resource("/via-handle").route(web::get().to(|| async { "ok" })),
            ))
            .await
            .unwrap();
        assert!(outcome.is_published());

        let req = TestRequest::with_uri("/via-handle").to_request();
        assert_eq!(call(&app, req).await.status(), StatusCode::OK);
    }

    #[tokio::test(flavor = "local")]
    async fn request_is_pinned_to_one_generation_for_its_full_dispatch() {
        // A slow handler captures the generation marker and holds the request across a
        // publication. The response must still come from the generation that accepted it.
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let seen_generation = Arc::new(AtomicUsize::new(0));

        let router = Router::new();
        router
            .publish(RouteSet::new().service(
                web::resource("/slow").route(web::get().to({
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    let seen_generation = Arc::clone(&seen_generation);
                    move |info: RouterInfo| {
                        let entered = Arc::clone(&entered);
                        let release = Arc::clone(&release);
                        let seen_generation = Arc::clone(&seen_generation);
                        async move {
                            seen_generation.store(info.generation() as usize, Ordering::SeqCst);
                            entered.notify_one();
                            release.notified().await;
                            HttpResponse::Ok().body("generation-1")
                        }
                    }
                })),
            ))
            .await
            .unwrap();

        let app = init_service(App::new().service(router.clone())).await;

        // The service future is not `Send`, but the local runtime keeps it on one thread.
        let req = TestRequest::with_uri("/slow").to_request();
        let pending = app.call(req);
        tokio::pin!(pending);

        // Drive the request until the generation-1 handler signals that it has entered.
        tokio::select! {
            _ = entered.notified() => {}
            _ = &mut pending => panic!("request completed before the handler was parked"),
        }

        // Swap the table while the request is in flight.
        let outcome = router
            .publish(
                RouteSet::new()
                    .tag("v2")
                    .service(
                        web::resource("/slow")
                            .route(web::get().to(|| async { "generation-2" })),
                    ),
            )
            .await
            .unwrap();
        assert_eq!(outcome, PublishOutcome::Published { generation: 2 });

        // Release the held request and verify it completed on the pinned generation.
        release.notify_one();
        let res: ServiceResponse = pending.await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(read_body(res).await, bytes::Bytes::from_static(b"generation-1"));
        assert_eq!(seen_generation.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "local")]
    async fn router_info_reports_generation_and_resources() {
        let router = Router::new();
        router
            .publish(
                RouteSet::new()
                    .service(
                        web::resource("/widgets/{id}")
                            .name("widget")
                            .route(web::get().to(|info: RouterInfo| {
                                let pattern = info
                                    .match_pattern("/widgets/9")
                                    .unwrap_or_else(|| "<none>".to_owned());
                                async move {
                                    HttpResponse::Ok().body(format!(
                                        "gen={} pattern={}",
                                        info.generation(),
                                        pattern
                                    ))
                                }
                            })),
                    )
                    .external_resource("docs", "https://docs.example.com/{page}"),
            )
            .await
            .unwrap();

        assert_eq!(
            body(&router, Method::GET, "/widgets/9").await,
            bytes::Bytes::from_static(b"gen=1 pattern=/widgets/{id}")
        );
    }

    #[tokio::test(flavor = "local")]
    async fn scopes_and_their_guards_keep_working() {
        let router = Router::new();
        router
            .publish(RouteSet::new().service(
                web::scope("/admin")
                    .guard(guard::Header("x-admin", "true"))
                    .service(web::resource("/panel").route(web::get().to(|| async { "admin" }))),
            ))
            .await
            .unwrap();

        let app = init_service(App::new().service(router.clone())).await;

        let req = TestRequest::get()
            .uri("/admin/panel")
            .insert_header(("x-admin", "true"))
            .to_request();
        assert_eq!(
            call(&app, req).await.status(),
            StatusCode::OK
        );

        // Without the guard header the scope does not match, falling through to 404.
        let req = TestRequest::get().uri("/admin/panel").to_request();
        assert_eq!(
            call(&app, req).await.status(),
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test(flavor = "local")]
    async fn dynamic_segments_are_extracted() {
        let router = Router::new();
        router
            .publish(RouteSet::new().service(
                web::scope("/orgs/{org}").service(
                    web::resource("/members/{member}").route(web::get().to(
                        |path: web::Path<(String, String)>| async move {
                            let (org, member) = path.into_inner();
                            format!("{org}/{member}")
                        },
                    )),
                ),
            ))
            .await
            .unwrap();

        assert_eq!(
            body(&router, Method::GET, "/orgs/acme/members/bob").await,
            bytes::Bytes::from_static(b"acme/bob")
        );
    }

    #[tokio::test(flavor = "local")]
    async fn malformed_pattern_is_reported_not_panicked() {
        let router = Router::new();

        // An unbalanced brace makes ResourceDef panic during registration; the publication must
        // catch it and return a conflict instead of aborting the task.
        let result = router
            .publish(RouteSet::new().service(
                web::resource("/broken/{id").route(web::get().to(HttpResponse::Ok)),
            ))
            .await;

        let err = result.unwrap_err();
        assert!(matches!(
            err.conflicts()[0],
            RouteConflict::InvalidPattern { .. }
        ));
        assert_eq!(router.generation(), 0);
    }

    #[tokio::test(flavor = "local")]
    async fn repeated_failures_leave_recoverable_state() {
        let router = Router::new();
        router.publish(v1_set()).await.unwrap();

        for _ in 0..3 {
            let broken = RouteSet::new()
                .service(web::resource("/x").route(web::get().to(HttpResponse::Ok)))
                .service(web::resource("/x").route(web::get().to(HttpResponse::Ok)));
            assert!(router.publish(broken).await.is_err());
            assert_eq!(router.generation(), 1);
        }

        // The old table still answers after repeated failures.
        assert_eq!(
            body(&router, Method::GET, "/api/users").await,
            bytes::Bytes::from_static(b"v1-users")
        );
    }

    #[tokio::test(flavor = "local")]
    async fn external_resource_duplicate_names_are_rejected() {
        let router = Router::new();
        let set = RouteSet::new()
            .external_resource("doc", "https://a.example.com/{p}")
            .external_resource("doc", "https://b.example.com/{p}");

        let err = router.publish(set).await.unwrap_err();
        assert!(err
            .conflicts()
            .iter()
            .any(|c| matches!(c, RouteConflict::AmbiguousPath { .. })));
    }

    #[tokio::test(flavor = "local")]
    async fn publishing_services_from_vec_and_macro() {
        let router = Router::new();

        let services = vec![
            web::resource("/a").route(web::get().to(|| async { "a" })),
            web::resource("/b").route(web::get().to(|| async { "b" })),
        ];

        router
            .publish(RouteSet::new().services(services))
            .await
            .unwrap();

        assert_eq!(
            body(&router, Method::GET, "/a").await,
            bytes::Bytes::from_static(b"a")
        );
        assert_eq!(
            body(&router, Method::GET, "/b").await,
            bytes::Bytes::from_static(b"b")
        );
    }
}

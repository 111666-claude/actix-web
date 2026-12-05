//! Websocket integration.
//!
//! # Examples
//!
//! ```no_run
//! use actix::{Actor, StreamHandler};
//! use actix_web::{get, web, App, Error, HttpRequest, HttpResponse, HttpServer};
//! use actix_web_actors::ws;
//!
//! /// Define Websocket actor
//! struct MyWs;
//!
//! impl Actor for MyWs {
//!     type Context = ws::WebsocketContext<Self>;
//! }
//!
//! /// Handler for ws::Message message
//! impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for MyWs {
//!     fn handle(&mut self, msg: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
//!         match msg {
//!             Ok(ws::Message::Ping(msg)) => ctx.pong(&msg),
//!             Ok(ws::Message::Text(text)) => ctx.text(text),
//!             Ok(ws::Message::Binary(bin)) => ctx.binary(bin),
//!             _ => (),
//!         }
//!     }
//! }
//!
//! #[get("/ws")]
//! async fn websocket(req: HttpRequest, stream: web::Payload) -> Result<HttpResponse, Error> {
//!     ws::start(MyWs, &req, stream)
//! }
//!
//! const MAX_FRAME_SIZE: usize = 16_384; // 16KiB
//!
//! #[get("/custom-ws")]
//! async fn custom_websocket(req: HttpRequest, stream: web::Payload) -> Result<HttpResponse, Error> {
//!     // Create a Websocket session with a specific max frame size, and protocols.
//!     ws::WsResponseBuilder::new(MyWs, &req, stream)
//!         .frame_size(MAX_FRAME_SIZE)
//!         .protocols(&["A", "B"])
//!         .start()
//! }
//!
//! #[actix_web::main]
//! async fn main() -> std::io::Result<()> {
//!     HttpServer::new(|| {
//!             App::new()
//!                 .service(websocket)
//!                 .service(custom_websocket)
//!         })
//!         .bind(("127.0.0.1", 8080))?
//!         .run()
//!         .await
//! }
//! ```
//!
//! # Message lifecycle and pipelines
//!
//! The default pipeline ([`Pipeline::Stateful`]) runs explicit handshake-negotiation,
//! fragment-reassembly and close state machines:
//!
//! * A fragmented text/binary message is reassembled and delivered to the actor as a
//!   single [`Message::Text`] / [`Message::Binary`] exactly once. Raw
//!   [`Message::Continuation`] items are only emitted by the legacy pipeline.
//! * [`Message::Ping`], [`Message::Pong`] and [`Message::Close`] frames may be
//!   interleaved between fragments; they are delivered independently and never appended
//!   to the reassembled content.
//! * Close handling is idempotent: the session sends at most one close code. A close that
//!   arrives before the final fragment abandons the partial message. Protocol violations
//!   are mapped to their RFC 6455 codes (for example an oversized message →
//!   [`CloseCode::Size`] `1009`), while an actor's own [`WebsocketContext::close`] uses
//!   the actor-provided reason (typically [`CloseCode::Error`] `1011`); the two are no
//!   longer collapsed into one result.
//!
//! The legacy frame-passthrough pipeline ([`Pipeline::Legacy`]) keeps the historical
//! behavior, including individual continuation items and actor-owned close mapping. It is
//! available per session via [`WsResponseBuilder::legacy`] /
//! [`WsResponseBuilder::pipeline`], and process-wide at runtime via
//! [`set_default_pipeline`] (rollback without restart; the `ACTIX_WS_PIPELINE`
//! environment variable sets the initial default). Handshake clients may advertise a
//! pipeline generation with the `Sec-WebSocket-Pipeline` header; an unknown version
//! degrades explicitly to the legacy pipeline. See the [`pipeline`] module for the full
//! precedence and coexistence rules.
//!

use std::{
    cell::RefCell,
    collections::VecDeque,
    future::Future,
    io, mem,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

use actix::{
    dev::{
        AsyncContextParts, ContextFut, ContextParts, Envelope, Mailbox, StreamHandler, ToEnvelope,
    },
    fut::ActorFuture,
    Actor, ActorContext, ActorState, Addr, AsyncContext, Handler, Message as ActixMessage,
    SpawnHandle,
};
use actix_http::ws::{
    hash_key,
    session::{CloseGate, WsSession},
    Codec,
};
pub use actix_http::ws::{CloseCode, CloseReason, Frame, HandshakeError, Message, ProtocolError};
use actix_web::{
    error::{Error, PayloadError},
    http::{
        header::{self, HeaderValue},
        Method, StatusCode,
    },
    HttpRequest, HttpResponse, HttpResponseBuilder,
};
use bytes::{Bytes, BytesMut};
use bytestring::ByteString;
use futures_core::Stream;
use pin_project_lite::pin_project;
use tokio::sync::oneshot;
use tokio_util::codec::{Decoder as _, Encoder as _};

pub mod pipeline;

pub use self::pipeline::{
    apply_response_header, default_pipeline, negotiate, set_default_pipeline, ClientVersion,
    DegradeReason, Negotiation, Pipeline,
};

/// Shared close state between the input stream and the output encoder of one session.
///
/// The actor bridge drives both halves inside one poll task (the response body future
/// polls the actor context, which polls the input stream), so an `Rc<RefCell<_>>` is
/// sufficient and keeps the state machine single-threaded with the rest of the bridge.
#[derive(Clone, Debug, Default)]
struct CloseHub(Rc<RefCell<CloseGate>>);

impl CloseHub {
    fn new() -> Self {
        Self(Rc::new(RefCell::new(CloseGate::new())))
    }

    fn with<T>(&self, f: impl FnOnce(&mut CloseGate) -> T) -> T {
        f(&mut self.0.borrow_mut())
    }
}

/// Per-session pipeline configuration resolved from the builder and negotiation.
#[derive(Clone, Copy, Debug)]
struct BridgeConfig {
    pipeline: Pipeline,
    /// Cumulative reassembly cap; defaults to the codec's per-frame limit.
    max_message_size: usize,
}

impl BridgeConfig {
    /// Configuration following the process-wide runtime default.
    fn runtime(max_message_size: usize) -> Self {
        Self {
            pipeline: pipeline::default_pipeline(),
            max_message_size,
        }
    }
}

/// Builder for Websocket session response.
///
/// # Examples
///
/// ```no_run
/// # use actix::{Actor, StreamHandler};
/// # use actix_web::{get, web, App, Error, HttpRequest, HttpResponse, HttpServer};
/// # use actix_web_actors::ws;
/// #
/// # struct MyWs;
/// #
/// # impl Actor for MyWs {
/// #     type Context = ws::WebsocketContext<Self>;
/// # }
/// #
/// # /// Handler for ws::Message message
/// # impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for MyWs {
/// #     fn handle(&mut self, msg: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {}
/// # }
/// #
/// #[get("/ws")]
/// async fn websocket(req: HttpRequest, stream: web::Payload) -> Result<HttpResponse, Error> {
///     ws::WsResponseBuilder::new(MyWs, &req, stream).start()
/// }
///
/// const MAX_FRAME_SIZE: usize = 16_384; // 16KiB
///
/// #[get("/custom-ws")]
/// async fn custom_websocket(req: HttpRequest, stream: web::Payload) -> Result<HttpResponse, Error> {
///     // Create a Websocket session with a specific max frame size, codec, and protocols.
///     ws::WsResponseBuilder::new(MyWs, &req, stream)
///         .codec(actix_http::ws::Codec::new())
///         // This will overwrite the codec's max frame-size
///         .frame_size(MAX_FRAME_SIZE)
///         .protocols(&["A", "B"])
///         .start()
/// }
/// #
/// # #[actix_web::main]
/// # async fn main() -> std::io::Result<()> {
/// #     HttpServer::new(|| {
/// #             App::new()
/// #                 .service(websocket)
/// #                 .service(custom_websocket)
/// #         })
/// #         .bind(("127.0.0.1", 8080))?
/// #         .run()
/// #         .await
/// # }
/// ```
pub struct WsResponseBuilder<'a, A, T>
where
    A: Actor<Context = WebsocketContext<A>> + StreamHandler<Result<Message, ProtocolError>>,
    T: Stream<Item = Result<Bytes, PayloadError>> + 'static,
{
    actor: A,
    req: &'a HttpRequest,
    stream: T,
    codec: Option<Codec>,
    protocols: Option<&'a [&'a str]>,
    frame_size: Option<usize>,
    pipeline: Option<Pipeline>,
    max_message_size: Option<usize>,
}

impl<'a, A, T> WsResponseBuilder<'a, A, T>
where
    A: Actor<Context = WebsocketContext<A>> + StreamHandler<Result<Message, ProtocolError>>,
    T: Stream<Item = Result<Bytes, PayloadError>> + 'static,
{
    /// Construct a new `WsResponseBuilder` with actor, request, and payload stream.
    ///
    /// For usage example, see docs on [`WsResponseBuilder`] struct.
    pub fn new(actor: A, req: &'a HttpRequest, stream: T) -> Self {
        WsResponseBuilder {
            actor,
            req,
            stream,
            codec: None,
            protocols: None,
            frame_size: None,
            pipeline: None,
            max_message_size: None,
        }
    }

    /// Set the protocols for the session.
    pub fn protocols(mut self, protocols: &'a [&'a str]) -> Self {
        self.protocols = Some(protocols);
        self
    }

    /// Set the max frame size for each message (in bytes).
    ///
    /// **Note**: This will override any given [`Codec`]'s max frame size.
    pub fn frame_size(mut self, frame_size: usize) -> Self {
        self.frame_size = Some(frame_size);
        self
    }

    /// Set the [`Codec`] for the session. If [`Self::frame_size`] is also set, the given
    /// [`Codec`]'s max frame size will be overridden.
    pub fn codec(mut self, codec: Codec) -> Self {
        self.codec = Some(codec);
        self
    }

    /// Select the WebSocket processing pipeline for this session.
    ///
    /// When unset, the choice follows the process-wide runtime policy
    /// ([`default_pipeline`]), which starts on the stateful pipeline and can be rolled
    /// back at runtime with [`set_default_pipeline`] without restarting. This explicit
    /// choice has the highest precedence and bypasses client-marker negotiation.
    ///
    /// See [`Pipeline`] and the [`pipeline`] module docs for the migration and
    /// coexistence semantics.
    pub fn pipeline(mut self, pipeline: Pipeline) -> Self {
        self.pipeline = Some(pipeline);
        self
    }

    /// Force the upgraded stateful pipeline for this session.
    ///
    /// Fragmented messages are reassembled into one delivery, control frames stay
    /// isolated, and close handling emits a single code with protocol-specific error
    /// mapping. This is the new default behavior.
    pub fn stateful(mut self) -> Self {
        self.pipeline = Some(Pipeline::Stateful);
        self
    }

    /// Force the legacy frame-passthrough pipeline for this session.
    ///
    /// Use this as a per-endpoint rollback while migrating: the old behavior (individual
    /// `Message::Continuation` items and actor-owned close mapping) remains available.
    pub fn legacy(mut self) -> Self {
        self.pipeline = Some(Pipeline::Legacy);
        self
    }

    /// Set the maximum cumulative size (in bytes) of a reassembled fragmented message.
    ///
    /// Defaults to the codec's max frame size (see [`Self::frame_size`]). Single,
    /// unfragmented frames remain bounded by the codec's per-frame limit.
    pub fn max_message_size(mut self, max_message_size: usize) -> Self {
        self.max_message_size = Some(max_message_size);
        self
    }

    fn handshake_resp(&self) -> Result<HttpResponseBuilder, HandshakeError> {
        match self.protocols {
            Some(protocols) => handshake_with_protocols(self.req, protocols),
            None => handshake(self.req),
        }
    }

    fn set_frame_size(&mut self) {
        if let Some(frame_size) = self.frame_size {
            match &mut self.codec {
                Some(codec) => {
                    // modify existing codec's max frame size
                    let orig_codec = mem::take(codec);
                    *codec = orig_codec.max_size(frame_size);
                }

                None => {
                    // create a new codec with the given size
                    self.codec = Some(Codec::new().max_size(frame_size));
                }
            }
        }
    }

    /// Resolve the per-session pipeline configuration after handshake negotiation.
    fn resolve_config(&self, negotiation: &Negotiation) -> BridgeConfig {
        let codec_limit = self
            .codec
            .as_ref()
            .map(Codec::max_frame_size)
            .unwrap_or_else(|| Codec::new().max_frame_size());

        BridgeConfig {
            pipeline: negotiation.effective,
            max_message_size: self.max_message_size.unwrap_or(codec_limit),
        }
    }

    /// Perform WebSocket handshake and start actor.
    ///
    /// `req` is an [`HttpRequest`] that should be requesting a websocket protocol change.
    /// `stream` should be a [`Bytes`] stream (such as `actix_web::web::Payload`) that contains a
    /// stream of the body request.
    ///
    /// If there is a problem with the handshake, an error is returned.
    ///
    /// If successful, consume the [`WsResponseBuilder`] and return a [`HttpResponse`] wrapped in
    /// a [`Result`].
    pub fn start(mut self) -> Result<HttpResponse, Error> {
        let mut res = self.handshake_resp()?;
        self.set_frame_size();

        let negotiation = negotiate(self.req, self.pipeline);
        apply_response_header(&mut res, &negotiation);
        let config = self.resolve_config(&negotiation);

        let codec = self.codec.unwrap_or_default();
        let (_, out_stream) =
            WebsocketContext::spawn_with_config(self.actor, self.stream, codec, config);
        Ok(res.streaming(out_stream))
    }

    /// Perform WebSocket handshake and start actor.
    ///
    /// `req` is an [`HttpRequest`] that should be requesting a websocket protocol change.
    /// `stream` should be a [`Bytes`] stream (such as `actix_web::web::Payload`) that contains a
    /// stream of the body request.
    ///
    /// If there is a problem with the handshake, an error is returned.
    ///
    /// If successful, returns a pair where the first item is an address for the created actor and
    /// the second item is the [`HttpResponse`] that should be returned from the websocket request.
    pub fn start_with_addr(mut self) -> Result<(Addr<A>, HttpResponse), Error> {
        let mut res = self.handshake_resp()?;
        self.set_frame_size();

        let negotiation = negotiate(self.req, self.pipeline);
        apply_response_header(&mut res, &negotiation);
        let config = self.resolve_config(&negotiation);

        let codec = self.codec.unwrap_or_default();
        let (addr, out_stream) =
            WebsocketContext::spawn_with_config(self.actor, self.stream, codec, config);
        Ok((addr, res.streaming(out_stream)))
    }
}

/// Perform WebSocket handshake and start actor.
///
/// To customize options, see [`WsResponseBuilder`].
pub fn start<A, T>(actor: A, req: &HttpRequest, stream: T) -> Result<HttpResponse, Error>
where
    A: Actor<Context = WebsocketContext<A>> + StreamHandler<Result<Message, ProtocolError>>,
    T: Stream<Item = Result<Bytes, PayloadError>> + 'static,
{
    let mut res = handshake(req)?;
    Ok(res.streaming(WebsocketContext::create(actor, stream)))
}

/// Perform WebSocket handshake and start actor.
///
/// `req` is an HTTP Request that should be requesting a websocket protocol change. `stream` should
/// be a `Bytes` stream (such as `actix_web::web::Payload`) that contains a stream of the
/// body request.
///
/// If there is a problem with the handshake, an error is returned.
///
/// If successful, returns a pair where the first item is an address for the created actor and the
/// second item is the response that should be returned from the WebSocket request.
#[deprecated(since = "4.0.0", note = "Prefer `WsResponseBuilder::start_with_addr`.")]
pub fn start_with_addr<A, T>(
    actor: A,
    req: &HttpRequest,
    stream: T,
) -> Result<(Addr<A>, HttpResponse), Error>
where
    A: Actor<Context = WebsocketContext<A>> + StreamHandler<Result<Message, ProtocolError>>,
    T: Stream<Item = Result<Bytes, PayloadError>> + 'static,
{
    let mut res = handshake(req)?;
    let (addr, out_stream) = WebsocketContext::create_with_addr(actor, stream);
    Ok((addr, res.streaming(out_stream)))
}

/// Do WebSocket handshake and start ws actor.
///
/// `protocols` is a sequence of known protocols.
#[deprecated(
    since = "4.0.0",
    note = "Prefer `WsResponseBuilder` for setting protocols."
)]
pub fn start_with_protocols<A, T>(
    actor: A,
    protocols: &[&str],
    req: &HttpRequest,
    stream: T,
) -> Result<HttpResponse, Error>
where
    A: Actor<Context = WebsocketContext<A>> + StreamHandler<Result<Message, ProtocolError>>,
    T: Stream<Item = Result<Bytes, PayloadError>> + 'static,
{
    let mut res = handshake_with_protocols(req, protocols)?;
    Ok(res.streaming(WebsocketContext::create(actor, stream)))
}

/// Prepare WebSocket handshake response.
///
/// This function returns handshake `HttpResponse`, ready to send to peer. It does not perform
/// any IO.
pub fn handshake(req: &HttpRequest) -> Result<HttpResponseBuilder, HandshakeError> {
    handshake_with_protocols(req, &[])
}

/// Prepare WebSocket handshake response.
///
/// This function returns handshake `HttpResponse`, ready to send to peer. It does not perform
/// any IO.
///
/// `protocols` is a sequence of known protocols. On successful handshake, the returned response
/// headers contain the first protocol in this list which the server also knows.
pub fn handshake_with_protocols(
    req: &HttpRequest,
    protocols: &[&str],
) -> Result<HttpResponseBuilder, HandshakeError> {
    // WebSocket accepts only GET
    if *req.method() != Method::GET {
        return Err(HandshakeError::GetMethodRequired);
    }

    // check for "UPGRADE" to WebSocket header
    let has_hdr = if let Some(hdr) = req.headers().get(&header::UPGRADE) {
        if let Ok(s) = hdr.to_str() {
            s.to_ascii_lowercase().contains("websocket")
        } else {
            false
        }
    } else {
        false
    };
    if !has_hdr {
        return Err(HandshakeError::NoWebsocketUpgrade);
    }

    // Upgrade connection
    if !req.head().upgrade() {
        return Err(HandshakeError::NoConnectionUpgrade);
    }

    // check supported version
    if !req.headers().contains_key(&header::SEC_WEBSOCKET_VERSION) {
        return Err(HandshakeError::NoVersionHeader);
    }
    let supported_ver = {
        if let Some(hdr) = req.headers().get(&header::SEC_WEBSOCKET_VERSION) {
            hdr == "13"
        } else {
            false
        }
    };
    if !supported_ver {
        return Err(HandshakeError::UnsupportedVersion);
    }

    // check client handshake for validity
    if !req.headers().contains_key(&header::SEC_WEBSOCKET_KEY) {
        return Err(HandshakeError::BadWebsocketKey);
    }
    let key = {
        let key = req.headers().get(&header::SEC_WEBSOCKET_KEY).unwrap();
        hash_key(key.as_ref())
    };

    // check requested protocols
    let protocol = req
        .headers()
        .get(&header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|req_protocols| {
            let req_protocols = req_protocols.to_str().ok()?;
            req_protocols
                .split(',')
                .map(|req_p| req_p.trim())
                .find(|req_p| protocols.iter().any(|p| p == req_p))
        });

    let mut response = HttpResponse::build(StatusCode::SWITCHING_PROTOCOLS)
        .upgrade("websocket")
        .insert_header((
            header::SEC_WEBSOCKET_ACCEPT,
            // key is known to be header value safe ascii
            HeaderValue::from_bytes(&key).unwrap(),
        ))
        .take();

    if let Some(protocol) = protocol {
        response.insert_header((header::SEC_WEBSOCKET_PROTOCOL, protocol));
    }

    Ok(response)
}

/// Execution context for `WebSockets` actors
pub struct WebsocketContext<A>
where
    A: Actor<Context = WebsocketContext<A>>,
{
    inner: ContextParts<A>,
    messages: VecDeque<Option<Message>>,
}

impl<A> ActorContext for WebsocketContext<A>
where
    A: Actor<Context = Self>,
{
    fn stop(&mut self) {
        self.inner.stop();
    }

    fn terminate(&mut self) {
        self.inner.terminate()
    }

    fn state(&self) -> ActorState {
        self.inner.state()
    }
}

impl<A> AsyncContext<A> for WebsocketContext<A>
where
    A: Actor<Context = Self>,
{
    fn spawn<F>(&mut self, fut: F) -> SpawnHandle
    where
        F: ActorFuture<A, Output = ()> + 'static,
    {
        self.inner.spawn(fut)
    }

    fn wait<F>(&mut self, fut: F)
    where
        F: ActorFuture<A, Output = ()> + 'static,
    {
        self.inner.wait(fut)
    }

    #[doc(hidden)]
    #[inline]
    fn waiting(&self) -> bool {
        self.inner.waiting()
            || self.inner.state() == ActorState::Stopping
            || self.inner.state() == ActorState::Stopped
    }

    fn cancel_future(&mut self, handle: SpawnHandle) -> bool {
        self.inner.cancel_future(handle)
    }

    #[inline]
    fn address(&self) -> Addr<A> {
        self.inner.address()
    }
}

impl<A> WebsocketContext<A>
where
    A: Actor<Context = Self>,
{
    /// Create a new Websocket context from a request and an actor.
    #[inline]
    pub fn create<S>(actor: A, stream: S) -> impl Stream<Item = Result<Bytes, Error>>
    where
        A: StreamHandler<Result<Message, ProtocolError>>,
        S: Stream<Item = Result<Bytes, PayloadError>> + 'static,
    {
        let (_, stream) = WebsocketContext::create_with_addr(actor, stream);
        stream
    }

    /// Create a new Websocket context from a request and an actor.
    ///
    /// Returns a pair, where the first item is an addr for the created actor, and the second item
    /// is a stream intended to be set as part of the response
    /// via [`HttpResponseBuilder::streaming()`].
    pub fn create_with_addr<S>(
        actor: A,
        stream: S,
    ) -> (Addr<A>, impl Stream<Item = Result<Bytes, Error>>)
    where
        A: StreamHandler<Result<Message, ProtocolError>>,
        S: Stream<Item = Result<Bytes, PayloadError>> + 'static,
    {
        let codec = Codec::new();
        let config = BridgeConfig::runtime(codec.max_frame_size());
        Self::spawn_with_config(actor, stream, codec, config)
    }

    /// Create a new Websocket context from a request, an actor, and a codec
    pub fn with_codec<S>(
        actor: A,
        stream: S,
        codec: Codec,
    ) -> impl Stream<Item = Result<Bytes, Error>>
    where
        A: StreamHandler<Result<Message, ProtocolError>>,
        S: Stream<Item = Result<Bytes, PayloadError>> + 'static,
    {
        let config = BridgeConfig::runtime(codec.max_frame_size());
        let (_, stream) = Self::spawn_with_config(actor, stream, codec, config);
        stream
    }

    /// Create a new Websocket context
    pub fn with_factory<S, F>(stream: S, f: F) -> impl Stream<Item = Result<Bytes, Error>>
    where
        F: FnOnce(&mut Self) -> A + 'static,
        A: StreamHandler<Result<Message, ProtocolError>>,
        S: Stream<Item = Result<Bytes, PayloadError>> + 'static,
    {
        let mb = Mailbox::default();
        let mut ctx = WebsocketContext {
            inner: ContextParts::new(mb.sender_producer()),
            messages: VecDeque::new(),
        };

        let codec = Codec::new();
        let pipeline = pipeline::default_pipeline();
        let hub = CloseHub::new();
        ctx.add_stream(WsStream::new(
            stream,
            codec.clone(),
            pipeline,
            codec.max_frame_size(),
            hub.clone(),
        ));

        let act = f(&mut ctx);

        WebsocketContextFut::new(ctx, act, mb, codec, pipeline, hub)
    }

    /// Build the actor context, register the input stream, and return the actor address
    /// together with the output stream that drives the whole session.
    ///
    /// This is the single construction path used by both the public constructors and
    /// [`WsResponseBuilder`]; the [`CloseHub`] is shared between the input stream and the
    /// output encoder so close coordination is authoritative end-to-end.
    fn spawn_with_config<S>(
        actor: A,
        stream: S,
        codec: Codec,
        config: BridgeConfig,
    ) -> (Addr<A>, WebsocketContextFut<A>)
    where
        A: StreamHandler<Result<Message, ProtocolError>>,
        S: Stream<Item = Result<Bytes, PayloadError>> + 'static,
    {
        let mb = Mailbox::default();
        let mut ctx = WebsocketContext {
            inner: ContextParts::new(mb.sender_producer()),
            messages: VecDeque::new(),
        };

        let hub = CloseHub::new();
        ctx.add_stream(WsStream::new(
            stream,
            codec.clone(),
            config.pipeline,
            config.max_message_size,
            hub.clone(),
        ));

        let addr = ctx.address();

        let out = WebsocketContextFut::new(ctx, actor, mb, codec, config.pipeline, hub);
        (addr, out)
    }
}

impl<A> WebsocketContext<A>
where
    A: Actor<Context = Self>,
{
    /// Write payload
    ///
    /// This is a low-level function that accepts framed messages that should
    /// be created using `Frame::message()`. If you want to send text or binary
    /// data you should prefer the `text()` or `binary()` convenience functions
    /// that handle the framing for you.
    #[inline]
    pub fn write_raw(&mut self, msg: Message) {
        self.messages.push_back(Some(msg));
    }

    /// Send text frame
    #[inline]
    pub fn text(&mut self, text: impl Into<ByteString>) {
        self.write_raw(Message::Text(text.into()));
    }

    /// Send binary frame
    #[inline]
    pub fn binary(&mut self, data: impl Into<Bytes>) {
        self.write_raw(Message::Binary(data.into()));
    }

    /// Send ping frame
    #[inline]
    pub fn ping(&mut self, message: &[u8]) {
        self.write_raw(Message::Ping(Bytes::copy_from_slice(message)));
    }

    /// Send pong frame
    #[inline]
    pub fn pong(&mut self, message: &[u8]) {
        self.write_raw(Message::Pong(Bytes::copy_from_slice(message)));
    }

    /// Send close frame
    #[inline]
    pub fn close(&mut self, reason: Option<CloseReason>) {
        self.write_raw(Message::Close(reason));
    }

    /// Handle of the running future
    ///
    /// SpawnHandle is the handle returned by `AsyncContext::spawn()` method.
    pub fn handle(&self) -> SpawnHandle {
        self.inner.curr_handle()
    }

    /// Set mailbox capacity
    ///
    /// By default mailbox capacity is 16 messages.
    pub fn set_mailbox_capacity(&mut self, cap: usize) {
        self.inner.set_mailbox_capacity(cap)
    }
}

impl<A> AsyncContextParts<A> for WebsocketContext<A>
where
    A: Actor<Context = Self>,
{
    fn parts(&mut self) -> &mut ContextParts<A> {
        &mut self.inner
    }
}

struct WebsocketContextFut<A>
where
    A: Actor<Context = WebsocketContext<A>>,
{
    fut: ContextFut<A, WebsocketContext<A>>,
    encoder: Codec,
    buf: BytesMut,
    closed: bool,
    pipeline: Pipeline,
    hub: CloseHub,
    /// A close frame was encoded by this output half; after the buffered bytes are
    /// flushed the body stream terminates, completing the close handshake.
    close_finished: bool,
}

impl<A> WebsocketContextFut<A>
where
    A: Actor<Context = WebsocketContext<A>>,
{
    fn new(
        ctx: WebsocketContext<A>,
        act: A,
        mailbox: Mailbox<A>,
        codec: Codec,
        pipeline: Pipeline,
        hub: CloseHub,
    ) -> Self {
        let fut = ContextFut::new(ctx, act, mailbox);
        WebsocketContextFut {
            fut,
            encoder: codec,
            buf: BytesMut::new(),
            closed: false,
            pipeline,
            hub,
            close_finished: false,
        }
    }

    /// Legacy output path: encode every queued message exactly as the pre-upgrade
    /// bridge did, with no close deduplication or state-machine injection. This is the
    /// rollback behavior.
    fn poll_legacy(&mut self) -> Poll<Option<Result<Bytes, Error>>> {
        // encode messages
        while let Some(item) = self.fut.ctx().messages.pop_front() {
            if let Some(msg) = item {
                if let Err(err) = self.encoder.encode(msg, &mut self.buf) {
                    return Poll::Ready(Some(Err(err.into())));
                }
            } else {
                self.closed = true;
                break;
            }
        }

        if !self.buf.is_empty() {
            Poll::Ready(Some(Ok(mem::take(&mut self.buf).freeze())))
        } else if self.fut.alive() && !self.closed {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    }

    /// Stateful output path: drain the actor queue through the single-close gate and
    /// inject the system-decided close (peer echo / protocol mapping) when the actor did
    /// not queue one.
    fn poll_stateful(&mut self) -> Poll<Option<Result<Bytes, Error>>> {
        let mut encoded_close = false;

        while let Some(item) = self.fut.ctx().messages.pop_front() {
            let Some(msg) = item else {
                self.closed = true;
                break;
            };

            if let Message::Close(reason) = msg {
                // The gate returns the single authoritative reason to write. `None` means
                // a close was already emitted: suppress duplicate close requests.
                let decision = self.hub.with(|gate| gate.offer_actor_close(reason));
                let Some(encoded_reason) = decision else {
                    continue;
                };

                if let Err(err) = self
                    .encoder
                    .encode(Message::Close(encoded_reason), &mut self.buf)
                {
                    return Poll::Ready(Some(Err(err.into())));
                }
                self.hub.with(|gate| gate.mark_emitted());
                encoded_close = true;
                self.close_finished = true;
            } else {
                // Once the one close frame is decided, no further data frames may go out.
                if self.hub.with(|gate| gate.is_emitted()) {
                    continue;
                }
                if let Err(err) = self.encoder.encode(msg, &mut self.buf) {
                    return Poll::Ready(Some(Err(err.into())));
                }
            }
        }

        // The input side may have recorded a peer close or a protocol failure before the
        // actor ran (or the actor may simply ignore Close). Emit that one system close.
        if !encoded_close {
            if let Some(reason) = self.hub.with(|gate| gate.take_system_close()) {
                if let Err(err) = self
                    .encoder
                    .encode(Message::Close(Some(reason)), &mut self.buf)
                {
                    return Poll::Ready(Some(Err(err.into())));
                }
                self.hub.with(|gate| gate.mark_emitted());
                self.close_finished = true;
            }
        }

        if !self.buf.is_empty() {
            // Flush the encoded chunk; `mem::take` also releases the encode buffer's
            // capacity after each write.
            return Poll::Ready(Some(Ok(mem::take(&mut self.buf).freeze())));
        }

        if self.close_finished || self.hub.with(|gate| gate.is_emitted()) {
            // The close chunk was returned on a previous poll and the buffer is now empty;
            // end the response body so the upgraded connection closes after the close.
            return Poll::Ready(None);
        }

        if self.fut.alive() && !self.closed {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    }
}

impl<A> Stream for WebsocketContextFut<A>
where
    A: Actor<Context = WebsocketContext<A>>,
{
    type Item = Result<Bytes, Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        if this.fut.alive() {
            let _ = Pin::new(&mut this.fut).poll(cx);
        }

        match this.pipeline {
            Pipeline::Legacy => this.poll_legacy(),
            Pipeline::Stateful => this.poll_stateful(),
        }
    }
}

impl<A, M> ToEnvelope<A, M> for WebsocketContext<A>
where
    A: Actor<Context = WebsocketContext<A>> + Handler<M>,
    M: ActixMessage + Send + 'static,
    M::Result: Send,
{
    fn pack(msg: M, tx: Option<oneshot::Sender<M::Result>>) -> Envelope<A> {
        Envelope::new(msg, tx)
    }
}

pin_project! {
    #[derive(Debug)]
    struct WsStream<S> {
        #[pin]
        stream: S,
        decoder: Codec,
        buf: BytesMut,
        closed: bool,
        pipeline: Pipeline,
        session: WsSession,
        hub: CloseHub,
    }
}

impl<S> WsStream<S>
where
    S: Stream<Item = Result<Bytes, PayloadError>>,
{
    fn new(
        stream: S,
        codec: Codec,
        pipeline: Pipeline,
        max_message_size: usize,
        hub: CloseHub,
    ) -> Self {
        Self {
            stream,
            decoder: codec,
            buf: BytesMut::new(),
            closed: false,
            pipeline,
            session: WsSession::new(max_message_size),
            hub,
        }
    }

    /// Map a decoded frame to the actor-facing message in the legacy pipeline.
    fn map_legacy_frame(frm: Frame) -> Result<Message, ProtocolError> {
        match frm {
            Frame::Text(data) => ByteString::try_from(data)
                .map(Message::Text)
                .map_err(|err| ProtocolError::Io(io::Error::other(err))),
            Frame::Binary(data) => Ok(Message::Binary(data)),
            Frame::Ping(s) => Ok(Message::Ping(s)),
            Frame::Pong(s) => Ok(Message::Pong(s)),
            Frame::Close(reason) => Ok(Message::Close(reason)),
            Frame::Continuation(item) => Ok(Message::Continuation(item)),
        }
    }
}

impl<S> Stream for WsStream<S>
where
    S: Stream<Item = Result<Bytes, PayloadError>>,
{
    type Item = Result<Message, ProtocolError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.as_mut().project();

        if !*this.closed {
            loop {
                match Pin::new(&mut this.stream).poll_next(cx) {
                    Poll::Ready(Some(Ok(chunk))) => {
                        this.buf.extend_from_slice(&chunk[..]);
                    }
                    Poll::Ready(None) => {
                        *this.closed = true;
                        break;
                    }
                    Poll::Pending => break,
                    Poll::Ready(Some(Err(err))) => {
                        let protocol_err = ProtocolError::Io(io::Error::other(err));
                        if *this.pipeline == Pipeline::Stateful {
                            // Record the transport failure in the close gate and release
                            // the decode/reassembly buffers; the output half emits at most
                            // one close.
                            this.session
                                .note_error(&protocol_err, &mut this.hub.0.borrow_mut());
                            this.decoder.reset_decoder_fragmentation();
                            *this.buf = BytesMut::new();
                        }
                        return Poll::Ready(Some(Err(protocol_err)));
                    }
                }
            }
        }

        match *this.pipeline {
            Pipeline::Legacy => {
                // Historical behavior: decode at most one frame per poll and pass every
                // continuation item through to the actor unchanged.
                match this.decoder.decode(this.buf) {
                    Ok(None) => {
                        if *this.closed {
                            Poll::Ready(None)
                        } else {
                            Poll::Pending
                        }
                    }
                    Ok(Some(frm)) => match Self::map_legacy_frame(frm) {
                        Ok(msg) => Poll::Ready(Some(Ok(msg))),
                        Err(err) => Poll::Ready(Some(Err(err))),
                    },
                    Err(err) => Poll::Ready(Some(Err(err))),
                }
            }
            Pipeline::Stateful => {
                // Drive the explicit reassembly/close state machine. Fragment frames are
                // consumed internally until a complete message, control frame or close is
                // ready to deliver.
                loop {
                    let frame = match this.decoder.decode(this.buf) {
                        Ok(Some(frame)) => frame,
                        Ok(None) => {
                            return if *this.closed {
                                Poll::Ready(None)
                            } else {
                                Poll::Pending
                            };
                        }
                        Err(err) => {
                            this.decoder.reset_decoder_fragmentation();
                            this.session.note_error(&err, &mut this.hub.0.borrow_mut());
                            // Release the codec decode buffer after a terminal failure.
                            *this.buf = BytesMut::new();
                            return Poll::Ready(Some(Err(err)));
                        }
                    };

                    match this
                        .session
                        .process_frame(frame, &mut this.hub.0.borrow_mut())
                    {
                        Ok(Some(msg)) => {
                            if matches!(msg, Message::Close(_)) {
                                // The close may have overtaken a fragment chain the codec
                                // still tracked; clear that decoder state.
                                this.decoder.reset_decoder_fragmentation();
                            }
                            return Poll::Ready(Some(Ok(msg)));
                        }
                        Ok(None) => continue,
                        Err(err) => {
                            this.decoder.reset_decoder_fragmentation();
                            this.session.note_error(&err, &mut this.hub.0.borrow_mut());
                            *this.buf = BytesMut::new();
                            return Poll::Ready(Some(Err(err)));
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use actix_web::test::TestRequest;

    use super::*;

    #[test]
    fn test_handshake() {
        let req = TestRequest::default()
            .method(Method::POST)
            .to_http_request();
        assert_eq!(
            HandshakeError::GetMethodRequired,
            handshake(&req).err().unwrap()
        );

        let req = TestRequest::default().to_http_request();
        assert_eq!(
            HandshakeError::NoWebsocketUpgrade,
            handshake(&req).err().unwrap()
        );

        let req = TestRequest::default()
            .insert_header((header::UPGRADE, header::HeaderValue::from_static("test")))
            .to_http_request();
        assert_eq!(
            HandshakeError::NoWebsocketUpgrade,
            handshake(&req).err().unwrap()
        );

        let req = TestRequest::default()
            .insert_header((
                header::UPGRADE,
                header::HeaderValue::from_static("websocket"),
            ))
            .to_http_request();
        assert_eq!(
            HandshakeError::NoConnectionUpgrade,
            handshake(&req).err().unwrap()
        );

        let req = TestRequest::default()
            .insert_header((
                header::UPGRADE,
                header::HeaderValue::from_static("websocket"),
            ))
            .insert_header((
                header::CONNECTION,
                header::HeaderValue::from_static("upgrade"),
            ))
            .to_http_request();
        assert_eq!(
            HandshakeError::NoVersionHeader,
            handshake(&req).err().unwrap()
        );

        let req = TestRequest::default()
            .insert_header((
                header::UPGRADE,
                header::HeaderValue::from_static("websocket"),
            ))
            .insert_header((
                header::CONNECTION,
                header::HeaderValue::from_static("upgrade"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_VERSION,
                header::HeaderValue::from_static("5"),
            ))
            .to_http_request();
        assert_eq!(
            HandshakeError::UnsupportedVersion,
            handshake(&req).err().unwrap()
        );

        for &ver in &["7", "8"] {
            let req = TestRequest::default()
                .insert_header((
                    header::UPGRADE,
                    header::HeaderValue::from_static("websocket"),
                ))
                .insert_header((
                    header::CONNECTION,
                    header::HeaderValue::from_static("upgrade"),
                ))
                .insert_header((
                    header::SEC_WEBSOCKET_VERSION,
                    header::HeaderValue::from_static(ver),
                ))
                .to_http_request();
            assert_eq!(
                HandshakeError::UnsupportedVersion,
                handshake(&req).err().unwrap()
            );
        }

        let req = TestRequest::default()
            .insert_header((
                header::UPGRADE,
                header::HeaderValue::from_static("websocket"),
            ))
            .insert_header((
                header::CONNECTION,
                header::HeaderValue::from_static("upgrade"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_VERSION,
                header::HeaderValue::from_static("13"),
            ))
            .to_http_request();
        assert_eq!(
            HandshakeError::BadWebsocketKey,
            handshake(&req).err().unwrap()
        );

        let req = TestRequest::default()
            .insert_header((
                header::UPGRADE,
                header::HeaderValue::from_static("websocket"),
            ))
            .insert_header((
                header::CONNECTION,
                header::HeaderValue::from_static("upgrade"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_VERSION,
                header::HeaderValue::from_static("13"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_KEY,
                header::HeaderValue::from_static("13"),
            ))
            .to_http_request();

        let resp = handshake(&req).unwrap().finish();
        assert_eq!(StatusCode::SWITCHING_PROTOCOLS, resp.status());
        assert_eq!(None, resp.headers().get(&header::CONTENT_LENGTH));
        assert_eq!(None, resp.headers().get(&header::TRANSFER_ENCODING));

        let req = TestRequest::default()
            .insert_header((
                header::UPGRADE,
                header::HeaderValue::from_static("websocket"),
            ))
            .insert_header((
                header::CONNECTION,
                header::HeaderValue::from_static("upgrade"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_VERSION,
                header::HeaderValue::from_static("13"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_KEY,
                header::HeaderValue::from_static("13"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_PROTOCOL,
                header::HeaderValue::from_static("graphql"),
            ))
            .to_http_request();

        let protocols = ["graphql"];

        assert_eq!(
            StatusCode::SWITCHING_PROTOCOLS,
            handshake_with_protocols(&req, &protocols)
                .unwrap()
                .finish()
                .status()
        );
        assert_eq!(
            Some(&header::HeaderValue::from_static("graphql")),
            handshake_with_protocols(&req, &protocols)
                .unwrap()
                .finish()
                .headers()
                .get(&header::SEC_WEBSOCKET_PROTOCOL)
        );

        let req = TestRequest::default()
            .insert_header((
                header::UPGRADE,
                header::HeaderValue::from_static("websocket"),
            ))
            .insert_header((
                header::CONNECTION,
                header::HeaderValue::from_static("upgrade"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_VERSION,
                header::HeaderValue::from_static("13"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_KEY,
                header::HeaderValue::from_static("13"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_PROTOCOL,
                header::HeaderValue::from_static("p1, p2, p3"),
            ))
            .to_http_request();

        let protocols = vec!["p3", "p2"];

        assert_eq!(
            StatusCode::SWITCHING_PROTOCOLS,
            handshake_with_protocols(&req, &protocols)
                .unwrap()
                .finish()
                .status()
        );
        assert_eq!(
            Some(&header::HeaderValue::from_static("p2")),
            handshake_with_protocols(&req, &protocols)
                .unwrap()
                .finish()
                .headers()
                .get(&header::SEC_WEBSOCKET_PROTOCOL)
        );

        let req = TestRequest::default()
            .insert_header((
                header::UPGRADE,
                header::HeaderValue::from_static("websocket"),
            ))
            .insert_header((
                header::CONNECTION,
                header::HeaderValue::from_static("upgrade"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_VERSION,
                header::HeaderValue::from_static("13"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_KEY,
                header::HeaderValue::from_static("13"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_PROTOCOL,
                header::HeaderValue::from_static("p1,p2,p3"),
            ))
            .to_http_request();

        let protocols = vec!["p3", "p2"];

        assert_eq!(
            StatusCode::SWITCHING_PROTOCOLS,
            handshake_with_protocols(&req, &protocols)
                .unwrap()
                .finish()
                .status()
        );
        assert_eq!(
            Some(&header::HeaderValue::from_static("p2")),
            handshake_with_protocols(&req, &protocols)
                .unwrap()
                .finish()
                .headers()
                .get(&header::SEC_WEBSOCKET_PROTOCOL)
        );
    }

    struct HeaderActor;

    impl Actor for HeaderActor {
        type Context = WebsocketContext<HeaderActor>;
    }

    impl StreamHandler<Result<Message, ProtocolError>> for HeaderActor {
        fn handle(
            &mut self,
            _msg: Result<Message, ProtocolError>,
            _ctx: &mut WebsocketContext<HeaderActor>,
        ) {
        }
    }

    fn header_request() -> HttpRequest {
        TestRequest::default()
            .insert_header((
                header::UPGRADE,
                header::HeaderValue::from_static("websocket"),
            ))
            .insert_header((
                header::CONNECTION,
                header::HeaderValue::from_static("upgrade"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_VERSION,
                header::HeaderValue::from_static("13"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_KEY,
                header::HeaderValue::from_static("dGhlIHNhbXBsZSBub25jZQ=="),
            ))
            .to_http_request()
    }

    #[test]
    fn builder_advertises_selected_pipeline_in_handshake_response() {
        let req = header_request();
        let empty = futures_util::stream::empty::<Result<Bytes, PayloadError>>();

        let resp = WsResponseBuilder::new(HeaderActor, &req, empty)
            .stateful()
            .start()
            .unwrap();
        assert_eq!(
            resp.headers().get(pipeline::PIPELINE_HEADER),
            Some(&header::HeaderValue::from_static("2"))
        );

        let req = header_request();
        let empty = futures_util::stream::empty::<Result<Bytes, PayloadError>>();
        let resp = WsResponseBuilder::new(HeaderActor, &req, empty)
            .legacy()
            .start()
            .unwrap();
        assert_eq!(
            resp.headers().get(pipeline::PIPELINE_HEADER),
            Some(&header::HeaderValue::from_static("1"))
        );
    }

    #[test]
    fn negotiation_unknown_marker_degrades_to_legacy() {
        let req = TestRequest::default()
            .insert_header((
                header::UPGRADE,
                header::HeaderValue::from_static("websocket"),
            ))
            .insert_header((
                header::CONNECTION,
                header::HeaderValue::from_static("upgrade"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_VERSION,
                header::HeaderValue::from_static("13"),
            ))
            .insert_header((
                header::SEC_WEBSOCKET_KEY,
                header::HeaderValue::from_static("dGhlIHNhbXBsZSBub25jZQ=="),
            ))
            .insert_header((
                pipeline::PIPELINE_HEADER,
                header::HeaderValue::from_static("99"),
            ))
            .to_http_request();

        // The unknown marker degrades to Legacy regardless of the runtime default.
        let negotiation = pipeline::negotiate(&req, None);
        assert_eq!(negotiation.effective, Pipeline::Legacy);
        assert!(negotiation.degraded);

        let mut builder = HttpResponse::build(StatusCode::SWITCHING_PROTOCOLS);
        pipeline::apply_response_header(&mut builder, &negotiation);
        let resp = builder.finish();
        assert_eq!(
            resp.headers().get(pipeline::PIPELINE_HEADER),
            Some(&header::HeaderValue::from_static("1"))
        );
    }
}

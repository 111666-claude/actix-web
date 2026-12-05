//! Pipeline selection and version negotiation for the WebSocket actor bridge.
//!
//! During the migration window two receive pipelines coexist:
//!
//! * [`Pipeline::Legacy`] — the original bridge. Frames are decoded individually and
//!   continuation frames are delivered to the actor as
//!   [`crate::ws::Message::Continuation`] items; the actor owns every close decision
//!   (including error mapping). This is the exact pre-upgrade behavior and remains
//!   available as the rollback path.
//! * [`Pipeline::Stateful`] — the upgraded bridge driven by the explicit state machines
//!   in [`actix_http::ws::session`]: fragmented messages are reassembled into one delivery,
//!   control frames stay isolated, and the close gate emits a single authoritative close
//!   code with protocol errors mapped to RFC codes distinct from actor errors.
//!
//! Selection precedence, highest first:
//!
//! 1. An explicit per-session choice via [`crate::ws::WsResponseBuilder::pipeline`].
//! 2. The process-wide runtime default ([`set_default_pipeline`] / [`default_pipeline`]),
//!    backed by an atomic so the default path can be switched (and rolled back) at runtime
//!    without restarting the process. It also honors `ACTIX_WS_PIPELINE=legacy|stateful`
//!    at first use for deployment-level rollback.
//! 3. The client migration marker carried in the `Sec-WebSocket-Pipeline` handshake header.
//!    Known generations select the matching pipeline; an **unknown** marker enters an
//!    explicit degraded state and falls back to [`Pipeline::Legacy`].
//!
//! Old clients that send no marker follow the runtime default; with the committed default
//! of [`Pipeline::Stateful`] they get the wire-compatible upgrade (same RFC 6455 framing,
//! now with reassembly and correct close codes). Operators can roll the default back to
//! [`Pipeline::Legacy`] at any time and old behavior continues for new connections.

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};

use actix_web::{
    http::header::{HeaderName, HeaderValue},
    HttpRequest,
};

/// Selects which WebSocket processing pipeline a session uses.
///
/// See the module docs for the migration/coexistence semantics and precedence rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Pipeline {
    /// Original frame-passthrough bridge: continuation frames are delivered individually
    /// as [`crate::ws::Message::Continuation`] and the actor owns close/error mapping.
    /// This is the rollback path and preserves the historical wire-observable behavior.
    Legacy,

    /// Upgraded stateful bridge: explicit handshake/assembly/close state machines, one
    /// delivery per complete message, isolated control frames and a single authoritative
    /// close code with protocol-specific error mapping.
    #[default]
    Stateful,
}

/// Handshake header carrying the client's supported pipeline generation.
///
/// This is a migration marker separate from the RFC 6455 `Sec-WebSocket-Version` header
/// (which is always `13`). Values are `1`/`legacy` for the legacy pipeline and
/// `2`/`stateful` for the stateful pipeline.
pub const PIPELINE_HEADER: HeaderName = HeaderName::from_static("sec-websocket-pipeline");

/// Classification of the client-supplied pipeline version/marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientVersion {
    /// No migration marker was sent (a legacy/standard RFC 6455 client).
    Unmarked,

    /// A recognized pipeline generation.
    Marker(Pipeline),

    /// A marker value this build does not understand; the session degrades explicitly.
    Unknown(String),
}

/// Why a session entered the explicit degraded fallback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DegradeReason {
    /// The `Sec-WebSocket-Pipeline` marker carried an unrecognized value.
    UnknownPipelineVersion(String),
}

/// The resolved handshake/pipeline negotiation for one connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Negotiation {
    /// What the client advertised.
    pub requested: ClientVersion,

    /// The pipeline the session will actually use.
    pub effective: Pipeline,

    /// Whether the session is running in the explicit degraded fallback.
    pub degraded: bool,

    /// The reason for degradation, if any.
    pub degrade_reason: Option<DegradeReason>,
}

/// Number of sessions that entered the unknown-version degraded fallback.
static DEGRADED_SESSIONS: AtomicU64 = AtomicU64::new(0);

/// Total count of explicitly degraded sessions since process start.
pub fn degraded_session_count() -> u64 {
    DEGRADED_SESSIONS.load(Ordering::Relaxed)
}

impl Pipeline {
    /// Numeric generation tag used in the atomic default and response header.
    pub const fn as_tag(self) -> u8 {
        match self {
            Pipeline::Legacy => 1,
            Pipeline::Stateful => 2,
        }
    }

    /// Parse a generation tag produced by [`Pipeline::as_tag`].
    pub fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            1 => Some(Pipeline::Legacy),
            2 => Some(Pipeline::Stateful),
            _ => None,
        }
    }

    /// Parse a handshake marker value (`1`, `2`, `legacy`, `stateful`, `v1`, `v2`).
    pub fn parse_marker(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "1" | "v1" | "legacy" | "default" => Some(Pipeline::Legacy),
            "2" | "v2" | "stateful" | "aggregated" => Some(Pipeline::Stateful),
            _ => None,
        }
    }

    /// Header value echoed in the handshake response so the client learns the selection.
    pub const fn header_value(self) -> HeaderValue {
        match self {
            Pipeline::Legacy => HeaderValue::from_static("1"),
            Pipeline::Stateful => HeaderValue::from_static("2"),
        }
    }
}

/// Process-wide runtime default pipeline.
///
/// Starts at the validated/committed stateful path. The environment variable is applied
/// once on first read so deployment-level rollback works without code changes.
static DEFAULT_PIPELINE: AtomicU8 = AtomicU8::new(Pipeline::Stateful.as_tag());
static ENV_INIT: std::sync::Once = std::sync::Once::new();

fn init_from_env() {
    ENV_INIT.call_once(|| {
        if let Ok(value) = std::env::var("ACTIX_WS_PIPELINE") {
            if let Some(pipeline) = Pipeline::parse_marker(&value) {
                DEFAULT_PIPELINE.store(pipeline.as_tag(), Ordering::Release);
            }
        }
    });
}

/// Read the current process-wide default pipeline.
///
/// The value can be changed at runtime with [`set_default_pipeline`], which is the
/// restart-free rollback switch for the default path.
pub fn default_pipeline() -> Pipeline {
    init_from_env();
    Pipeline::from_tag(DEFAULT_PIPELINE.load(Ordering::Acquire)).unwrap_or(Pipeline::Stateful)
}

/// Switch the process-wide default pipeline at runtime.
///
/// Existing connections keep their negotiated pipeline; new connections without an
/// explicit builder choice follow the new default. Returns the previous default so a
/// caller can restore it (rollback of the rollback).
pub fn set_default_pipeline(pipeline: Pipeline) -> Pipeline {
    init_from_env();
    let previous =
        Pipeline::from_tag(DEFAULT_PIPELINE.load(Ordering::Acquire)).unwrap_or(Pipeline::Stateful);
    DEFAULT_PIPELINE.store(pipeline.as_tag(), Ordering::Release);
    previous
}

/// Classify a raw marker header value.
fn classify_marker(marker: Option<&str>) -> ClientVersion {
    match marker {
        None => ClientVersion::Unmarked,
        Some(value) => match Pipeline::parse_marker(value) {
            Some(pipeline) => ClientVersion::Marker(pipeline),
            None => ClientVersion::Unknown(value.trim().to_owned()),
        },
    }
}

/// Pure selection logic, split out for deterministic unit tests.
pub fn select_pipeline(
    marker: Option<&str>,
    explicit: Option<Pipeline>,
    global_default: Pipeline,
) -> Negotiation {
    // An explicit builder choice is the application's own per-endpoint decision and
    // always wins.
    if let Some(pipeline) = explicit {
        return Negotiation {
            requested: classify_marker(marker),
            effective: pipeline,
            degraded: false,
            degrade_reason: None,
        };
    }

    let requested = classify_marker(marker);

    // The runtime default is the operator's rollout/rollback policy. A Legacy default is
    // a cluster-wide kill switch: even clients advertising the new generation stay on the
    // proven old path until the switch is flipped back.
    if global_default == Pipeline::Legacy {
        let degrade_reason = match &requested {
            ClientVersion::Unknown(token) => {
                DEGRADED_SESSIONS.fetch_add(1, Ordering::Relaxed);
                Some(DegradeReason::UnknownPipelineVersion(token.clone()))
            }
            _ => None,
        };
        let degraded = degrade_reason.is_some();
        return Negotiation {
            requested,
            effective: Pipeline::Legacy,
            degraded,
            degrade_reason,
        };
    }

    // New default committed (stateful). Coexist with old/new clients via the marker.
    match requested {
        ClientVersion::Marker(pipeline) => Negotiation {
            requested: ClientVersion::Marker(pipeline),
            effective: pipeline,
            degraded: false,
            degrade_reason: None,
        },
        ClientVersion::Unmarked => Negotiation {
            requested: ClientVersion::Unmarked,
            effective: Pipeline::Stateful,
            degraded: false,
            degrade_reason: None,
        },
        ClientVersion::Unknown(token) => {
            // Cannot safely interpret the client version: enter explicit degradation to
            // the legacy pipeline instead of risking the new state machine.
            DEGRADED_SESSIONS.fetch_add(1, Ordering::Relaxed);
            let reason = DegradeReason::UnknownPipelineVersion(token.clone());
            Negotiation {
                requested: ClientVersion::Unknown(token),
                effective: Pipeline::Legacy,
                degraded: true,
                degrade_reason: Some(reason),
            }
        }
    }
}

/// Negotiate the pipeline for an incoming handshake request.
pub fn negotiate(req: &HttpRequest, explicit: Option<Pipeline>) -> Negotiation {
    let marker = req
        .headers()
        .get(&PIPELINE_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::trim);

    select_pipeline(marker, explicit, default_pipeline())
}

/// Record the negotiated pipeline in the handshake response so the client can observe
/// which path was selected (and whether it was degraded).
pub fn apply_response_header(res: &mut actix_web::HttpResponseBuilder, negotiation: &Negotiation) {
    res.insert_header((PIPELINE_HEADER, negotiation.effective.header_value()));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marker_parsing() {
        assert_eq!(Pipeline::parse_marker("1"), Some(Pipeline::Legacy));
        assert_eq!(Pipeline::parse_marker("v1"), Some(Pipeline::Legacy));
        assert_eq!(Pipeline::parse_marker("LEGACY"), Some(Pipeline::Legacy));
        assert_eq!(Pipeline::parse_marker(" 2 "), Some(Pipeline::Stateful));
        assert_eq!(Pipeline::parse_marker("v2"), Some(Pipeline::Stateful));
        assert_eq!(Pipeline::parse_marker("stateful"), Some(Pipeline::Stateful));
        assert_eq!(Pipeline::parse_marker("99"), None);
        assert_eq!(Pipeline::parse_marker(""), None);
        assert_eq!(Pipeline::parse_marker("new-shiny"), None);
    }

    #[test]
    fn tags_round_trip() {
        for p in [Pipeline::Legacy, Pipeline::Stateful] {
            assert_eq!(Pipeline::from_tag(p.as_tag()), Some(p));
        }
        assert_eq!(Pipeline::from_tag(0), None);
        assert_eq!(Pipeline::from_tag(255), None);
    }

    #[test]
    fn unmarked_client_follows_committed_stateful_default() {
        let n = select_pipeline(None, None, Pipeline::Stateful);
        assert_eq!(n.requested, ClientVersion::Unmarked);
        assert_eq!(n.effective, Pipeline::Stateful);
        assert!(!n.degraded);
        assert!(n.degrade_reason.is_none());
    }

    #[test]
    fn marked_new_and_old_clients_coexist_under_stateful_default() {
        let n2 = select_pipeline(Some("2"), None, Pipeline::Stateful);
        assert_eq!(n2.effective, Pipeline::Stateful);
        assert_eq!(n2.requested, ClientVersion::Marker(Pipeline::Stateful));

        let n1 = select_pipeline(Some("1"), None, Pipeline::Stateful);
        assert_eq!(n1.effective, Pipeline::Legacy);
        assert_eq!(n1.requested, ClientVersion::Marker(Pipeline::Legacy));
        assert!(!n1.degraded);
    }

    #[test]
    fn unknown_version_degrades_explicitly_to_legacy() {
        let before = degraded_session_count();
        let n = select_pipeline(Some("99"), None, Pipeline::Stateful);
        assert_eq!(n.effective, Pipeline::Legacy);
        assert!(n.degraded);
        assert_eq!(
            n.degrade_reason,
            Some(DegradeReason::UnknownPipelineVersion("99".to_owned()))
        );
        assert_eq!(n.requested, ClientVersion::Unknown("99".to_owned()));
        assert_eq!(degraded_session_count(), before + 1);
    }

    #[test]
    fn runtime_legacy_default_is_a_cluster_wide_rollback() {
        // Even a client advertising the new generation is rolled back.
        let n = select_pipeline(Some("2"), None, Pipeline::Legacy);
        assert_eq!(n.effective, Pipeline::Legacy);
        assert!(!n.degraded);

        // Unknown marker under rollback is still reported as degradation.
        let n = select_pipeline(Some("zz"), None, Pipeline::Legacy);
        assert_eq!(n.effective, Pipeline::Legacy);
        assert!(n.degraded);
    }

    #[test]
    fn explicit_builder_choice_overrides_negotiation() {
        let n = select_pipeline(Some("99"), Some(Pipeline::Stateful), Pipeline::Legacy);
        assert_eq!(n.effective, Pipeline::Stateful);
        assert!(!n.degraded);
        assert!(n.degrade_reason.is_none());

        let n = select_pipeline(Some("2"), Some(Pipeline::Legacy), Pipeline::Stateful);
        assert_eq!(n.effective, Pipeline::Legacy);
    }

    #[test]
    fn runtime_switch_restores_previous_default() {
        let prev = set_default_pipeline(Pipeline::Legacy);
        assert_eq!(default_pipeline(), Pipeline::Legacy);
        let prev2 = set_default_pipeline(Pipeline::Stateful);
        assert_eq!(prev2, Pipeline::Legacy);
        assert_eq!(default_pipeline(), Pipeline::Stateful);
        // Restore whatever the environment/initial value was for other tests in process.
        set_default_pipeline(prev);
    }
}

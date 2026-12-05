//! Explicit state machines for WebSocket message reassembly and close coordination.
//!
//! The [`Codec`](crate::ws::Codec) is responsible for wire framing (header parsing,
//! masking, length limits and opcode sequencing). This module owns the message-level
//! lifecycle that higher-level bridges need:
//!
//! * [`FragmentAssembler`] turns the `First*`/`Continue`/`Last` frame items produced by the
//!   codec into **exactly one** complete [`Message::Text`] / [`Message::Binary`]. Control
//!   frames ([`Frame::Ping`], [`Frame::Pong`], [`Frame::Close`]) are never fed into it, so
//!   interleaved control frames cannot pollute the content of a fragmented message.
//! * [`CloseGate`] is the explicit close state machine. It records the peer close, the
//!   locally requested close and protocol-failure closes with a clear precedence, and makes
//!   sure a session emits **at most one** close reason.
//! * [`close_reason_for_protocol_error`] maps protocol/framing failures to the RFC 6455
//!   status code that describes them, keeping them distinct from actor/application failures
//!   (which are reported as [`CloseCode::Error`]).
//!
//! The types in this module are `!Send`-free plain state and can be driven from any stream
//! implementation; the actor bridge shares a [`CloseGate`] between its input stream and its
//! output encoder through [`std::rc::Rc`] / [`std::cell::RefCell`].

use bytes::Bytes;
use bytestring::ByteString;

use super::{
    codec::Item,
    proto::{CloseCode, CloseReason},
    Frame, Message, ProtocolError,
};

/// Lifecycle phase of an upgraded WebSocket session, as seen by the receive pipeline.
///
/// The handshake itself is represented by [`super::HandshakeError`] on failure and by the
/// bridge's pipeline negotiation on success; this enum starts at the established session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionPhase {
    /// Handshake completed; the session is accepting frames and no message is fragmented.
    Established,

    /// A data message is being reassembled from fragments.
    Reassembling,

    /// A close frame was received. The in-flight fragmented message, if any, has been
    /// discarded and its buffers released.
    CloseReceived,

    /// The session has been released (stream cancelled/dropped or explicitly reset).
    Closed,
}

/// The kind of the message currently being reassembled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FragmentKind {
    /// A fragmented UTF-8 text message (opcode 1).
    Text,

    /// A fragmented binary message (opcode 2).
    Binary,
}

/// Which side/decision produced the single close reason held by a [`CloseGate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseSource {
    /// Echo of a close frame received from the peer (RFC 6455 §5.5.1).
    PeerEcho,

    /// The actor/application explicitly requested a close.
    Actor,

    /// The pipeline detected a protocol or size violation.
    Protocol,
}

/// Explicit states of the close handshake.
///
/// Transitions are one-way and idempotent: once a close decision exists, later close
/// events can never replace it or produce a second close frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CloseState {
    /// No close exchange has started.
    #[default]
    Open,

    /// A close frame from the peer was recorded and an echo is owed.
    PeerCloseReceived,

    /// This endpoint decided to close (actor request or protocol failure).
    LocalCloseRequested,

    /// The single close frame has been handed to the encoder.
    CloseEmitted,

    /// The session is terminal and its state/buffers can be released.
    Closed,
}

/// Reassembles a fragmented WebSocket message into one complete message.
///
/// The assembler enforces a cumulative size limit across all fragments (the codec only
/// enforces the per-frame limit). On reset, close or overflow the accumulated buffer is
/// replaced with a fresh one so the old allocation is released rather than retained by
/// `BytesMut::clear` (which keeps capacity).
#[derive(Debug)]
pub struct FragmentAssembler {
    active: Option<ActiveAssembly>,
    max_message_size: usize,
}

#[derive(Debug)]
struct ActiveAssembly {
    kind: FragmentKind,
    buf: bytes::BytesMut,
    total_len: usize,
}

impl FragmentAssembler {
    /// Create a new assembler that rejects reassembled messages larger than
    /// `max_message_size` bytes.
    pub fn new(max_message_size: usize) -> Self {
        Self {
            active: None,
            max_message_size,
        }
    }

    /// Whether a fragmented message is currently open.
    pub fn is_assembling(&self) -> bool {
        self.active.is_some()
    }

    /// Number of payload bytes accumulated for the in-progress message.
    pub fn buffered_len(&self) -> usize {
        self.active.as_ref().map(|a| a.total_len).unwrap_or(0)
    }

    /// Discard the partial message and release its accumulated buffer.
    ///
    /// Used when a close frame overtakes the final fragment, when a protocol error
    /// aborts the session, or when the stream is cancelled.
    pub fn reset(&mut self) {
        self.active = None;
    }

    /// Feed one continuation item emitted by the codec's `Decoder::decode` implementation.
    ///
    /// Returns `Ok(None)` while fragments are still accumulating and
    /// `Ok(Some(message))` exactly once, when the `Last` fragment completes the chain.
    pub fn push_item(&mut self, item: Item) -> Result<Option<Message>, ProtocolError> {
        match item {
            Item::FirstText(data) => self.start(FragmentKind::Text, data),
            Item::FirstBinary(data) => self.start(FragmentKind::Binary, data),
            Item::Continue(data) => self.append(data),
            Item::Last(data) => self.finish(data),
        }
    }

    fn start(&mut self, kind: FragmentKind, data: Bytes) -> Result<Option<Message>, ProtocolError> {
        if self.active.is_some() {
            return Err(ProtocolError::ContinuationStarted);
        }

        if data.len() > self.max_message_size {
            return Err(ProtocolError::Overflow);
        }

        let mut buf = bytes::BytesMut::with_capacity(data.len());
        buf.extend_from_slice(&data);
        self.active = Some(ActiveAssembly {
            kind,
            total_len: data.len(),
            buf,
        });
        Ok(None)
    }

    fn append(&mut self, data: Bytes) -> Result<Option<Message>, ProtocolError> {
        let Some(active) = self.active.as_mut() else {
            return Err(ProtocolError::ContinuationNotStarted);
        };

        let new_len = active
            .total_len
            .checked_add(data.len())
            .ok_or(ProtocolError::Overflow)?;

        if new_len > self.max_message_size {
            // Drop the oversized accumulation (and its buffer) before reporting.
            self.reset();
            return Err(ProtocolError::Overflow);
        }

        active.buf.extend_from_slice(&data);
        active.total_len = new_len;
        Ok(None)
    }

    fn finish(&mut self, data: Bytes) -> Result<Option<Message>, ProtocolError> {
        let Some(active) = self.active.take() else {
            return Err(ProtocolError::ContinuationNotStarted);
        };

        let new_len = active
            .total_len
            .checked_add(data.len())
            .ok_or(ProtocolError::Overflow)?;

        if new_len > self.max_message_size {
            // `active` is dropped here, releasing the assembled buffer.
            return Err(ProtocolError::Overflow);
        }

        let mut buf = active.buf;
        buf.extend_from_slice(&data);
        let payload = buf.freeze();

        let message = match active.kind {
            FragmentKind::Text => {
                // RFC 6455 §8.1: text payloads MUST be valid UTF-8. The codec deliberately
                // does not validate; the reassembly layer does, once per complete message.
                let text = ByteString::try_from(payload).map_err(|_| ProtocolError::InvalidUtf8)?;
                Message::Text(text)
            }
            FragmentKind::Binary => Message::Binary(payload),
        };

        Ok(Some(message))
    }
}

/// Close handshake state machine with a single authoritative close decision.
///
/// The bridge shares one gate between the input stream (which observes peer closes and
/// protocol errors) and the output encoder (which drains actor-requested closes). The gate
/// guarantees that regardless of how many close events/requests occur, only one
/// [`CloseReason`] is encoded.
#[derive(Debug, Clone)]
pub struct CloseGate {
    state: CloseState,
    reason: Option<CloseReason>,
    source: Option<CloseSource>,
    emitted: bool,
}

impl Default for CloseGate {
    fn default() -> Self {
        Self::new()
    }
}

impl CloseGate {
    /// Create a gate in the [`CloseState::Open`] state.
    pub fn new() -> Self {
        Self {
            state: CloseState::Open,
            reason: None,
            source: None,
            emitted: false,
        }
    }

    /// Current close state.
    pub fn state(&self) -> CloseState {
        self.state
    }

    /// Whether a close frame has already been handed to the encoder.
    pub fn is_emitted(&self) -> bool {
        self.emitted
    }

    /// The single decided close reason, if any.
    pub fn reason(&self) -> Option<&CloseReason> {
        self.reason.as_ref()
    }

    /// Source of the decided close.
    pub fn source(&self) -> Option<CloseSource> {
        self.source
    }

    /// Record a close frame received from the peer.
    ///
    /// The peer reason becomes the authoritative echo unless a close decision already
    /// exists (for example an actor close queued just before the peer frame arrived).
    /// Returns `true` when this call established the echo decision that the output side
    /// must send.
    pub fn note_peer_close(&mut self, reason: Option<CloseReason>) -> bool {
        if self.emitted || self.reason.is_some() {
            return false;
        }

        self.state = CloseState::PeerCloseReceived;
        self.reason = reason;
        self.source = Some(CloseSource::PeerEcho);
        true
    }

    /// Record a protocol violation that requires a close.
    ///
    /// A protocol close has priority over a later actor catch-all close, so a malformed
    /// frame is reported with its protocol code (e.g. 1009 for an oversized message)
    /// rather than being collapsed into the generic actor error code 1011. The first
    /// terminal decision wins if a close was already decided.
    pub fn protocol_close(&mut self, reason: CloseReason) -> bool {
        if self.emitted || self.reason.is_some() {
            return false;
        }

        self.state = CloseState::LocalCloseRequested;
        self.reason = Some(reason);
        self.source = Some(CloseSource::Protocol);
        true
    }

    /// Offer an actor-requested close reason to the output encoder.
    ///
    /// Returns the reason the encoder should actually write: the actor's reason when no
    /// decision exists yet, or the previously decided authoritative reason (peer echo or
    /// protocol mapping). Returns `None` when a close was already emitted and the offer
    /// must be skipped, which enforces the single-close guarantee.
    pub fn offer_actor_close(
        &mut self,
        reason: Option<CloseReason>,
    ) -> Option<Option<CloseReason>> {
        if self.emitted {
            return None;
        }

        if self.reason.is_none() {
            self.state = CloseState::LocalCloseRequested;
            self.reason = reason;
            self.source = Some(CloseSource::Actor);
        }

        // Always encode the authoritative decision (which may have been recorded by the
        // input side before the actor ran its error/close handler).
        Some(self.reason.clone())
    }

    /// Take a system-decided close (peer echo or protocol) that the actor did not queue.
    ///
    /// Returns the reason to encode when the gate holds an undelivered system decision.
    pub fn take_system_close(&mut self) -> Option<CloseReason> {
        if self.emitted {
            return None;
        }

        match self.source {
            Some(CloseSource::PeerEcho | CloseSource::Protocol) => self.reason.clone(),
            _ => None,
        }
    }

    /// Mark the decided close frame as encoded/written.
    pub fn mark_emitted(&mut self) {
        self.emitted = true;
        self.state = CloseState::CloseEmitted;
    }

    /// Move to the terminal state and drop the stored reason (releases its description).
    pub fn mark_closed(&mut self) {
        self.state = CloseState::Closed;
        self.reason = None;
        self.source = None;
        self.emitted = true;
    }
}

/// Map a WebSocket protocol error to the close status code that best describes it.
///
/// The mapping follows [RFC 6455 §7.4]:
/// * size/length limits → [`CloseCode::Size`] (1009);
/// * framing, masking, opcode, sequencing, reserved-bit and UTF-8 violations →
///   [`CloseCode::Protocol`] (1002).
///
/// Actor/application failures are intentionally not mapped here; the bridge lets an
/// explicit actor close use [`CloseCode::Error`] (1011), so the two failure classes no
/// longer collapse into one result.
pub fn close_reason_for_protocol_error(err: &ProtocolError) -> CloseReason {
    let (code, description): (CloseCode, &'static str) = match err {
        ProtocolError::Overflow => (
            CloseCode::Size,
            "message payload exceeds the configured size limit",
        ),
        ProtocolError::InvalidLength(_) => {
            (CloseCode::Protocol, "invalid frame or close payload length")
        }
        ProtocolError::InvalidUtf8 => (CloseCode::Invalid, "text payload is not valid UTF-8"),
        ProtocolError::UnmaskedFrame
        | ProtocolError::MaskedFrame
        | ProtocolError::InvalidOpcode(_)
        | ProtocolError::BadOpCode
        | ProtocolError::ContinuationNotStarted
        | ProtocolError::ContinuationStarted
        | ProtocolError::ContinuationFragment(_)
        | ProtocolError::InvalidReservedBits => (CloseCode::Protocol, "protocol violation"),
        ProtocolError::Io(_) => (CloseCode::Protocol, "protocol or transport I/O error"),
    };

    CloseReason {
        code,
        description: Some(description.to_owned()),
    }
}

/// Stateful receive session that drives reassembly and close coordination over decoded
/// [`Frame`]s.
///
/// The session does not own the codec or the decode buffer; the surrounding stream keeps
/// those and calls [`WsSession::process_frame`] for every decoded frame.
#[derive(Debug)]
pub struct WsSession {
    phase: SessionPhase,
    assembler: FragmentAssembler,
}

impl WsSession {
    /// Create a new session with a cumulative reassembly limit of `max_message_size` bytes.
    pub fn new(max_message_size: usize) -> Self {
        Self {
            phase: SessionPhase::Established,
            assembler: FragmentAssembler::new(max_message_size),
        }
    }

    /// Current session phase.
    pub fn phase(&self) -> SessionPhase {
        self.phase
    }

    /// The fragment assembler (mainly useful for diagnostics/tests).
    pub fn assembler(&self) -> &FragmentAssembler {
        &self.assembler
    }

    /// Discard any in-progress fragmented message.
    pub fn reset_assembly(&mut self) {
        self.assembler.reset();
        if self.phase == SessionPhase::Reassembling {
            self.phase = SessionPhase::Established;
        }
    }

    /// Process one decoded frame.
    ///
    /// Returns `Ok(Some(message))` for a message that must be delivered to the actor
    /// (complete data message, or a control/close frame). Returns `Ok(None)` when a
    /// fragment was buffered internally and the next frame is needed.
    ///
    /// Control frames are routed straight through and never enter the assembler, so they
    /// may be interleaved with fragments without affecting content.
    pub fn process_frame(
        &mut self,
        frame: Frame,
        gate: &mut CloseGate,
    ) -> Result<Option<Message>, ProtocolError> {
        match frame {
            Frame::Ping(payload) => Ok(Some(Message::Ping(payload))),
            Frame::Pong(payload) => Ok(Some(Message::Pong(payload))),

            Frame::Close(reason) => {
                // A close can arrive before the final fragment of a fragmented message.
                // Abandon the partial assembly and release its buffer; the incomplete
                // message is never delivered.
                self.assembler.reset();
                self.phase = SessionPhase::CloseReceived;
                gate.note_peer_close(reason.clone());
                Ok(Some(Message::Close(reason)))
            }

            Frame::Text(data) => {
                let text = ByteString::try_from(data).map_err(|_| ProtocolError::InvalidUtf8)?;
                self.phase = SessionPhase::Established;
                Ok(Some(Message::Text(text)))
            }

            Frame::Binary(data) => {
                self.phase = SessionPhase::Established;
                Ok(Some(Message::Binary(data)))
            }

            Frame::Continuation(item) => match self.assembler.push_item(item)? {
                Some(message) => {
                    self.phase = SessionPhase::Established;
                    Ok(Some(message))
                }
                None => {
                    self.phase = SessionPhase::Reassembling;
                    Ok(None)
                }
            },
        }
    }

    /// Handle a decoder/processing error: release partial state and record the canonical
    /// protocol close in `gate`. Returns the reason that should be sent.
    pub fn note_error(&mut self, err: &ProtocolError, gate: &mut CloseGate) -> CloseReason {
        self.assembler.reset();
        let reason = close_reason_for_protocol_error(err);
        gate.protocol_close(reason.clone());
        reason
    }

    /// Release all session state (stream cancellation/drop).
    pub fn release(&mut self, gate: &mut CloseGate) {
        self.assembler.reset();
        self.phase = SessionPhase::Closed;
        gate.mark_closed();
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn assembler_joins_fragments_into_one_message_once() {
        let mut asm = FragmentAssembler::new(1024);

        assert!(matches!(
            asm.push_item(Item::FirstText(Bytes::from("Hel"))),
            Ok(None)
        ));
        assert!(asm.is_assembling());
        assert_eq!(asm.buffered_len(), 3);

        assert!(matches!(
            asm.push_item(Item::Continue(Bytes::from("lo "))),
            Ok(None)
        ));
        assert_eq!(asm.buffered_len(), 6);

        let msg = asm.push_item(Item::Last(Bytes::from("World"))).unwrap();
        assert_eq!(
            msg,
            Some(Message::Text(ByteString::from_static("Hello World")))
        );
        assert!(!asm.is_assembling());
        assert_eq!(asm.buffered_len(), 0);

        // The completed chain cannot be finished again.
        assert!(matches!(
            asm.push_item(Item::Last(Bytes::from("!"))),
            Err(ProtocolError::ContinuationNotStarted)
        ));
    }

    #[test]
    fn assembler_binary_chain_preserves_bytes() {
        let mut asm = FragmentAssembler::new(1024);
        asm.push_item(Item::FirstBinary(Bytes::from(vec![0, 1])))
            .unwrap();
        asm.push_item(Item::Continue(Bytes::from(vec![2, 3])))
            .unwrap();
        let msg = asm
            .push_item(Item::Last(Bytes::from(vec![4, 5])))
            .unwrap()
            .unwrap();
        assert_eq!(msg, Message::Binary(Bytes::from(vec![0, 1, 2, 3, 4, 5])));
    }

    #[test]
    fn assembler_rejects_duplicate_start() {
        let mut asm = FragmentAssembler::new(1024);
        asm.push_item(Item::FirstText(Bytes::from("a"))).unwrap();
        assert!(matches!(
            asm.push_item(Item::FirstText(Bytes::from("b"))),
            Err(ProtocolError::ContinuationStarted)
        ));
    }

    #[test]
    fn assembler_enforces_cumulative_size_and_releases_buffer() {
        let mut asm = FragmentAssembler::new(5);
        asm.push_item(Item::FirstText(Bytes::from("abc"))).unwrap();
        let err = asm
            .push_item(Item::Continue(Bytes::from("def")))
            .unwrap_err();
        assert!(matches!(err, ProtocolError::Overflow));
        // The oversized partial assembly was discarded.
        assert!(!asm.is_assembling());
        assert_eq!(asm.buffered_len(), 0);

        // The assembler is reusable after the abort.
        assert!(matches!(
            asm.push_item(Item::FirstText(Bytes::from("ok"))),
            Ok(None)
        ));
        let msg = asm.push_item(Item::Last(Bytes::new())).unwrap().unwrap();
        assert_eq!(msg, Message::Text(ByteString::from_static("ok")));
    }

    #[test]
    fn assembler_rejects_oversized_first_fragment() {
        let mut asm = FragmentAssembler::new(3);
        assert!(matches!(
            asm.push_item(Item::FirstBinary(Bytes::from(vec![1; 4]))),
            Err(ProtocolError::Overflow)
        ));
        assert!(!asm.is_assembling());
    }

    #[test]
    fn assembler_rejects_invalid_utf8_text() {
        let mut asm = FragmentAssembler::new(1024);
        asm.push_item(Item::FirstText(Bytes::from(vec![0xff])))
            .unwrap();
        let err = asm.push_item(Item::Last(Bytes::new())).unwrap_err();
        assert!(matches!(err, ProtocolError::InvalidUtf8));
    }

    #[test]
    fn reset_releases_partial_state() {
        let mut asm = FragmentAssembler::new(1024);
        asm.push_item(Item::FirstText(Bytes::from("partial")))
            .unwrap();
        assert!(asm.is_assembling());
        asm.reset();
        assert!(!asm.is_assembling());
        assert_eq!(asm.buffered_len(), 0);
    }

    #[test]
    fn control_frames_are_not_assembled() {
        let mut session = WsSession::new(1024);
        let mut gate = CloseGate::new();

        // Fragmented text with ping/pong interleaved between fragments.
        assert_eq!(
            session
                .process_frame(
                    Frame::Continuation(Item::FirstText(Bytes::from("a"))),
                    &mut gate
                )
                .unwrap(),
            None
        );
        assert_eq!(
            session
                .process_frame(Frame::Ping(Bytes::from("p")), &mut gate)
                .unwrap(),
            Some(Message::Ping(Bytes::from("p")))
        );
        assert_eq!(
            session
                .process_frame(
                    Frame::Continuation(Item::Continue(Bytes::from("b"))),
                    &mut gate
                )
                .unwrap(),
            None
        );
        assert_eq!(
            session
                .process_frame(Frame::Pong(Bytes::from("q")), &mut gate)
                .unwrap(),
            Some(Message::Pong(Bytes::from("q")))
        );
        let delivered = session
            .process_frame(Frame::Continuation(Item::Last(Bytes::from("c"))), &mut gate)
            .unwrap()
            .unwrap();

        // The control payloads never entered the text accumulation.
        assert_eq!(delivered, Message::Text(ByteString::from_static("abc")));
        assert_eq!(session.phase(), SessionPhase::Established);
        assert_eq!(gate.state(), CloseState::Open);
    }

    #[test]
    fn close_during_fragmentation_discards_partial_and_decides_echo() {
        let mut session = WsSession::new(1024);
        let mut gate = CloseGate::new();

        session
            .process_frame(
                Frame::Continuation(Item::FirstText(Bytes::from("hel"))),
                &mut gate,
            )
            .unwrap();
        session
            .process_frame(
                Frame::Continuation(Item::Continue(Bytes::from("lo"))),
                &mut gate,
            )
            .unwrap();
        assert_eq!(session.phase(), SessionPhase::Reassembling);

        let close = CloseReason::from(CloseCode::Normal);
        let out = session
            .process_frame(Frame::Close(Some(close.clone())), &mut gate)
            .unwrap()
            .unwrap();

        // The close is delivered exactly once as a close message.
        assert_eq!(out, Message::Close(Some(close.clone())));
        assert_eq!(session.phase(), SessionPhase::CloseReceived);
        assert!(!session.assembler().is_assembling());
        assert_eq!(gate.state(), CloseState::PeerCloseReceived);
        assert_eq!(gate.source(), Some(CloseSource::PeerEcho));
        assert_eq!(gate.reason(), Some(&close));

        // A second peer close cannot establish a second decision.
        assert!(!gate.note_peer_close(Some(CloseReason::from(CloseCode::Away))));
        assert_eq!(gate.reason(), Some(&close));
    }

    #[test]
    fn gate_emits_single_close_for_repeated_actor_requests() {
        let mut gate = CloseGate::new();

        let first = gate
            .offer_actor_close(Some(CloseReason::from(CloseCode::Normal)))
            .unwrap();
        assert_eq!(first, Some(CloseReason::from(CloseCode::Normal)));
        gate.mark_emitted();

        // Any further actor close (e.g. a catch-all handler firing again) is suppressed.
        assert_eq!(
            gate.offer_actor_close(Some(CloseReason::from(CloseCode::Error))),
            None
        );
        assert_eq!(gate.state(), CloseState::CloseEmitted);
    }

    #[test]
    fn protocol_close_takes_precedence_over_actor_close() {
        let mut gate = CloseGate::new();

        let size = close_reason_for_protocol_error(&ProtocolError::Overflow);
        assert_eq!(size.code, CloseCode::Size);
        assert!(gate.protocol_close(size.clone()));

        // The actor's generic error close must not replace the protocol code.
        let encoded = gate
            .offer_actor_close(Some(CloseReason::from(CloseCode::Error)))
            .unwrap()
            .unwrap();
        assert_eq!(encoded.code, CloseCode::Size);

        gate.mark_emitted();
        assert_eq!(
            gate.offer_actor_close(Some(CloseReason::from(CloseCode::Error))),
            None
        );
    }

    #[test]
    fn actor_close_without_system_event_is_used() {
        let mut gate = CloseGate::new();
        let reason = CloseReason::from((CloseCode::Policy, "nope"));
        let offered = gate.offer_actor_close(Some(reason.clone())).unwrap();
        assert_eq!(offered, Some(reason));
        assert_eq!(gate.source(), Some(CloseSource::Actor));
    }

    #[test]
    fn system_close_is_injected_when_actor_does_not_echo() {
        let mut gate = CloseGate::new();
        gate.note_peer_close(Some(CloseReason::from(CloseCode::Normal)));

        // The actor ignored the close; the output side still owes one echo.
        let pending = gate.take_system_close().unwrap();
        assert_eq!(pending.code, CloseCode::Normal);
        gate.mark_emitted();
        assert!(gate.take_system_close().is_none());
    }

    #[test]
    fn error_mapping_distinguishes_protocol_classes() {
        assert_eq!(
            close_reason_for_protocol_error(&ProtocolError::Overflow).code,
            CloseCode::Size
        );
        assert_eq!(
            close_reason_for_protocol_error(&ProtocolError::InvalidLength(200)).code,
            CloseCode::Protocol
        );
        assert_eq!(
            close_reason_for_protocol_error(&ProtocolError::BadOpCode).code,
            CloseCode::Protocol
        );
        assert_eq!(
            close_reason_for_protocol_error(&ProtocolError::InvalidOpcode(0x9)).code,
            CloseCode::Protocol
        );
        assert_eq!(
            close_reason_for_protocol_error(&ProtocolError::UnmaskedFrame).code,
            CloseCode::Protocol
        );
        assert_eq!(
            close_reason_for_protocol_error(&ProtocolError::ContinuationStarted).code,
            CloseCode::Protocol
        );
        assert_eq!(
            close_reason_for_protocol_error(&ProtocolError::InvalidUtf8).code,
            CloseCode::Invalid
        );
        assert_eq!(
            close_reason_for_protocol_error(&ProtocolError::InvalidReservedBits).code,
            CloseCode::Protocol
        );
    }

    #[test]
    fn session_note_error_records_protocol_close_and_resets() {
        let mut session = WsSession::new(16);
        let mut gate = CloseGate::new();
        session
            .process_frame(
                Frame::Continuation(Item::FirstBinary(Bytes::from("partial"))),
                &mut gate,
            )
            .unwrap();

        let reason = session.note_error(&ProtocolError::Overflow, &mut gate);
        assert_eq!(reason.code, CloseCode::Size);
        assert!(!session.assembler().is_assembling());
        assert_eq!(gate.source(), Some(CloseSource::Protocol));
    }

    #[test]
    fn release_marks_closed_and_clears_decision() {
        let mut session = WsSession::new(16);
        let mut gate = CloseGate::new();
        gate.note_peer_close(None);
        session.release(&mut gate);
        assert_eq!(session.phase(), SessionPhase::Closed);
        assert_eq!(gate.state(), CloseState::Closed);
        assert!(gate.reason().is_none());
    }
}

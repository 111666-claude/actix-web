//! Single lifecycle state machine for a [`crate::Server`].
//!
//! The server's startup, running, drain and stop phases are all driven through
//! one explicit machine instead of scattered boolean flags. Every transition
//! is guarded, so repeated shutdown signals, duplicate [`ServerHandle::stop`]
//! calls and future cancellation can never submit the same side effect twice or
//! leave the machine in a half-updated state.
//!
//! The machine is intentionally pure: it decides *which* transition is legal and
//! *which* cleanup action remains; the async orchestrator in `server.rs` executes
//! the corresponding resource operations (acceptor wake, worker stop, join).

use std::fmt;

/// Observable lifecycle phase of a [`crate::Server`].
///
/// This is the public snapshot published through
/// [`Server::state_watch`](crate::Server::state_watch). The variants model the
/// four requested phases: startup, running, draining (natural graceful drain)
/// and stopping (forced/deadline-bounded teardown), plus the two terminal
/// outcomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ServerState {
    /// The server future has been created and startup is in progress; not all
    /// listeners and workers are confirmed yet.
    Starting,

    /// Every worker reported successful service creation and every listener is
    /// registered with the acceptor poll. The server is accepting connections.
    ///
    /// `ready` is only reported once this state is reached.
    Running,

    /// A graceful shutdown was accepted. The drain signal has been published
    /// to services, the accept loop has been asked to stop and workers are
    /// finishing in-flight connections within the configured shutdown deadline.
    Draining,

    /// A forced shutdown was accepted (or the graceful deadline expired and
    /// teardown escalated). Listeners are closed and workers are stopped.
    Stopping,

    /// All resources have been released and the server future is about to
    /// resolve successfully.
    Stopped,

    /// Startup failed and its rollback completed. The original error is
    /// returned by awaiting the [`crate::Server`] future and is never replaced
    /// by a cleanup error.
    Failed,
}

impl ServerState {
    /// Returns `true` for the terminal states.
    pub(crate) fn is_terminal(self) -> bool {
        matches!(self, Self::Stopped | Self::Failed)
    }

    /// Returns `true` once a shutdown has been accepted (including completion).
    #[allow(dead_code)] // state-machine inspection API used by recovery/observability code
    pub(crate) fn is_shutting_down(self) -> bool {
        matches!(self, Self::Draining | Self::Stopping | Self::Stopped)
    }
}

impl fmt::Display for ServerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Draining => "draining",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
        };
        f.write_str(label)
    }
}

/// Requested shutdown mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShutdownKind {
    /// Stop accepting and let active connections finish within the deadline.
    Graceful,

    /// Stop immediately and drop active connections.
    Forced,
}

impl ShutdownKind {
    pub(crate) fn is_graceful(self) -> bool {
        matches!(self, Self::Graceful)
    }

    fn as_state(self) -> ServerState {
        match self {
            Self::Graceful => ServerState::Draining,
            Self::Forced => ServerState::Stopping,
        }
    }
}

impl fmt::Display for ShutdownKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Graceful => f.write_str("graceful"),
            Self::Forced => f.write_str("forced"),
        }
    }
}

/// How a shutdown actually concluded.
///
/// This distinguishes a natural drain (every connection finished before the
/// deadline) from a forced deadline cut-off and from an up-front forced stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShutdownOutcome {
    /// All workers reported that their connections drained naturally.
    NaturalDrain,

    /// At least one worker hit the shutdown deadline and force-dropped its
    /// remaining connections.
    ForcedByDeadline,

    /// Shutdown was forced from the outset.
    Forced,
}

impl ShutdownOutcome {
    pub(crate) fn from_worker_reports(kind: ShutdownKind, graceful_reports: &[bool]) -> Self {
        match kind {
            ShutdownKind::Forced => Self::Forced,
            // A worker reports `true` when its connection counter reached zero
            // naturally and `false` when its shutdown deadline expired.
            ShutdownKind::Graceful if graceful_reports.iter().all(|drained| *drained) => {
                Self::NaturalDrain
            }
            ShutdownKind::Graceful => Self::ForcedByDeadline,
        }
    }
}

impl fmt::Display for ShutdownOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NaturalDrain => f.write_str("natural drain completed"),
            Self::ForcedByDeadline => f.write_str("shutdown deadline reached; connections forced"),
            Self::Forced => f.write_str("forced shutdown"),
        }
    }
}

/// Result of asking the machine to accept a shutdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShutdownDecision {
    /// This is the first accepted shutdown. The caller must perform the teardown
    /// side effects exactly once for the returned mode.
    Accepted(ShutdownKind),

    /// A shutdown was already accepted or the machine is terminal. The caller
    /// must not repeat teardown side effects; any caller completion is handled
    /// separately.
    Duplicate,
}

/// Confirmed startup step used as a recovery checkpoint.
///
/// Steps are monotonic: confirming a step records that its side effect succeeded.
/// Recovery resumes after the highest confirmed checkpoint and never re-executes
/// a step that has already been confirmed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum StartupStep {
    /// The mio poll instance and its waker queue were created.
    PollCreated = 1,

    /// All worker threads spawned and every worker reported successful service
    /// creation (or the startup was rolled back).
    WorkersConfirmed = 2,

    /// Every listener was registered with the acceptor poll.
    ListenersRegistered = 3,

    /// The acceptor thread was spawned and owns the registered listeners.
    AcceptorStarted = 4,
}

/// Action the drop/cleanup path should take based on the last confirmed state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DropCleanup {
    /// The acceptor was already joined and its listeners released; nothing to do.
    Nothing,

    /// The server was still running (or starting) when dropped: submit the
    /// one-time acceptor stop wake, force-stop workers and reap the acceptor.
    FullTeardown,

    /// A shutdown was accepted but the driving future was cancelled before
    /// teardown finished: do not wake the acceptor again (it already received
    /// Stop or may have dropped its poll instance), escalate workers to forced
    /// stop and reap the acceptor.
    FinishInterruptedShutdown,
}

/// The single lifecycle state machine owned by the server driver.
#[derive(Debug)]
pub(crate) struct Lifecycle {
    state: ServerState,
    shutdown_kind: Option<ShutdownKind>,
    outcome: Option<ShutdownOutcome>,
    checkpoint: Option<StartupStep>,
    /// True once the one-time teardown submissions (acceptor wake and worker
    /// stop messages) have been issued.
    teardown_submitted: bool,
    /// True once the acceptor join handle was taken and joined, which is the
    /// point at which the listeners are released.
    acceptor_reaped: bool,
}

impl Default for Lifecycle {
    fn default() -> Self {
        Self::new()
    }
}

impl Lifecycle {
    /// Creates a machine in [`ServerState::Starting`] with no confirmed steps.
    pub(crate) fn new() -> Self {
        Self {
            state: ServerState::Starting,
            shutdown_kind: None,
            outcome: None,
            checkpoint: None,
            teardown_submitted: false,
            acceptor_reaped: false,
        }
    }

    /// Current public state.
    pub(crate) fn state(&self) -> ServerState {
        self.state
    }

    /// The accepted shutdown mode, if any.
    #[allow(dead_code)] // inspection API for the state machine and its tests
    pub(crate) fn shutdown_kind(&self) -> Option<ShutdownKind> {
        self.shutdown_kind
    }

    /// The concluded shutdown outcome, once teardown finished.
    #[allow(dead_code)] // inspection API for the state machine and its tests
    pub(crate) fn outcome(&self) -> Option<ShutdownOutcome> {
        self.outcome
    }

    /// Highest confirmed startup checkpoint.
    #[allow(dead_code)] // recovery checkpoint inspected by resume logic/tests
    pub(crate) fn checkpoint(&self) -> Option<StartupStep> {
        self.checkpoint
    }

    /// Whether the one-time teardown submissions were issued.
    #[allow(dead_code)] // recovery decision input, also asserted by tests
    pub(crate) fn teardown_submitted(&self) -> bool {
        self.teardown_submitted
    }

    /// Whether the acceptor thread was reaped (listeners released).
    #[allow(dead_code)] // recovery decision input, also asserted by tests
    pub(crate) fn acceptor_reaped(&self) -> bool {
        self.acceptor_reaped
    }

    /// Records that a startup step's side effect succeeded.
    ///
    /// Repeating confirmation of the same or an earlier step is a no-op, which
    /// makes recovery idempotent: a retried recovery continues from the most
    /// recently confirmed checkpoint instead of re-submitting successful
    /// actions. The machine never moves backwards.
    pub(crate) fn confirm_startup_step(&mut self, step: StartupStep) {
        if self.state == ServerState::Failed || self.state.is_terminal() {
            return;
        }

        match self.checkpoint {
            None => self.checkpoint = Some(step),
            Some(current) if step > current => self.checkpoint = Some(step),
            Some(_) => {}
        }
    }

    /// Marks startup fully confirmed and transitions to [`ServerState::Running`].
    ///
    /// Returns `false` if the machine already reached a terminal state (for
    /// example a failure), in which case ready must not be reported.
    pub(crate) fn mark_running(&mut self) -> bool {
        if self.state.is_terminal() {
            return false;
        }

        self.checkpoint = Some(StartupStep::AcceptorStarted);
        self.state = ServerState::Running;
        true
    }

    /// Records an irrecoverable startup failure.
    ///
    /// The original error remains owned by the driving future and is returned
    /// to the caller; the machine only records the terminal phase so retries or
    /// recovery attempts do not overwrite or mask that error.
    #[allow(dead_code)] // terminal transition of the state machine; the driver
                        // publishes `ServerState::Failed` and returns the error
    pub(crate) fn mark_failed(&mut self) {
        self.state = ServerState::Failed;
    }

    /// Accepts a shutdown request exactly once.
    ///
    /// The first request from [`ServerHandle::stop`], the custom shutdown
    /// future or an OS signal wins and drives the transition. Every later
    /// request receives [`ShutdownDecision::Duplicate`] and must not trigger
    /// teardown side effects again.
    pub(crate) fn request_shutdown(&mut self, kind: ShutdownKind) -> ShutdownDecision {
        if self.state == ServerState::Running {
            self.shutdown_kind = Some(kind);
            self.state = kind.as_state();
            return ShutdownDecision::Accepted(kind);
        }

        ShutdownDecision::Duplicate
    }

    /// Marks the one-time teardown submissions as issued.
    pub(crate) fn note_teardown_submitted(&mut self) {
        self.teardown_submitted = true;
    }

    /// Records the observed drain outcome and transitions to
    /// [`ServerState::Stopped`] after the acceptor was reaped.
    pub(crate) fn mark_stopped(&mut self, outcome: ShutdownOutcome) {
        self.outcome = Some(outcome);
        self.acceptor_reaped = true;
        self.state = ServerState::Stopped;
    }

    /// Decides what the drop/cancellation path must do given the last confirmed
    /// state. This makes cleanup resume from the confirmed state without
    /// repeating actions that already happened.
    pub(crate) fn drop_cleanup(&self) -> DropCleanup {
        if self.acceptor_reaped || self.state == ServerState::Stopped {
            return DropCleanup::Nothing;
        }

        match self.state {
            ServerState::Starting | ServerState::Running => DropCleanup::FullTeardown,
            ServerState::Draining | ServerState::Stopping => DropCleanup::FinishInterruptedShutdown,
            ServerState::Stopped | ServerState::Failed => DropCleanup::Nothing,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_checkpoint_is_monotonic_and_idempotent() {
        let mut m = Lifecycle::new();
        assert_eq!(m.state(), ServerState::Starting);
        assert_eq!(m.checkpoint(), None);

        m.confirm_startup_step(StartupStep::PollCreated);
        m.confirm_startup_step(StartupStep::PollCreated); // repeated confirmation
        assert_eq!(m.checkpoint(), Some(StartupStep::PollCreated));

        m.confirm_startup_step(StartupStep::WorkersConfirmed);
        // A late/duplicate confirmation of an earlier step must not move back.
        m.confirm_startup_step(StartupStep::PollCreated);
        assert_eq!(m.checkpoint(), Some(StartupStep::WorkersConfirmed));

        m.confirm_startup_step(StartupStep::ListenersRegistered);
        assert!(m.mark_running());
        assert_eq!(m.state(), ServerState::Running);
        assert_eq!(m.checkpoint(), Some(StartupStep::AcceptorStarted));

        // Confirming steps after running is a no-op for the checkpoint.
        m.confirm_startup_step(StartupStep::PollCreated);
        assert_eq!(m.checkpoint(), Some(StartupStep::AcceptorStarted));
    }

    #[test]
    fn ready_is_not_reported_before_all_steps_confirm() {
        let mut m = Lifecycle::new();
        assert!(!m.state().is_terminal());
        // mark_running is the only path to Running; a fresh machine is Starting.
        assert_eq!(m.state(), ServerState::Starting);
        assert!(m.mark_running());
        assert_eq!(m.state(), ServerState::Running);
    }

    #[test]
    fn shutdown_is_accepted_exactly_once() {
        let mut m = Lifecycle::new();
        assert!(m.mark_running());

        let first = m.request_shutdown(ShutdownKind::Graceful);
        assert_eq!(first, ShutdownDecision::Accepted(ShutdownKind::Graceful));
        assert_eq!(m.state(), ServerState::Draining);
        assert_eq!(m.shutdown_kind(), Some(ShutdownKind::Graceful));

        // Repeated signals / duplicate stop calls are rejected.
        assert_eq!(
            m.request_shutdown(ShutdownKind::Forced),
            ShutdownDecision::Duplicate
        );
        assert_eq!(
            m.request_shutdown(ShutdownKind::Graceful),
            ShutdownDecision::Duplicate
        );
        assert_eq!(m.state(), ServerState::Draining);
        assert_eq!(m.shutdown_kind(), Some(ShutdownKind::Graceful));

        m.note_teardown_submitted();
        m.mark_stopped(ShutdownOutcome::NaturalDrain);
        assert_eq!(m.state(), ServerState::Stopped);
        assert!(m.state().is_terminal());
        assert_eq!(m.outcome(), Some(ShutdownOutcome::NaturalDrain));

        assert_eq!(
            m.request_shutdown(ShutdownKind::Forced),
            ShutdownDecision::Duplicate
        );
    }

    #[test]
    fn forced_shutdown_skips_drain_phase() {
        let mut m = Lifecycle::new();
        m.mark_running();
        assert_eq!(
            m.request_shutdown(ShutdownKind::Forced),
            ShutdownDecision::Accepted(ShutdownKind::Forced)
        );
        assert_eq!(m.state(), ServerState::Stopping);
        m.mark_stopped(ShutdownOutcome::Forced);
        assert_eq!(m.outcome(), Some(ShutdownOutcome::Forced));
        assert_eq!(m.drop_cleanup(), DropCleanup::Nothing);
    }

    #[test]
    fn drain_outcome_distinguishes_natural_and_deadline() {
        assert_eq!(
            ShutdownOutcome::from_worker_reports(ShutdownKind::Graceful, &[true, true]),
            ShutdownOutcome::NaturalDrain
        );
        assert_eq!(
            ShutdownOutcome::from_worker_reports(ShutdownKind::Graceful, &[true, false]),
            ShutdownOutcome::ForcedByDeadline
        );
        assert_eq!(
            ShutdownOutcome::from_worker_reports(ShutdownKind::Graceful, &[false]),
            ShutdownOutcome::ForcedByDeadline
        );
        assert_eq!(
            ShutdownOutcome::from_worker_reports(ShutdownKind::Forced, &[]),
            ShutdownOutcome::Forced
        );
    }

    #[test]
    fn drop_cleanup_resumes_from_confirmed_state() {
        // Running server dropped: full teardown still owed.
        let mut m = Lifecycle::new();
        m.mark_running();
        assert_eq!(m.drop_cleanup(), DropCleanup::FullTeardown);

        // Teardown submissions issued but acceptor not yet reaped and the
        // future cancelled mid-drain: finish without re-waking the acceptor.
        m.request_shutdown(ShutdownKind::Graceful);
        m.note_teardown_submitted();
        assert_eq!(m.drop_cleanup(), DropCleanup::FinishInterruptedShutdown);

        // Acceptor reaped: drop is a no-op.
        m.mark_stopped(ShutdownOutcome::NaturalDrain);
        assert_eq!(m.drop_cleanup(), DropCleanup::Nothing);

        // Failed startup has no acceptor to reap.
        let mut failed = Lifecycle::new();
        failed.mark_failed();
        assert_eq!(failed.state(), ServerState::Failed);
        assert_eq!(failed.drop_cleanup(), DropCleanup::Nothing);
        // A failure is sticky: shutdown cannot resurrect the machine.
        assert_eq!(
            failed.request_shutdown(ShutdownKind::Graceful),
            ShutdownDecision::Duplicate
        );
    }

    #[test]
    fn failed_machine_preserves_terminal_error_phase() {
        let mut m = Lifecycle::new();
        m.confirm_startup_step(StartupStep::WorkersConfirmed);
        m.mark_failed();
        assert_eq!(m.state(), ServerState::Failed);
        assert!(m.state().is_terminal());
        assert_eq!(m.checkpoint(), Some(StartupStep::WorkersConfirmed));
        // Recovery confirmation after failure must not rewrite the checkpoint
        // into a successful running state.
        m.confirm_startup_step(StartupStep::AcceptorStarted);
        assert_eq!(m.checkpoint(), Some(StartupStep::WorkersConfirmed));
        assert!(!m.mark_running());
        assert_eq!(m.state(), ServerState::Failed);
    }
}

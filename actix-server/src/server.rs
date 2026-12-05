use std::{
    future::Future,
    io, mem,
    pin::Pin,
    task::{Context, Poll},
    thread,
    time::Duration,
};

use actix_rt::{time::sleep, System};
use futures_core::{future::BoxFuture, Stream};
use futures_util::stream::StreamExt as _;
use tokio::sync::{mpsc::UnboundedReceiver, oneshot, watch};
use tracing::{error, info};

use crate::{
    accept::Accept,
    builder::ServerBuilder,
    join_all::join_all,
    lifecycle::{
        DropCleanup, Lifecycle, ServerState, ShutdownDecision, ShutdownKind, ShutdownOutcome,
    },
    service::InternalServiceFactory,
    signals::{OsSignals, SignalKind, StopSignal},
    waker_queue::{WakerInterest, WakerQueue},
    worker::{ServerWorker, ServerWorkerConfig, WorkerHandleServer},
    ServerHandle,
};

const SYSTEM_STOP_DELAY: Duration = Duration::from_millis(300);

#[derive(Debug)]
pub(crate) enum ServerCommand {
    /// Worker failed to accept connection, indicating a probable panic.
    ///
    /// Contains index of faulted worker.
    WorkerFaulted(usize),

    /// Pause accepting connections.
    ///
    /// Contains return channel to notify caller of successful state change.
    Pause(oneshot::Sender<()>),

    /// Resume accepting connections.
    ///
    /// Contains return channel to notify caller of successful state change.
    Resume(oneshot::Sender<()>),

    /// Stop accepting connections and begin shutdown procedure.
    Stop {
        /// True if shut down should be graceful.
        graceful: bool,

        /// Return channel to notify caller that shutdown is complete.
        completion: Option<oneshot::Sender<()>>,

        /// Force System exit when true, overriding `ServerBuilder::system_exit()` if it is false.
        force_system_stop: bool,
    },
}

/// General purpose TCP server that runs services receiving Tokio `TcpStream`s.
///
/// Handles creating worker threads, restarting faulted workers, connection accepting, and
/// back-pressure logic.
///
/// Creates a worker per CPU core (or the number specified in [`ServerBuilder::workers`]) and
/// distributes connections with a round-robin strategy.
///
/// The [Server] must be awaited or polled in order to start running. It will resolve when the
/// server has fully shut down.
///
/// # Lifecycle State Machine
///
/// Startup, running, draining and stopping are coordinated by a single
/// [`Lifecycle`](crate::lifecycle::Lifecycle) state machine. The server only reports
/// [`ServerState::Running`] (see [`Server::state_watch`] and [`Server::ready`]) after every worker
/// has confirmed service creation and every listener has been registered and the acceptor thread
/// started. If any startup step fails, all resources started for this run are rolled back and the
/// original error is returned from awaiting the `Server`.
///
/// A shutdown request is accepted exactly once. A graceful shutdown first publishes the drain
/// signal so protocol services can finish in-flight requests, then stops the accept loop and
/// waits for workers to drain within [`ServerBuilder::shutdown_timeout`]. A worker that is still
/// alive at the deadline is force dropped. Repeated signals or duplicate stop commands do not
/// repeat teardown side effects.
///
/// # Shutdown Signals
///
/// On UNIX systems, `SIGTERM` will start a graceful shutdown and `SIGQUIT` or `SIGINT` will start a
/// forced shutdown. On Windows, a Ctrl-C signal will start a forced shutdown.
///
/// A graceful shutdown will wait for all workers to stop first.
///
/// # Drop Behavior
///
/// Dropping a running server closes its listeners and requests **forced** worker shutdown,
/// including when graceful shutdown is still in progress. Cleanup resumes from the last
/// confirmed lifecycle state: an acceptor that already received Stop is not woken again.
///
/// Drop waits for the acceptor thread to exit, but does not wait for worker threads to exit. Keep
/// polling the server until it completes to finish a graceful shutdown.
///
/// # Examples
///
/// The following is a TCP echo server. Test using `telnet 127.0.0.1 8080`.
///
/// ```no_run
/// use std::io;
///
/// use actix_rt::net::TcpStream;
/// use actix_server::Server;
/// use actix_service::{fn_service, ServiceFactoryExt as _};
/// use bytes::BytesMut;
/// use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
///
/// #[actix_rt::main]
/// async fn main() -> io::Result<()> {
///     let bind_addr = ("127.0.0.1", 8080);
///
///     Server::build()
///         .bind("echo", bind_addr, move || {
///             fn_service(move |mut stream: TcpStream| {
///                 async move {
///                     let mut size = 0;
///                     let mut buf = BytesMut::new();
///
///                     loop {
///                         match stream.read_buf(&mut buf).await {
///                             // end of stream; bail from loop
///                             Ok(0) => break,
///
///                             // write bytes back to stream
///                             Ok(bytes_read) => {
///                                 stream.write_all(&buf[size..]).await.unwrap();
///                                 size += bytes_read;
///                             }
///
///                             Err(err) => {
///                                 eprintln!("Stream Error: {:?}", err);
///                                 return Err(());
///                             }
///                         }
///                     }
///
///                     Ok(())
///                 }
///             })
///             .map_err(|err| eprintln!("Service Error: {:?}", err))
///         })?
///         .run()
///         .await
/// }
/// ```
#[must_use = "Server does nothing unless you `.await` or poll it"]
pub struct Server {
    handle: ServerHandle,
    state_rx: watch::Receiver<ServerState>,
    fut: BoxFuture<'static, io::Result<()>>,
}

impl Server {
    /// Create server build.
    pub fn build() -> ServerBuilder {
        ServerBuilder::default()
    }

    pub(crate) fn new(builder: ServerBuilder) -> Self {
        let (state_tx, state_rx) = watch::channel(ServerState::Starting);
        let handle = ServerHandle::new(builder.cmd_tx.clone());

        Server {
            handle,
            state_rx,
            fut: Box::pin(ServerInner::run(builder, state_tx)),
        }
    }

    /// Get a `Server` handle that can be used issue commands and change it's state.
    ///
    /// See [ServerHandle](ServerHandle) for usage.
    pub fn handle(&self) -> ServerHandle {
        self.handle.clone()
    }

    /// Returns a snapshot of the server's current lifecycle state.
    ///
    /// The state transitions through [`ServerState::Starting`] →
    /// [`ServerState::Running`] → [`ServerState::Draining`] /
    /// [`ServerState::Stopping`] → [`ServerState::Stopped`], or
    /// [`ServerState::Failed`] when startup rollback failed to start the server.
    pub fn state(&self) -> ServerState {
        *self.state_rx.borrow()
    }

    /// Returns a watch receiver that tracks lifecycle state changes.
    ///
    /// The receiver is cloned so callers can wait on state transitions while the
    /// [`Server`] future is driven elsewhere (for example by a runtime task).
    pub fn state_watch(&self) -> watch::Receiver<ServerState> {
        self.state_rx.clone()
    }

    /// Resolves once the server has fully started and is accepting connections.
    ///
    /// "Fully started" means every worker confirmed service creation and every
    /// listener was registered, i.e. the state machine reached
    /// [`ServerState::Running`].
    ///
    /// If startup fails, the future resolves when the state reaches
    /// [`ServerState::Failed`]; await the [`Server`] future itself to retrieve the
    /// original startup error. If the server is already stopping or stopped when
    /// called, it resolves immediately.
    pub async fn ready(&self) {
        let mut rx = self.state_rx.clone();

        if matches!(
            *rx.borrow(),
            ServerState::Running | ServerState::Stopped | ServerState::Failed
        ) {
            return;
        }

        while rx.changed().await.is_ok() {
            if matches!(
                *rx.borrow(),
                ServerState::Running | ServerState::Stopped | ServerState::Failed
            ) {
                return;
            }
        }
    }
}

impl Future for Server {
    type Output = io::Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut Pin::into_inner(self).fut).poll(cx)
    }
}

pub struct ServerInner {
    /// Single lifecycle state machine coordinating every phase transition.
    lifecycle: Lifecycle,

    /// Publishes lifecycle state to [`Server::state_watch`] observers.
    state_tx: watch::Sender<ServerState>,

    worker_handles: Vec<WorkerHandleServer>,
    accept_handle: Option<thread::JoinHandle<()>>,
    worker_config: ServerWorkerConfig,
    services: Vec<Box<dyn InternalServiceFactory>>,
    waker_queue: WakerQueue,
    system_stop: bool,
    graceful_shutdown_tx: watch::Sender<()>,
}

impl ServerInner {
    /// Top-level driver: preserves the original startup error and publishes the
    /// terminal lifecycle state.
    async fn run(builder: ServerBuilder, state_tx: watch::Sender<ServerState>) -> io::Result<()> {
        match Self::drive(builder, state_tx.clone()).await {
            Ok(()) => {
                let _ = state_tx.send(ServerState::Stopped);
                Ok(())
            }
            Err(err) => {
                let _ = state_tx.send(ServerState::Failed);
                Err(err)
            }
        }
    }

    async fn drive(builder: ServerBuilder, state_tx: watch::Sender<ServerState>) -> io::Result<()> {
        let lifecycle = Lifecycle::new();
        let (mut this, mut mux) = Self::run_sync(builder, state_tx, lifecycle)?;

        // All startup steps succeeded; only now report ready.
        if this.lifecycle.mark_running() {
            this.publish(ServerState::Running);
        }

        while let Some(cmd) = mux.next().await {
            let terminal = this.handle_cmd(cmd).await;

            if terminal {
                // Commands (notably duplicate stop requests) may have queued while
                // the first shutdown was driving teardown. Acknowledge them so
                // every caller observes completion rather than a closed channel,
                // without re-running any teardown side effect.
                for queued in mux.try_drain_commands() {
                    this.acknowledge_queued_command(queued);
                }
                break;
            }
        }

        Ok(())
    }

    fn run_sync(
        mut builder: ServerBuilder,
        state_tx: watch::Sender<ServerState>,
        mut lifecycle: Lifecycle,
    ) -> io::Result<(Self, ServerEventMultiplexer)> {
        // Give log information on what runtime will be used.
        let is_actix = actix_rt::System::try_current().is_some();
        let is_tokio = tokio::runtime::Handle::try_current().is_ok();

        match (is_actix, is_tokio) {
            (true, _) => info!("Actix runtime found; starting in Actix runtime"),
            (_, true) => info!("Tokio runtime found; starting in existing Tokio runtime"),
            (_, false) => panic!("Actix or Tokio runtime not found; halting"),
        }

        for (_, name, lst) in &builder.sockets {
            info!(
                r#"starting service: "{}", workers: {}, listening on: {}"#,
                name,
                builder.threads,
                lst.local_addr()
            );
        }

        let sockets = mem::take(&mut builder.sockets)
            .into_iter()
            .map(|t| (t.0, t.2))
            .collect();

        // `Accept::start` performs the staged parallel startup and rolls back
        // every resource it created when any stage fails, returning the original
        // error unchanged.
        let (waker_queue, worker_handles, accept_handle) =
            Accept::start(sockets, &builder, &mut lifecycle)?;

        let mux = ServerEventMultiplexer {
            signal_fut: builder.shutdown_signal.map(StopSignal::Cancel).or_else(|| {
                builder
                    .listen_os_signals
                    .then(OsSignals::new)
                    .map(StopSignal::Os)
            }),
            cmd_rx: builder.cmd_rx,
        };

        let server = ServerInner {
            lifecycle,
            state_tx,
            waker_queue,
            accept_handle: Some(accept_handle),
            worker_handles,
            worker_config: builder.worker_config,
            services: builder.factories,
            system_stop: builder.exit,
            graceful_shutdown_tx: builder.graceful_shutdown_tx,
        };

        Ok((server, mux))
    }

    fn publish(&self, state: ServerState) {
        let _ = self.state_tx.send(state);
    }

    fn acknowledge_queued_command(&self, item: ServerCommand) {
        match item {
            ServerCommand::Stop { completion, .. } => {
                if let Some(tx) = completion {
                    let _ = tx.send(());
                }
            }
            ServerCommand::Pause(tx) | ServerCommand::Resume(tx) => {
                let _ = tx.send(());
            }
            // A faulted worker reported after shutdown started is irrelevant;
            // the restart must not run during teardown.
            ServerCommand::WorkerFaulted(_) => {}
        }
    }

    async fn handle_cmd(&mut self, item: ServerCommand) -> bool {
        match item {
            ServerCommand::Pause(tx) => {
                self.waker_queue.wake(WakerInterest::Pause);
                let _ = tx.send(());
                false
            }

            ServerCommand::Resume(tx) => {
                self.waker_queue.wake(WakerInterest::Resume);
                let _ = tx.send(());
                false
            }

            ServerCommand::Stop {
                graceful,
                completion,
                force_system_stop,
            } => {
                let kind = if graceful {
                    ShutdownKind::Graceful
                } else {
                    ShutdownKind::Forced
                };

                self.shutdown(kind, completion, force_system_stop).await;

                // The state machine reached a terminal stopped phase; the driver
                // loop terminates after draining duplicate commands.
                true
            }

            ServerCommand::WorkerFaulted(idx) => {
                // TODO: maybe just return with warning log if not found ?
                assert!(self.worker_handles.iter().any(|wrk| wrk.idx == idx));

                error!("Worker {idx} has died; restarting");

                let factories = self
                    .services
                    .iter()
                    .map(|service| service.clone_factory())
                    .collect();

                match ServerWorker::start(
                    idx,
                    factories,
                    self.waker_queue.clone(),
                    self.worker_config,
                ) {
                    Ok((handle_accept, handle_server)) => {
                        *self
                            .worker_handles
                            .iter_mut()
                            .find(|wrk| wrk.idx == idx)
                            .unwrap() = handle_server;

                        self.waker_queue.wake(WakerInterest::Worker(handle_accept));
                    }

                    Err(err) => error!("Can not restart worker {idx}: {err}"),
                };

                false
            }
        }
    }

    /// Runs the one-time shutdown transition.
    ///
    /// The lifecycle machine guarantees the teardown sequence is submitted at
    /// most once; duplicate requests only complete their own caller channel.
    async fn shutdown(
        &mut self,
        kind: ShutdownKind,
        completion: Option<oneshot::Sender<()>>,
        force_system_stop: bool,
    ) {
        let decision = self.lifecycle.request_shutdown(kind);

        let ShutdownDecision::Accepted(kind) = decision else {
            // A shutdown was already accepted (or the machine is terminal).
            // Never repeat the accept/worker teardown; just satisfy this caller.
            if let Some(tx) = completion {
                let _ = tx.send(());
            }
            return;
        };

        info!("server shutdown accepted: {kind}");
        self.publish(self.lifecycle.state());

        if kind.is_graceful() {
            // Notify every protocol service (e.g. HTTP/1 dispatchers) to drain
            // in-flight requests. This is published before the accept loop and
            // workers are told to stop so active connections keep being served.
            let _ = self.graceful_shutdown_tx.send_replace(());
        }

        // Stop the accept loop once. The acceptor owns the listening sockets and
        // releases them when its thread exits (reaped below / in Drop).
        self.waker_queue.wake(WakerInterest::Stop);

        // Submit the stop request to every worker once and collect the outcome
        // channels. For graceful shutdown the workers themselves enforce the
        // shutdown deadline and report natural drain vs deadline force.
        let worker_stops = self
            .worker_handles
            .iter()
            .map(|worker| worker.stop(kind.is_graceful()))
            .collect::<Vec<_>>();

        self.lifecycle.note_teardown_submitted();

        let outcome = if kind.is_graceful() {
            let reports = join_all(worker_stops)
                .await
                .into_iter()
                // A worker whose completion channel vanished died on its own;
                // treat its connections as not cleanly drained.
                .map(|report| report.unwrap_or(false))
                .collect::<Vec<_>>();

            ShutdownOutcome::from_worker_reports(kind, &reports)
        } else {
            // Forced shutdown: the workers close active connections as soon as
            // they poll the stop message; there is no drain to wait for.
            drop(worker_stops);
            ShutdownOutcome::Forced
        };

        // Wait for the acceptor thread to exit exactly once.
        if let Some(handle) = self.accept_handle.take() {
            handle
                .join()
                .expect("Accept thread must not panic in any case");
        }

        self.lifecycle.mark_stopped(outcome);
        self.publish(ServerState::Stopped);
        info!("server shutdown finished: {outcome}");

        if let Some(tx) = completion {
            let _ = tx.send(());
        }

        if self.system_stop || force_system_stop {
            sleep(SYSTEM_STOP_DELAY).await;
            System::try_current().as_ref().map(System::stop);
        }
    }

    fn map_signal(signal: SignalKind) -> ServerCommand {
        match signal {
            SignalKind::Cancel => {
                info!("Cancellation token/channel received; starting graceful shutdown");
                ServerCommand::Stop {
                    graceful: true,
                    completion: None,
                    force_system_stop: true,
                }
            }

            SignalKind::OsInt => {
                info!("SIGINT received; starting forced shutdown");
                ServerCommand::Stop {
                    graceful: false,
                    completion: None,
                    force_system_stop: true,
                }
            }

            SignalKind::OsTerm => {
                info!("SIGTERM received; starting graceful shutdown");
                ServerCommand::Stop {
                    graceful: true,
                    completion: None,
                    force_system_stop: true,
                }
            }

            SignalKind::OsQuit => {
                info!("SIGQUIT received; starting forced shutdown");
                ServerCommand::Stop {
                    graceful: false,
                    completion: None,
                    force_system_stop: true,
                }
            }
        }
    }
}

struct ServerEventMultiplexer {
    cmd_rx: UnboundedReceiver<ServerCommand>,
    signal_fut: Option<StopSignal>,
}

impl ServerEventMultiplexer {
    /// Non-blockingly drains commands already queued in the command channel.
    fn try_drain_commands(&mut self) -> Vec<ServerCommand> {
        let mut commands = Vec::new();
        while let Ok(cmd) = self.cmd_rx.try_recv() {
            commands.push(cmd);
        }
        commands
    }
}

impl Stream for ServerEventMultiplexer {
    type Item = ServerCommand;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = Pin::into_inner(self);

        if let Some(signal_fut) = &mut this.signal_fut {
            if let Poll::Ready(signal) = Pin::new(signal_fut).poll(cx) {
                this.signal_fut = None;
                return Poll::Ready(Some(ServerInner::map_signal(signal)));
            }
        }

        this.cmd_rx.poll_recv(cx)
    }
}

impl Drop for ServerInner {
    fn drop(&mut self) {
        // Resume cleanup from the last confirmed lifecycle state so a cancelled
        // or dropped server never leaves the acceptor thread or its listeners
        // behind, and never re-submits a Stop the acceptor already consumed.
        match self.lifecycle.drop_cleanup() {
            DropCleanup::Nothing => {}

            DropCleanup::FullTeardown => {
                if let Some(handle) = self.accept_handle.take() {
                    self.waker_queue.wake(WakerInterest::Stop);

                    for worker in &self.worker_handles {
                        drop(worker.stop(false));
                    }

                    // The acceptor owns the listeners. Wait for it to release them.
                    let _ = handle.join();
                }
            }

            DropCleanup::FinishInterruptedShutdown => {
                if let Some(handle) = self.accept_handle.take() {
                    // Shutdown may have started without completing. Do not wake an
                    // acceptor that has already received Stop and may have dropped
                    // its poll instance; escalate workers to forced shutdown.
                    for worker in &self.worker_handles {
                        drop(worker.stop(false));
                    }

                    // The acceptor owns the listeners. Wait for it to release them.
                    let _ = handle.join();
                }
            }
        }
    }
}

//! Regression tests for the single lifecycle state machine:
//! - readiness is reported only after every listener/worker is confirmed;
//! - multiple listeners all start and are all released on shutdown/rollback;
//! - repeated stop commands / signals execute teardown exactly once and every
//!   caller completes;
//! - graceful drain distinguishes natural completion from the forced deadline.

#![allow(clippy::let_underscore_future, missing_docs)]

use std::{
    net,
    sync::mpsc,
    time::{Duration, Instant},
};

use actix_rt::net::TcpStream;
use actix_server::{Server, ServerState, TestServer};
use actix_service::{fn_factory, fn_service};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    sync::watch,
};

fn unused_addr() -> net::SocketAddr {
    TestServer::unused_addr()
}

/// Wait until the published lifecycle state reaches `expected` or the deadline.
async fn wait_state(
    mut rx: watch::Receiver<ServerState>,
    expected: ServerState,
    timeout: Duration,
) -> ServerState {
    let result = tokio::time::timeout(timeout, async {
        loop {
            let current = *rx.borrow();
            if current == expected {
                return current;
            }
            if rx.changed().await.is_err() {
                return *rx.borrow();
            }
        }
    })
    .await;

    match result {
        Ok(state) => state,
        Err(_) => panic!(
            "timed out waiting for state {expected:?}; last state {:?}",
            *rx.borrow()
        ),
    }
}

fn assert_addr_refused(addr: net::SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if net::TcpStream::connect(addr).is_err() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "listener {addr} is still accepting"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Rebind with SO_REUSEADDR to prove the listening socket (and its accept loop)
/// has been released.
fn assert_addr_rebindable(addr: net::SocketAddr) {
    use socket2::{Domain, Protocol, Socket, Type};

    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))
        .expect("create socket");
    socket.set_reuse_address(true).expect("set reuse");
    socket
        .bind(&addr.into())
        .expect("address should be released after shutdown");
    socket.listen(1).expect("listen");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ready_is_reported_only_after_full_startup_and_stop_releases_listener() {
    let addr = unused_addr();

    let server = Server::build()
        .workers(1)
        .disable_signals()
        .shutdown_timeout(5)
        .bind("test", addr, || {
            fn_service(|_stream: TcpStream| async { Ok::<_, ()>(()) })
        })
        .unwrap()
        .run();

    let handle = server.handle();
    let state = server.state_watch();
    let driver = tokio::spawn(server);

    let running = wait_state(state.clone(), ServerState::Running, Duration::from_secs(10)).await;
    assert_eq!(running, ServerState::Running);

    // The server really accepts connections once Running is published.
    let mut client = TcpStream::connect(addr).await.expect("connect after ready");
    client.write_all(b"ping").await.unwrap();
    drop(client);

    tokio::time::timeout(Duration::from_secs(10), handle.stop(true))
        .await
        .expect("graceful stop should complete");

    let driver_result = tokio::time::timeout(Duration::from_secs(10), driver)
        .await
        .expect("server driver task should finish")
        .expect("driver task should not panic");
    driver_result.expect("server future should resolve Ok after shutdown");

    assert_eq!(*state.borrow(), ServerState::Stopped);
    assert_addr_refused(addr);
    assert_addr_rebindable(addr);

    // A duplicate stop after the server has fully stopped must resolve rather
    // than hang or panic.
    tokio::time::timeout(Duration::from_secs(2), handle.stop(true))
        .await
        .expect("duplicate stop after terminal state should resolve");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_parallel_listeners_close_on_graceful_stop() {
    let (listener_a, addr_a) = TestServer::unused_listener();
    let (listener_b, addr_b) = TestServer::unused_listener();

    let server = Server::build()
        .workers(1)
        .disable_signals()
        .shutdown_timeout(5)
        .listen("listener-a", listener_a, || {
            fn_service(|_stream: TcpStream| async { Ok::<_, ()>(()) })
        })
        .unwrap()
        .listen("listener-b", listener_b, || {
            fn_service(|_stream: TcpStream| async { Ok::<_, ()>(()) })
        })
        .unwrap()
        .run();

    let handle = server.handle();
    let state = server.state_watch();
    let driver = tokio::spawn(server);

    wait_state(state, ServerState::Running, Duration::from_secs(10)).await;

    // Both parallel listeners accept at the same time.
    let _ca = TcpStream::connect(addr_a)
        .await
        .expect("listener A accepts");
    let _cb = TcpStream::connect(addr_b)
        .await
        .expect("listener B accepts");

    tokio::time::timeout(Duration::from_secs(10), handle.stop(true))
        .await
        .expect("stop completes");

    let result = tokio::time::timeout(Duration::from_secs(10), driver)
        .await
        .expect("driver finishes")
        .expect("task joins");
    result.expect("server Ok");

    assert_addr_refused(addr_a);
    assert_addr_refused(addr_b);
    assert_addr_rebindable(addr_a);
    assert_addr_rebindable(addr_b);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_stop_commands_do_not_duplicate_teardown_and_all_complete() {
    let addr = unused_addr();

    let server = Server::build()
        .workers(1)
        .disable_signals()
        // Long enough that the active connection drains naturally on the second
        // shutdown poll interval instead of being deadline-forced.
        .shutdown_timeout(30)
        .bind("test", addr, || {
            fn_service(|_stream: TcpStream| async move {
                // Keep the single connection occupied while shutdown begins.
                actix_rt::time::sleep(Duration::from_millis(1_200)).await;
                Ok::<_, ()>(())
            })
        })
        .unwrap()
        .run();

    let handle = server.handle();
    let state = server.state_watch();
    let driver = tokio::spawn(server);

    wait_state(state.clone(), ServerState::Running, Duration::from_secs(10)).await;

    let client = TcpStream::connect(addr).await.expect("connect");

    // Issue the first stop: the command is submitted at call time and the
    // driver begins the one-time graceful transition.
    let first_stop = handle.stop(true);

    // Wait until the machine is draining (the first stop was accepted), then
    // flood it with duplicate stop commands while teardown is still awaiting
    // the occupied connection.
    wait_state(state, ServerState::Draining, Duration::from_secs(5)).await;

    let duplicate_1 = handle.clone().stop(true);
    let duplicate_2 = handle.clone().stop(false);
    let duplicate_3 = handle.clone().stop(true);

    // Every stop caller must receive completion; duplicates must not hang.
    tokio::time::timeout(Duration::from_secs(15), first_stop)
        .await
        .expect("first stop completes");
    tokio::time::timeout(Duration::from_secs(15), duplicate_1)
        .await
        .expect("duplicate graceful stop completes");
    tokio::time::timeout(Duration::from_secs(15), duplicate_2)
        .await
        .expect("duplicate forced stop completes");
    tokio::time::timeout(Duration::from_secs(15), duplicate_3)
        .await
        .expect("third duplicate stop completes");

    let result = tokio::time::timeout(Duration::from_secs(15), driver)
        .await
        .expect("driver finishes")
        .expect("task joins");
    result.expect("server Ok after exactly-once shutdown");

    drop(client);
    assert_addr_refused(addr);
    assert_addr_rebindable(addr);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graceful_shutdown_deadline_forces_stuck_connection_closed() {
    let addr = unused_addr();

    let server = Server::build()
        .workers(1)
        .disable_signals()
        // The drain deadline is short; the handler ignores shutdown and hangs.
        .shutdown_timeout(1)
        .bind("test", addr, || {
            fn_service(|_stream: TcpStream| async move {
                actix_rt::time::sleep(Duration::from_secs(30)).await;
                Ok::<_, ()>(())
            })
        })
        .unwrap()
        .run();

    let handle = server.handle();
    let state = server.state_watch();
    let driver = tokio::spawn(server);

    wait_state(state, ServerState::Running, Duration::from_secs(10)).await;

    let mut client = TcpStream::connect(addr).await.expect("connect");

    let stop = tokio::time::timeout(Duration::from_secs(10), handle.stop(true));

    // The server must finish around the deadline rather than waiting 30s.
    stop.await.expect("graceful stop with deadline completes");

    let result = tokio::time::timeout(Duration::from_secs(10), driver)
        .await
        .expect("driver finishes")
        .expect("task joins");
    result.expect("server Ok");

    // The stuck connection is force-closed by the deadline teardown.
    let mut buf = [0u8; 1];
    let read = tokio::time::timeout(Duration::from_secs(10), client.read(&mut buf))
        .await
        .expect("client read returns after force close");
    assert!(
        matches!(read, Ok(0) | Err(_)),
        "expected EOF/reset after forced deadline, got {read:?}"
    );

    assert_addr_refused(addr);
}

/// A worker whose service factory fails during parallel startup fails the whole
/// server, rolls back every listener (including the healthy one) and returns
/// the original error.
#[test]
fn startup_failure_with_multiple_listeners_releases_ports_and_preserves_error() {
    let (bad_listener, bad_addr) = TestServer::unused_listener();
    let (good_listener, good_addr) = TestServer::unused_listener();

    let server = Server::build()
        .workers(1)
        .disable_signals()
        .listen("bad", bad_listener, move || {
            // Every worker's service creation for this factory fails; the Ok
            // arm pins the concrete service type for the `Err` arm.
            fn_factory(|| async {
                match 0u8 {
                    0 => Err(()),
                    _ => Ok(fn_service(|_stream: TcpStream| async { Ok::<_, ()>(()) })),
                }
            })
        })
        .unwrap()
        .listen("good", good_listener, || {
            fn_service(|_stream: TcpStream| async { Ok::<_, ()>(()) })
        })
        .unwrap()
        .run();

    let (result_tx, result_rx) = mpsc::channel();

    let runner = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = rt.block_on(server);
        let _ = result_tx.send(result);
    });

    let err = result_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("server should return the startup error")
        .expect_err("startup must fail");

    // The original error category/message is preserved.
    assert!(
        err.to_string().contains("Can not start server service"),
        "unexpected startup error: {err}"
    );

    runner.join().unwrap();

    // Both listeners (the failing one and the healthy parallel listener) were
    // rolled back; no accept loop remains bound.
    assert_addr_refused(bad_addr);
    assert_addr_refused(good_addr);
    assert_addr_rebindable(bad_addr);
    assert_addr_rebindable(good_addr);
}

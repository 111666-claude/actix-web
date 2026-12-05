//! End-to-end lifecycle state-machine regressions through the public
//! `actix_web::HttpServer` API.
//!
//! These exercise the same scenarios described for the server lifecycle:
//! - a bind failure after earlier listeners succeeded rolls the whole server
//!   attempt back and preserves the `io::Error` category;
//! - several parallel listeners all serve and are all released on shutdown;
//! - a shutdown signal combined with repeated `ServerHandle::stop` calls is
//!   accepted once, every caller completes and no listener/accept loop remains.

use std::{
    io, net,
    time::{Duration, Instant},
};

use actix_web::{
    rt::{
        net::TcpStream,
        time::{sleep, timeout},
    },
    web, App, HttpResponse, HttpServer,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::sync::oneshot;

const READY_TIMEOUT: Duration = Duration::from_secs(10);
const STOP_TIMEOUT: Duration = Duration::from_secs(15);

/// Connect with retries until the server accepts (used as a readiness gate in
/// tests that do not observe the state watch).
async fn wait_for_listener(addr: net::SocketAddr) {
    let deadline = Instant::now() + READY_TIMEOUT;
    loop {
        if TcpStream::connect(addr).await.is_ok() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "server never became ready at {addr}"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

/// Assert that nothing is accepting on `addr` anymore.
async fn assert_listener_closed(addr: net::SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if net::TcpStream::connect(addr).is_err() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "listener {addr} still accepts after shutdown"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

/// Read an HTTP/1.x response head (up to the terminating blank line).
async fn read_response_head(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];

    loop {
        stream.read_exact(&mut byte).await?;
        head.push(byte[0]);

        if head.ends_with(b"\r\n\r\n") {
            return Ok(head);
        }
    }
}

#[tokio::test(flavor = "local")]
async fn bind_failure_after_successful_listener_rolls_back_previous_listener() {
    // Hold this address so the second bind deterministically fails with
    // AddrInUse (the holder uses plain std sockets without SO_REUSEADDR).
    let occupied = net::TcpListener::bind("127.0.0.1:0").unwrap();
    let occupied_addr = occupied.local_addr().unwrap();

    // A free address for the listener bound by the HttpServer first.
    let first_holder = net::TcpListener::bind("127.0.0.1:0").unwrap();
    let first_addr = first_holder.local_addr().unwrap();
    drop(first_holder);

    let server = HttpServer::new(|| {
        App::new().route(
            "/",
            web::get().to(|| async { HttpResponse::Ok().body("ok") }),
        )
    })
    .workers(1)
    .disable_signals();

    let server = server
        .bind(first_addr)
        .expect("the first bind should succeed");

    // The second bind hits the occupied address; the error category must be
    // preserved for callers that match on `ErrorKind`.
    let bind_error = match server.bind(occupied_addr) {
        Ok(_) => panic!("binding an occupied address must fail"),
        Err(err) => err,
    };
    assert_eq!(
        bind_error.kind(),
        io::ErrorKind::AddrInUse,
        "expected AddrInUse, got {bind_error:?}"
    );

    // The failed `bind` consumed the HttpServer, so the earlier listener must
    // have been closed by rollback and the address must be bindable again.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match net::TcpListener::bind(first_addr) {
            Ok(rebound) => {
                drop(rebound);
                break;
            }
            Err(e) if e.kind() == io::ErrorKind::AddrInUse && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => panic!("previously bound listener was not rolled back: {e}"),
        }
    }

    drop(occupied);
}

#[tokio::test(flavor = "local")]
async fn multiple_parallel_listeners_serve_and_all_release_on_graceful_stop() {
    let holder_a = net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr_a = holder_a.local_addr().unwrap();
    drop(holder_a);

    let holder_b = net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr_b = holder_b.local_addr().unwrap();
    drop(holder_b);

    let server = HttpServer::new(|| {
        App::new().route(
            "/",
            web::get().to(|| async { HttpResponse::Ok().body("ok") }),
        )
    })
    .workers(1)
    .disable_signals()
    .shutdown_timeout(5)
    .bind(addr_a)
    .unwrap()
    .bind(addr_b)
    .unwrap();

    assert_eq!(server.addrs().len(), 2, "both listeners are registered");

    let server = server.run();
    let handle = server.handle();
    let server_task = actix_web::rt::spawn(server);

    wait_for_listener(addr_a).await;
    wait_for_listener(addr_b).await;

    // Each parallel listener serves HTTP/1 traffic.
    for addr in [addr_a, addr_b] {
        let mut conn = TcpStream::connect(addr).await.expect("connect to listener");
        conn.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();

        let head = timeout(Duration::from_secs(5), read_response_head(&mut conn))
            .await
            .expect("response head")
            .unwrap();
        assert!(
            head.starts_with(b"HTTP/1.1 200 OK\r\n"),
            "unexpected response: {head:?}"
        );
    }

    // Graceful stop completes and the server future resolves Ok.
    timeout(STOP_TIMEOUT, handle.stop(true))
        .await
        .expect("graceful stop completed");

    timeout(STOP_TIMEOUT, server_task)
        .await
        .expect("server task joined")
        .unwrap()
        .unwrap();

    assert_listener_closed(addr_a).await;
    assert_listener_closed(addr_b).await;
}

#[tokio::test(flavor = "local")]
async fn shutdown_signal_and_repeated_stops_are_single_state_transition() {
    // The builder-configured signal resolves exactly once; duplicates come from
    // repeated handle stops racing the signal-driven shutdown.
    let (signal_tx, signal_rx) = oneshot::channel::<()>();

    let server = HttpServer::new(|| {
        App::new().route("/", web::get().to(|| async { HttpResponse::Ok().finish() }))
    })
    .workers(1)
    .keep_alive(Duration::from_secs(30))
    .shutdown_timeout(5)
    .disable_signals()
    .shutdown_signal(async move {
        let _ = signal_rx.await;
    })
    .bind(("127.0.0.1", 0))
    .unwrap();

    let addr = server.addrs()[0];
    let server = server.run();
    let handle = server.handle();
    let server_task = actix_web::rt::spawn(server);

    wait_for_listener(addr).await;

    // One completed request leaves an idle HTTP/1 keep-alive connection.
    let mut connection = TcpStream::connect(addr).await.unwrap();
    connection
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let head = read_response_head(&mut connection).await.unwrap();
    assert!(head.starts_with(b"HTTP/1.1 200 OK\r\n"));

    // Fire the configured signal and several duplicate stop operations. The
    // state machine must accept one transition and complete every caller.
    signal_tx.send(()).unwrap();

    let duplicate_handle = handle.clone();
    let duplicate_task =
        actix_web::rt::spawn(
            async move { timeout(STOP_TIMEOUT, duplicate_handle.stop(true)).await },
        );

    timeout(STOP_TIMEOUT, handle.stop(true))
        .await
        .expect("first handle stop completes");

    let duplicate_result = timeout(Duration::from_secs(5), duplicate_task)
        .await
        .expect("duplicate stop task joined")
        .unwrap();
    assert!(
        duplicate_result.is_ok(),
        "duplicate stop did not complete in time"
    );

    let server_result = timeout(STOP_TIMEOUT, server_task)
        .await
        .expect("server task finished");
    server_result
        .expect("server task did not panic")
        .expect("server future resolved Ok");

    // The idle keep-alive connection is drained/closed by the graceful shutdown.
    let mut buf = [0u8; 1];
    let closed = timeout(Duration::from_secs(3), connection.read(&mut buf)).await;
    assert!(
        matches!(closed, Ok(Ok(0)) | Ok(Err(_))),
        "keep-alive connection was not closed after shutdown: {closed:?}"
    );

    assert_listener_closed(addr).await;
}

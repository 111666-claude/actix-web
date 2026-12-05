//! End-to-end verification for the compress middleware encoding-decision fix (UID 1173).
//!
//! Covers the three observable terminal states (success / failure / cancellation), HEAD and
//! 204 body suppression, pre-encoded pass-through, and compatibility of small responses, cache
//! headers, and Accept-Encoding negotiation. Instrumented streams verify that repeated runs do
//! not accumulate live streams or background work.

mod utils;

use std::{
    future::Future,
    io::{Read, Write},
    net::TcpStream,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering::Relaxed},
        Arc,
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use actix_web::{
    body::MessageBody,
    http::header::{self, ContentEncoding},
    middleware::Compress,
    test::{call_service, init_service, TestRequest},
    web, App, HttpResponse,
};
use bytes::Bytes;
use futures_core::Stream;
use futures_util::future::poll_fn;

const REQ_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Counters {
    created: AtomicUsize,
    dropped: AtomicUsize,
    polls: AtomicUsize,
    errors: AtomicUsize,
}

impl Counters {
    fn snapshot(&self) -> (usize, usize, usize, usize) {
        (
            self.created.load(Relaxed),
            self.dropped.load(Relaxed),
            self.polls.load(Relaxed),
            self.errors.load(Relaxed),
        )
    }
}

#[derive(Clone)]
enum Terminal {
    Complete,
    FailAfter(Duration),
    Pending,
}

/// Instrumented response stream that counts polls and signals Drop.
struct CountingStream {
    c: Arc<Counters>,
    chunks: Vec<Bytes>,
    idx: usize,
    terminal: Terminal,
    step: u8,
    sleep: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl CountingStream {
    fn new(c: Arc<Counters>, chunks: Vec<Bytes>, terminal: Terminal) -> Self {
        c.created.fetch_add(1, Relaxed);
        Self {
            c,
            chunks,
            idx: 0,
            terminal,
            step: 0,
            sleep: None,
        }
    }

    fn text_chunks(n: usize, chunk_len: usize) -> Vec<Bytes> {
        let unit = b"the quick brown fox jumps over the lazy dog 0123456789 ";
        let mut chunk = Vec::with_capacity(chunk_len);
        while chunk.len() < chunk_len {
            chunk.extend_from_slice(unit);
        }
        chunk.truncate(chunk_len);
        (0..n).map(|_| Bytes::from(chunk.clone())).collect()
    }
}

impl Stream for CountingStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.c.polls.fetch_add(1, Relaxed);

        if self.idx < self.chunks.len() {
            let chunk = self.chunks[self.idx].clone();
            self.idx += 1;
            return Poll::Ready(Some(Ok(chunk)));
        }

        match &self.terminal {
            Terminal::Complete => Poll::Ready(None),

            Terminal::FailAfter(delay) => {
                if self.sleep.is_none() {
                    self.sleep = Some(Box::pin(tokio::time::sleep(*delay)));
                }
                let sleep = self.sleep.as_mut().unwrap();
                match Pin::new(sleep).poll(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(()) => {
                        if self.step == 0 {
                            self.step = 1;
                            self.c.errors.fetch_add(1, Relaxed);
                            Poll::Ready(Some(Err(std::io::Error::new(
                                std::io::ErrorKind::BrokenPipe,
                                "instrumented stream failure",
                            ))))
                        } else {
                            Poll::Ready(None)
                        }
                    }
                }
            }

            Terminal::Pending => {
                if self.sleep.is_none() {
                    self.sleep = Some(Box::pin(tokio::time::sleep(Duration::from_secs(3600))));
                }
                let sleep = self.sleep.as_mut().unwrap();
                let _ = Pin::new(sleep).poll(cx);
                Poll::Pending
            }
        }
    }
}

impl Drop for CountingStream {
    fn drop(&mut self) {
        self.c.dropped.fetch_add(1, Relaxed);
    }
}

async fn wait_dropped(c: &Counters, created: usize, timeout: Duration) -> bool {
    let start = Instant::now();
    while c.dropped.load(Relaxed) < created {
        if start.elapsed() > timeout {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    true
}

// ---- raw TCP helpers -------------------------------------------------------

#[derive(Debug, PartialEq, Eq)]
enum End {
    Eof,
    Reset,
    Timeout,
}

struct RawResponse {
    data: Vec<u8>,
    end: End,
    elapsed: Duration,
}

fn raw_request(addr: std::net::SocketAddr, request: &[u8], timeout: Duration) -> RawResponse {
    let start = Instant::now();
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("connect");
    stream
        .set_read_timeout(Some(timeout))
        .expect("read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .expect("write timeout");
    stream.write_all(request).expect("write request");

    let mut data = Vec::new();
    let mut buf = [0u8; 8192];
    let mut end = End::Eof;

    loop {
        match stream.read(&mut buf) {
            Ok(0) => {
                end = End::Eof;
                break;
            }
            Ok(n) => {
                data.extend_from_slice(&buf[..n]);
                if data.len() > 2_000_000 {
                    break;
                }
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                ) =>
            {
                end = End::Timeout;
                break;
            }
            Err(_) => {
                end = End::Reset;
                break;
            }
        }
    }

    RawResponse {
        data,
        end,
        elapsed: start.elapsed(),
    }
}

fn raw_get(path: &str, accept_encoding: &str, close: bool) -> Vec<u8> {
    let conn = if close { "close" } else { "keep-alive" };
    format!(
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: {accept_encoding}\r\nConnection: {conn}\r\n\r\n"
    )
    .into_bytes()
}

fn raw_head(path: &str, accept_encoding: &str, close: bool) -> Vec<u8> {
    let conn = if close { "close" } else { "keep-alive" };
    format!(
        "HEAD {path} HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: {accept_encoding}\r\nConnection: {conn}\r\n\r\n"
    )
    .into_bytes()
}

fn header_end(raw: &[u8]) -> Option<usize> {
    raw.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|pos| pos + 4)
}

fn header_value<'a>(raw: &'a [u8], name: &str) -> Option<&'a [u8]> {
    let end = header_end(raw)?;
    let head = &raw[..end];
    for line in head.split(|&b| b == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let Some(colon) = line.iter().position(|&b| b == b':') else {
            continue; // status line or empty line
        };
        let (key, value) = (&line[..colon], &line[colon + 1..]);
        if key.eq_ignore_ascii_case(name.as_bytes()) {
            return Some(value.trim_ascii());
        }
    }
    None
}

fn body_after_headers(raw: &[u8]) -> &[u8] {
    match header_end(raw) {
        Some(end) => &raw[end..],
        None => &[],
    }
}

async fn run_raw(addr: std::net::SocketAddr, req: Vec<u8>, timeout: Duration) -> RawResponse {
    tokio::task::spawn_blocking(move || raw_request(addr, &req, timeout))
        .await
        .expect("blocking raw request")
}

// ---- tests -----------------------------------------------------------------

#[tokio::test(flavor = "local")]
async fn success_terminal_state_repeats_without_accumulation() {
    let c = Arc::new(Counters::default());
    let c_factory = c.clone();

    let srv = actix_test::start(move || {
        let c = c_factory.clone();
        App::new().wrap(Compress::default()).route(
            "/ok",
            web::get().to(move || {
                let c = c.clone();
                async move {
                    let stream = CountingStream::new(
                        c,
                        CountingStream::text_chunks(4, 256),
                        Terminal::Complete,
                    );
                    HttpResponse::Ok()
                        .content_type("text/plain")
                        .streaming(stream)
                }
            }),
        )
    });

    let expected: Vec<u8> = CountingStream::text_chunks(4, 256).concat();

    for iteration in 0..8usize {
        let mut res = srv
            .get("/ok")
            .no_decompress()
            .insert_header((header::ACCEPT_ENCODING, "gzip"))
            .send()
            .await
            .expect("response");

        assert_eq!(res.status(), actix_web::http::StatusCode::OK);
        assert_eq!(
            res.headers().get(header::CONTENT_ENCODING).unwrap(),
            "gzip",
            "iteration {iteration}"
        );
        let vary: Vec<_> = res.headers().get_all(header::VARY).collect();
        assert!(
            vary.iter()
                .any(|v| v.as_bytes().eq_ignore_ascii_case(b"accept-encoding")),
            "Vary should include accept-encoding: {vary:?}"
        );

        let compressed = res.body().await.expect("body");
        let decoded = utils::gzip::decode(&compressed);
        assert_eq!(
            decoded, expected,
            "gzip round-trip failed on iteration {iteration}"
        );

        let created = c.created.load(Relaxed);
        assert!(
            wait_dropped(&c, created, Duration::from_secs(3)).await,
            "stream {iteration} was not released: counters={:?}",
            c.snapshot()
        );
    }

    assert_eq!(c.created.load(Relaxed), 8, "one stream per request");
    assert_eq!(c.dropped.load(Relaxed), 8, "all streams dropped");
    assert!(c.polls.load(Relaxed) >= 8);

    srv.stop().await;
}

#[tokio::test(flavor = "local")]
async fn failure_after_first_chunk_terminates_connection_and_releases_body() {
    let c = Arc::new(Counters::default());
    let c_factory = c.clone();

    let srv = actix_test::start(move || {
        let c = c_factory.clone();
        App::new().wrap(Compress::default()).route(
            "/fail",
            web::get().to(move || {
                let c = c.clone();
                async move {
                    let stream = CountingStream::new(
                        c,
                        CountingStream::text_chunks(1, 512),
                        Terminal::FailAfter(Duration::from_millis(250)),
                    );
                    HttpResponse::Ok()
                        .content_type("text/plain")
                        .streaming(stream)
                }
            }),
        )
    });

    let addr = srv.addr();

    for iteration in 0..5usize {
        let raw = run_raw(addr, raw_get("/fail", "gzip", true), Duration::from_secs(4)).await;

        // The client must observe a terminal connection state promptly rather than waiting for a
        // declared length that will never be fulfilled.
        assert!(
            raw.elapsed < Duration::from_secs(3),
            "iteration {iteration}: failure took too long: {:?}",
            raw.elapsed
        );
        assert_ne!(
            raw.end,
            End::Timeout,
            "iteration {iteration}: connection hung after stream failure\n{}",
            String::from_utf8_lossy(&raw.data)
        );
        assert!(
            raw.data.starts_with(b"HTTP/1.1 200"),
            "iteration {iteration}: expected committed 200 head, got:\n{}",
            String::from_utf8_lossy(&raw.data[..raw.data.len().min(300)])
        );
        let head = String::from_utf8_lossy(&raw.data);
        assert!(head.contains("content-encoding: gzip"), "head: {head}");
        assert!(head.contains("transfer-encoding: chunked"), "head: {head}");
        assert!(
            !body_after_headers(&raw.data).is_empty(),
            "first compressed chunk should have been sent before failure"
        );

        let created = c.created.load(Relaxed);
        assert!(
            wait_dropped(&c, created, Duration::from_secs(3)).await,
            "failed stream {iteration} not released: {:?}",
            c.snapshot()
        );
    }

    assert_eq!(c.created.load(Relaxed), 5);
    assert_eq!(c.dropped.load(Relaxed), 5, "failed bodies must be released");
    assert_eq!(c.errors.load(Relaxed), 5);

    srv.stop().await;
}

#[tokio::test(flavor = "local")]
async fn cancelling_response_body_drops_upstream_stream() {
    let c = Arc::new(Counters::default());

    let app = init_service({
        let c = c.clone();
        App::new().wrap(Compress::default()).route(
            "/cancel",
            web::get().to(move || {
                let c = c.clone();
                async move {
                    // A >=1 KiB chunk exercises the blocking encode offload path too.
                    let stream = CountingStream::new(
                        c,
                        vec![Bytes::from(vec![b'z'; 4096])],
                        Terminal::Pending,
                    );
                    HttpResponse::Ok()
                        .content_type("text/plain")
                        .streaming(stream)
                }
            }),
        )
    })
    .await;

    for iteration in 0..3usize {
        let req = TestRequest::default()
            .uri("/cancel")
            .insert_header((header::ACCEPT_ENCODING, "gzip"))
            .to_request();

        let res = call_service(&app, req).await;
        assert_eq!(res.status(), actix_web::http::StatusCode::OK);
        assert_eq!(
            res.headers().get(header::CONTENT_ENCODING).unwrap(),
            "gzip",
            "iteration {iteration}"
        );

        // Pull exactly one chunk (committing the response), then cancel by dropping the body.
        let mut body = res.map_into_boxed_body().into_body();
        let first = poll_fn(|cx| Pin::new(&mut body).poll_next(cx)).await;
        assert!(
            matches!(first, Some(Ok(_))),
            "iteration {iteration}: expected first compressed chunk"
        );

        drop(body);

        let created = c.created.load(Relaxed);
        assert!(
            wait_dropped(&c, created, Duration::from_secs(3)).await,
            "cancelled stream {iteration} not dropped: {:?}",
            c.snapshot()
        );
    }

    assert_eq!(c.created.load(Relaxed), 3);
    assert_eq!(c.dropped.load(Relaxed), 3);
    assert_eq!(
        c.polls.load(Relaxed),
        3,
        "one upstream chunk poll per cancelled request"
    );
}

#[tokio::test(flavor = "local")]
async fn head_and_204_do_not_generate_body() {
    let head_c = Arc::new(Counters::default());
    let no_content_c = Arc::new(Counters::default());
    let head_factory = head_c.clone();
    let nc_factory = no_content_c.clone();

    let lorem_gz = include_bytes!("fixtures/lorem.txt.gz");

    let srv = actix_test::start(move || {
        let hc = head_factory.clone();
        let nc = nc_factory.clone();
        App::new()
            .wrap(Compress::default())
            .service(web::resource("/head-stream").route(web::head().to(move || {
                let c = hc.clone();
                async move {
                    let stream = CountingStream::new(
                        c,
                        CountingStream::text_chunks(2, 200),
                        Terminal::Complete,
                    );
                    HttpResponse::Ok()
                        .content_type("text/plain")
                        .streaming(stream)
                }
            })))
            .service(
                web::resource("/head-preencoded").route(web::head().to(|| async {
                    HttpResponse::Ok()
                        .insert_header(ContentEncoding::Gzip)
                        .body(Bytes::from_static(include_bytes!("fixtures/lorem.txt.gz")))
                })),
            )
            .route(
                "/no-content-stream",
                web::get().to(move || {
                    let c = nc.clone();
                    async move {
                        let stream = CountingStream::new(
                            c,
                            CountingStream::text_chunks(2, 200),
                            Terminal::Complete,
                        );
                        HttpResponse::NoContent().streaming(stream)
                    }
                }),
            )
            .route(
                "/no-content-plain",
                web::get().to(|| async { HttpResponse::NoContent().finish() }),
            )
    });

    let addr = srv.addr();

    // HEAD of a compressible streamed representation: correct negotiation headers, no body,
    // and the upstream stream is never polled.
    let raw = run_raw(addr, raw_head("/head-stream", "gzip", true), REQ_TIMEOUT).await;
    assert_eq!(raw.end, End::Eof, "{}", String::from_utf8_lossy(&raw.data));
    assert!(raw.data.starts_with(b"HTTP/1.1 200"));
    assert_eq!(
        header_value(&raw.data, "content-encoding"),
        Some(b"gzip".as_slice())
    );
    assert_eq!(
        header_value(&raw.data, "vary"),
        Some(b"accept-encoding".as_slice())
    );
    assert_eq!(
        header_value(&raw.data, "transfer-encoding"),
        Some(b"chunked".as_slice())
    );
    assert!(
        body_after_headers(&raw.data).is_empty(),
        "HEAD must have no body"
    );
    assert!(wait_dropped(&head_c, 1, Duration::from_secs(3)).await);
    assert_eq!(
        head_c.polls.load(Relaxed),
        0,
        "HEAD must not poll the source body"
    );
    assert_eq!(head_c.dropped.load(Relaxed), 1);

    // HEAD of a pre-encoded asset keeps its Content-Encoding and encoded length, no body.
    let raw = run_raw(
        addr,
        raw_head("/head-preencoded", "gzip", true),
        REQ_TIMEOUT,
    )
    .await;
    assert_eq!(raw.end, End::Eof);
    assert!(raw.data.starts_with(b"HTTP/1.1 200"));
    assert_eq!(
        header_value(&raw.data, "content-encoding"),
        Some(b"gzip".as_slice())
    );
    assert_eq!(
        header_value(&raw.data, "content-length"),
        Some(lorem_gz.len().to_string().as_bytes())
    );
    assert!(body_after_headers(&raw.data).is_empty());

    // awc client sees an empty HEAD body and the same headers. Disable auto-decompression: a
    // HEAD response carries the encoding headers but no body by specification.
    let mut res = srv
        .head("/head-stream")
        .no_decompress()
        .insert_header((header::ACCEPT_ENCODING, "gzip"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), actix_web::http::StatusCode::OK);
    assert_eq!(res.headers().get(header::CONTENT_ENCODING).unwrap(), "gzip");
    let body = res.body().await.unwrap();
    assert!(body.is_empty(), "awc HEAD body should be empty");

    // 204 with a (mis)attached stream: no encoding header, no body, source untouched.
    let raw = run_raw(
        addr,
        raw_get("/no-content-stream", "gzip", true),
        REQ_TIMEOUT,
    )
    .await;
    assert_eq!(raw.end, End::Eof);
    assert!(raw.data.starts_with(b"HTTP/1.1 204"));
    assert!(header_value(&raw.data, "content-encoding").is_none());
    assert!(body_after_headers(&raw.data).is_empty());
    assert!(wait_dropped(&no_content_c, 1, Duration::from_secs(3)).await);
    assert_eq!(no_content_c.polls.load(Relaxed), 0);
    assert_eq!(no_content_c.dropped.load(Relaxed), 1);

    // Plain 204 remains header-only.
    let raw = run_raw(
        addr,
        raw_get("/no-content-plain", "gzip", true),
        REQ_TIMEOUT,
    )
    .await;
    assert_eq!(raw.end, End::Eof);
    assert!(raw.data.starts_with(b"HTTP/1.1 204"));
    assert!(body_after_headers(&raw.data).is_empty());

    srv.stop().await;
}

#[tokio::test(flavor = "local")]
async fn small_responses_cache_headers_and_negotiation_stay_compatible() {
    let srv = actix_test::start(|| {
        App::new().wrap(Compress::default()).route(
            "/cache",
            web::get().to(|| async {
                HttpResponse::Ok()
                    .content_type("text/plain")
                    .insert_header((header::CACHE_CONTROL, "max-age=60"))
                    .insert_header((header::ETAG, "\"v1\""))
                    .insert_header((header::VARY, "x-custom"))
                    .body(b"small ordinary response body".repeat(4))
            }),
        )
    });

    // gzip path preserves cache/validator headers and extends Vary.
    let mut res = srv
        .get("/cache")
        .no_decompress()
        .insert_header((header::ACCEPT_ENCODING, "gzip"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), actix_web::http::StatusCode::OK);
    assert_eq!(res.headers().get(header::CONTENT_ENCODING).unwrap(), "gzip");
    assert_eq!(
        res.headers().get(header::CACHE_CONTROL).unwrap(),
        "max-age=60"
    );
    assert_eq!(res.headers().get(header::ETAG).unwrap(), "\"v1\"");
    let vary: Vec<Vec<u8>> = res
        .headers()
        .get_all(header::VARY)
        .map(|v| v.as_bytes().to_vec())
        .collect();
    assert!(
        vary.iter().any(|v| v.eq_ignore_ascii_case(b"x-custom")),
        "{vary:?}"
    );
    assert!(
        vary.iter()
            .any(|v| v.eq_ignore_ascii_case(b"accept-encoding")),
        "{vary:?}"
    );
    let decoded = utils::gzip::decode(res.body().await.unwrap());
    assert_eq!(decoded, b"small ordinary response body".repeat(4));

    // Explicit identity negotiation bypasses compression and returns the raw bytes.
    let mut res = srv
        .get("/cache")
        .insert_header((header::ACCEPT_ENCODING, "identity"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), actix_web::http::StatusCode::OK);
    assert!(res.headers().get(header::CONTENT_ENCODING).is_none());
    assert_eq!(
        res.body().await.unwrap().as_ref(),
        b"small ordinary response body".repeat(4).as_slice()
    );

    // Unacceptable encodings still produce the stable 406 negotiation response.
    let res = srv
        .get("/cache")
        .insert_header((header::ACCEPT_ENCODING, "identity;q=0"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), actix_web::http::StatusCode::NOT_ACCEPTABLE);
    assert_eq!(res.headers().get(header::VARY).unwrap(), "Accept-Encoding");

    srv.stop().await;
}

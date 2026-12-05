//! End-to-end tests for the upgraded stateful WebSocket bridge.
//!
//! These drive real TCP WebSocket connections through `actix-test` and the `awc`
//! client codec, sending raw continuation frames via the client `Codec` encoder.
//! They pin the requirements from the upgrade:
//! * a fragmented message is delivered to the actor as one complete message, once;
//! * control frames interleaved between fragments are delivered separately and never
//!   contaminate the text/binary content;
//! * a close frame overtaking the final fragment discards the partial message and the
//!   session sends exactly one close code;
//! * repeated actor close requests still produce a single close frame;
//! * actor/application close errors keep their own 1011 code, distinct from the
//!   protocol layer's 1009 mapping;
//! * the explicit legacy pipeline preserves the old continuation passthrough/mapping.

use actix::prelude::*;
use actix_http::ws::Item;
use actix_web::{web, App, HttpRequest};
use actix_web_actors::ws;
use bytes::Bytes;
use futures_util::{SinkExt as _, StreamExt as _};

/// Read the next decoded frame, failing the test if the stream ends or errors.
macro_rules! next_frame {
    ($framed:expr) => {
        $framed
            .next()
            .await
            .expect("connection ended before a frame")
            .expect("ws frame error")
    };
}

/// Echoes complete text/binary, answers ping with pong and echoes close.
struct EchoWs;

impl Actor for EchoWs {
    type Context = ws::WebsocketContext<Self>;
}

impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for EchoWs {
    fn handle(&mut self, msg: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
        match msg {
            Ok(ws::Message::Text(text)) => ctx.text(text),
            Ok(ws::Message::Binary(bin)) => ctx.binary(bin),
            Ok(ws::Message::Ping(ping)) => ctx.pong(&ping),
            Ok(ws::Message::Close(reason)) => ctx.close(reason),
            // The stateful default must never expose raw continuation items.
            Ok(ws::Message::Continuation(_)) => {
                ctx.close(Some(ws::CloseCode::Protocol.into()));
            }
            Ok(ws::Message::Pong(_)) => {}
            Ok(ws::Message::Nop) => {}
            Err(_) => ctx.close(Some(ws::CloseCode::Error.into())),
        }
    }
}

/// On close, requests the close twice (simulating defensive/redundant handler calls).
struct DoubleCloseWs;

impl Actor for DoubleCloseWs {
    type Context = ws::WebsocketContext<Self>;
}

impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for DoubleCloseWs {
    fn handle(&mut self, msg: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
        if let Ok(ws::Message::Close(reason)) = msg {
            ctx.close(reason.clone());
            ctx.close(reason);
        }
    }
}

/// Closes with the actor-error code 1011 on a specific application message.
struct ActorErrorWs;

impl Actor for ActorErrorWs {
    type Context = ws::WebsocketContext<Self>;
}

impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for ActorErrorWs {
    fn handle(&mut self, msg: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
        match msg {
            Ok(ws::Message::Text(text)) if text.as_str() == "boom" => {
                ctx.close(Some(ws::CloseCode::Error.into()))
            }
            Ok(ws::Message::Text(text)) => ctx.text(text),
            _ => {}
        }
    }
}

/// Mirrors the historical test actor: continuation items hit the catch-all and are
/// mapped to the generic actor error close (1011). Used to pin legacy behavior.
struct LegacyContinuationWs;

impl Actor for LegacyContinuationWs {
    type Context = ws::WebsocketContext<Self>;
}

impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for LegacyContinuationWs {
    fn handle(&mut self, msg: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
        match msg {
            Ok(ws::Message::Text(text)) => ctx.text(text),
            Ok(ws::Message::Binary(bin)) => ctx.binary(bin),
            Ok(ws::Message::Ping(ping)) => ctx.pong(&ping),
            Ok(ws::Message::Close(reason)) => ctx.close(reason),
            _ => ctx.close(Some(ws::CloseCode::Error.into())),
        }
    }
}

macro_rules! echo_server {
    () => {
        actix_test::start(|| {
            App::new().service(web::resource("/").to(
                |req: HttpRequest, stream: web::Payload| async move {
                    ws::WsResponseBuilder::new(EchoWs, &req, stream).start()
                },
            ))
        })
    };
}

#[tokio::test(flavor = "local")]
async fn default_pipeline_reassembles_fragmented_text_once() {
    let mut srv = echo_server!();
    let mut framed = srv.ws().await.unwrap();

    // "Hello" + " " + "World" as three fragments.
    framed
        .send(ws::Message::Continuation(Item::FirstText(Bytes::from(
            "Hello",
        ))))
        .await
        .unwrap();
    framed
        .send(ws::Message::Continuation(Item::Continue(Bytes::from(" "))))
        .await
        .unwrap();
    framed
        .send(ws::Message::Continuation(Item::Last(Bytes::from("World"))))
        .await
        .unwrap();

    // Exactly one complete text message is delivered to the actor and echoed.
    assert_eq!(
        next_frame!(framed),
        ws::Frame::Text(Bytes::from_static(b"Hello World"))
    );

    // Fragmented binary chain is reassembled the same way.
    framed
        .send(ws::Message::Continuation(Item::FirstBinary(Bytes::from(
            vec![0, 1, 2],
        ))))
        .await
        .unwrap();
    framed
        .send(ws::Message::Continuation(Item::Last(Bytes::from(vec![
            3, 4,
        ]))))
        .await
        .unwrap();

    assert_eq!(
        next_frame!(framed),
        ws::Frame::Binary(Bytes::from(vec![0, 1, 2, 3, 4]))
    );
}

#[tokio::test(flavor = "local")]
async fn interleaved_control_frames_do_not_pollute_content() {
    let mut srv = echo_server!();
    let mut framed = srv.ws().await.unwrap();

    // Fragmented text with a ping inserted between the first and middle fragment.
    framed
        .send(ws::Message::Continuation(Item::FirstText(Bytes::from(
            "Hel",
        ))))
        .await
        .unwrap();
    framed
        .send(ws::Message::Ping(Bytes::from_static(b"ping")))
        .await
        .unwrap();
    framed
        .send(ws::Message::Continuation(Item::Continue(Bytes::from("lo"))))
        .await
        .unwrap();
    framed
        .send(ws::Message::Continuation(Item::Last(Bytes::from("!"))))
        .await
        .unwrap();

    // The control frame is answered independently and in order, and the reassembled
    // text contains only the data fragments.
    assert_eq!(
        next_frame!(framed),
        ws::Frame::Pong(Bytes::from_static(b"ping"))
    );
    assert_eq!(
        next_frame!(framed),
        ws::Frame::Text(Bytes::from_static(b"Hello!"))
    );
}

#[tokio::test(flavor = "local")]
async fn close_before_final_fragment_discards_partial_and_sends_one_close() {
    let mut srv = echo_server!();
    let mut framed = srv.ws().await.unwrap();

    // Start a fragmented message, send one continuation, then a close before the Last.
    framed
        .send(ws::Message::Continuation(Item::FirstText(Bytes::from(
            "abc",
        ))))
        .await
        .unwrap();
    framed
        .send(ws::Message::Continuation(Item::Continue(Bytes::from(
            "def",
        ))))
        .await
        .unwrap();
    framed
        .send(ws::Message::Close(Some(ws::CloseCode::Normal.into())))
        .await
        .unwrap();

    // The only response is the echoed close with the peer code; the partial message is
    // never delivered (the EchoWs would have echoed a completed text otherwise).
    match next_frame!(framed) {
        ws::Frame::Close(Some(reason)) => assert_eq!(reason.code, ws::CloseCode::Normal),
        other => panic!("expected a single close frame, got {other:?}"),
    }

    // The close state machine is terminal: the server ends the body/connection after the
    // one close frame, so the client observes EOF or an error, never another frame.
    match framed.next().await {
        None => {}
        Some(Ok(other)) => panic!("expected connection end after close, got {other:?}"),
        Some(Err(_)) => {}
    }
}

#[tokio::test(flavor = "local")]
async fn repeated_actor_close_requests_produce_single_close_frame() {
    let mut srv = actix_test::start(|| {
        App::new().service(web::resource("/").to(
            |req: HttpRequest, stream: web::Payload| async move {
                ws::WsResponseBuilder::new(DoubleCloseWs, &req, stream).start()
            },
        ))
    });
    let mut framed = srv.ws().await.unwrap();

    framed
        .send(ws::Message::Close(Some(ws::CloseCode::Normal.into())))
        .await
        .unwrap();

    let frame = next_frame!(framed);
    assert!(
        matches!(frame, ws::Frame::Close(Some(ref reason)) if reason.code == ws::CloseCode::Normal),
        "expected one normal close echo, got {frame:?}"
    );

    // No second close frame may follow the deduped close.
    match framed.next().await {
        None => {}
        Some(Ok(other)) => panic!("expected no second close frame, got {other:?}"),
        Some(Err(_)) => {}
    }
}

#[tokio::test(flavor = "local")]
async fn actor_error_close_keeps_1011_distinct_from_protocol_mapping() {
    let mut srv = actix_test::start(|| {
        App::new().service(web::resource("/").to(
            |req: HttpRequest, stream: web::Payload| async move {
                ws::WsResponseBuilder::new(ActorErrorWs, &req, stream).start()
            },
        ))
    });
    let mut framed = srv.ws().await.unwrap();

    // Ordinary message is echoed.
    framed.send(ws::Message::Text("hi".into())).await.unwrap();
    assert_eq!(
        next_frame!(framed),
        ws::Frame::Text(Bytes::from_static(b"hi"))
    );

    // An actor-level failure requests the generic internal-error close (1011).
    framed.send(ws::Message::Text("boom".into())).await.unwrap();
    match next_frame!(framed) {
        ws::Frame::Close(Some(reason)) => assert_eq!(reason.code, ws::CloseCode::Error),
        other => panic!("expected actor error close (1011), got {other:?}"),
    }
}

#[tokio::test(flavor = "local")]
async fn explicit_legacy_pipeline_preserves_continuation_mapping() {
    let mut srv = actix_test::start(|| {
        App::new().service(web::resource("/").to(
            |req: HttpRequest, stream: web::Payload| async move {
                ws::WsResponseBuilder::new(LegacyContinuationWs, &req, stream)
                    .legacy()
                    .start()
            },
        ))
    });
    let mut framed = srv.ws().await.unwrap();

    // In the legacy pipeline the first fragment is delivered as a raw continuation item
    // to the actor, whose catch-all maps it to the historical 1011 close.
    framed
        .send(ws::Message::Continuation(Item::FirstText(Bytes::from(
            "frag",
        ))))
        .await
        .unwrap();

    match next_frame!(framed) {
        ws::Frame::Close(Some(reason)) => assert_eq!(reason.code, ws::CloseCode::Error),
        other => panic!("legacy pipeline expected the old 1011 mapping, got {other:?}"),
    }
}

//! Migration-window tests for the actor WebSocket bridge.
//!
//! The pipeline default is a process-wide atomic switch so the new stateful path can be
//! rolled back at runtime without restarting. These tests run in their own test binary
//! and serialize access to that global switch with a mutex.

use actix::prelude::*;
use actix_http::ws::Item;
use actix_web::{web, App, HttpRequest};
use actix_web_actors::ws;
use bytes::Bytes;
use futures_util::{SinkExt as _, StreamExt as _};

/// Serializes tests that mutate the process-wide pipeline default.
///
/// A Tokio mutex is used (rather than `std::sync::Mutex`) so the guard can be held across
/// the awaits that drive the real test servers without triggering the
/// `await_holding_lock` lint; contention is trivial because only this file's tests touch
/// the global switch.
static GLOBAL_SWITCH_LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();

fn global_lock() -> &'static tokio::sync::Mutex<()> {
    GLOBAL_SWITCH_LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// Legacy-style actor: any continuation/error hits the catch-all and closes with 1011,
/// exactly like the historical `tests/test_ws.rs` actor.
struct LegacyActor;

impl Actor for LegacyActor {
    type Context = ws::WebsocketContext<Self>;
}

impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for LegacyActor {
    fn handle(&mut self, msg: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
        match msg {
            Ok(ws::Message::Text(text)) => ctx.text(text),
            Ok(ws::Message::Ping(ping)) => ctx.pong(&ping),
            Ok(ws::Message::Close(reason)) => ctx.close(reason),
            _ => ctx.close(Some(ws::CloseCode::Error.into())),
        }
    }
}

/// Stateful echo actor used to prove the switched-back default reassembles fragments.
struct StatefulEchoActor;

impl Actor for StatefulEchoActor {
    type Context = ws::WebsocketContext<Self>;
}

impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for StatefulEchoActor {
    fn handle(&mut self, msg: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
        match msg {
            Ok(ws::Message::Text(text)) => ctx.text(text),
            Ok(ws::Message::Binary(bin)) => ctx.binary(bin),
            Ok(ws::Message::Ping(ping)) => ctx.pong(&ping),
            Ok(ws::Message::Close(reason)) => ctx.close(reason),
            _ => {}
        }
    }
}

macro_rules! next_frame {
    ($framed:expr) => {
        $framed
            .next()
            .await
            .expect("connection ended before a frame")
            .expect("ws frame error")
    };
}

#[tokio::test(flavor = "local")]
async fn runtime_default_switch_rolls_back_and_forward_without_restart() {
    let _guard = global_lock().lock().await;

    // Sanity: the public switch API is usable and reports the previous value.
    let original = ws::default_pipeline();
    let previous = ws::set_default_pipeline(ws::Pipeline::Legacy);
    assert_eq!(ws::default_pipeline(), ws::Pipeline::Legacy);
    assert_eq!(previous, original);

    // Phase 1: global rollback to Legacy. A server using the DEFAULT builder (no explicit
    // pipeline) must behave like the old bridge: a raw first fragment reaches the actor as
    // `Message::Continuation` and the catch-all maps it to the 1011 close.
    {
        let mut srv = actix_test::start(|| {
            App::new().service(web::resource("/").to(
                |req: HttpRequest, stream: web::Payload| async move {
                    ws::WsResponseBuilder::new(LegacyActor, &req, stream).start()
                },
            ))
        });

        let mut framed = srv.ws().await.unwrap();
        framed
            .send(ws::Message::Continuation(Item::FirstText(Bytes::from(
                "old-client",
            ))))
            .await
            .unwrap();

        match next_frame!(framed) {
            ws::Frame::Close(Some(reason)) => {
                assert_eq!(
                    reason.code,
                    ws::CloseCode::Error,
                    "legacy default must keep the historical 1011 mapping after rollback"
                );
            }
            other => panic!("expected legacy 1011 close after rollback, got {other:?}"),
        }
        drop(srv);
    }

    // Phase 2: switch the default forward to Stateful at runtime (no restart). New
    // connections on the default builder now get reassembly and one complete delivery.
    ws::set_default_pipeline(ws::Pipeline::Stateful);
    assert_eq!(ws::default_pipeline(), ws::Pipeline::Stateful);

    {
        let mut srv = actix_test::start(|| {
            App::new().service(web::resource("/").to(
                |req: HttpRequest, stream: web::Payload| async move {
                    ws::WsResponseBuilder::new(StatefulEchoActor, &req, stream).start()
                },
            ))
        });

        let mut framed = srv.ws().await.unwrap();
        framed
            .send(ws::Message::Continuation(Item::FirstText(Bytes::from(
                "new ",
            ))))
            .await
            .unwrap();
        framed
            .send(ws::Message::Continuation(Item::Continue(Bytes::from(
                "client ",
            ))))
            .await
            .unwrap();
        framed
            .send(ws::Message::Continuation(Item::Last(Bytes::from("path"))))
            .await
            .unwrap();

        assert_eq!(
            next_frame!(framed),
            ws::Frame::Text(Bytes::from_static(b"new client path"))
        );
        drop(srv);
    }

    // Restore the process default for any other test in this binary.
    ws::set_default_pipeline(original);
}

#[tokio::test(flavor = "local")]
async fn explicit_builder_pipeline_overrides_runtime_legacy_default() {
    let _guard = global_lock().lock().await;
    let original = ws::default_pipeline();
    ws::set_default_pipeline(ws::Pipeline::Legacy);

    // Even with the global rollback switch on, an explicit `.stateful()` endpoint keeps
    // the new behavior for migration-controlled routes.
    let mut srv = actix_test::start(|| {
        App::new().service(web::resource("/").to(
            |req: HttpRequest, stream: web::Payload| async move {
                ws::WsResponseBuilder::new(StatefulEchoActor, &req, stream)
                    .stateful()
                    .start()
            },
        ))
    });

    let mut framed = srv.ws().await.unwrap();
    framed
        .send(ws::Message::Continuation(Item::FirstText(Bytes::from("a"))))
        .await
        .unwrap();
    framed
        .send(ws::Message::Continuation(Item::Last(Bytes::from("b"))))
        .await
        .unwrap();

    assert_eq!(
        next_frame!(framed),
        ws::Frame::Text(Bytes::from_static(b"ab"))
    );

    drop(srv);
    ws::set_default_pipeline(original);
}

//! End-to-end reproduction for the atomic mixed form/JSON extraction fix.
//!
//! These tests drive the public `actix-web` service stack in-process and pin
//! the guarantees from the task:
//!
//! * a truncated body or a later-field parse/validation failure produces a
//!   stable field path and a 4xx response;
//! * the shared target object keeps its previous value after every failure,
//!   so a later request never observes an intermediate half-updated state;
//! * overflow and unsupported media types keep their established status
//!   categories (413 / 415) and do not poison subsequent requests;
//! * both `application/x-www-form-urlencoded` and `application/json` succeed
//!   through the same atomic extractor;
//! * the `ValidatedFormJson` extractor folds validation into the extraction
//!   and reports every offending field path.

use std::sync::Mutex;

use actix_web::{
    http::{header, StatusCode},
    test::{call_service, init_service, read_body, TestRequest},
    web::{self, AtomicValidate, FieldPath, FieldViolation, FormJsonConfig},
    App, HttpRequest, HttpResponse, Responder,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// Shared target that stands in for application state updated by handlers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Profile {
    name: String,
    age: u8,
    email: String,
}

impl Profile {
    fn seed() -> Self {
        Self {
            name: "seed".to_owned(),
            age: 30,
            email: "seed@example.com".to_owned(),
        }
    }
}

impl AtomicValidate for Profile {
    fn validate_atomic(&self) -> Result<(), Vec<FieldViolation>> {
        let mut violations = Vec::new();

        if self.name.trim().is_empty() {
            violations.push(FieldViolation::new(
                FieldPath::root().field("name"),
                "name must not be empty",
            ));
        }
        if self.age < 18 {
            violations.push(FieldViolation::new(
                FieldPath::root().field("age"),
                "age must be at least 18",
            ));
        }
        if !self.email.contains('@') {
            violations.push(FieldViolation::new(
                FieldPath::root().field("email"),
                "email must contain '@'",
            ));
        }

        if violations.is_empty() {
            Ok(())
        } else {
            Err(violations)
        }
    }
}

/// Handler that updates the shared target through the atomic extraction
/// pipeline.
///
/// Read + decode + validation produce a fresh value first; the shared
/// `Profile` behind the `Mutex` is assigned only after every stage succeeds,
/// and the lock is held for that assignment alone.
async fn update_profile(
    req: HttpRequest,
    payload: web::Payload,
    state: web::Data<Mutex<Profile>>,
) -> Result<HttpResponse, actix_web::Error> {
    let mut payload = payload.into_inner();
    let config = FormJsonConfig::default().limit(1024);

    // One atomic extraction: bounded read followed by path-tracked decode.
    let value = web::FormJsonBody::<Profile>::new(&req, &mut payload, &config).await?;

    // Validation is part of the same atomic step; a failure returns before any
    // shared-state commit.
    value
        .validate_atomic()
        .map_err(web::FormJsonError::validation)?;

    let mut profile = state.lock().unwrap();
    *profile = value;

    Ok(HttpResponse::Ok().json(&*profile))
}

async fn get_profile(state: web::Data<Mutex<Profile>>) -> impl Responder {
    web::Json(state.lock().unwrap().clone())
}

async fn post_json(
    srv: &impl actix_web::dev::Service<
        actix_http::Request,
        Response = actix_web::dev::ServiceResponse,
        Error = actix_web::Error,
    >,
    uri: &str,
    content_type: &str,
    body: &[u8],
) -> (StatusCode, serde_json::Value) {
    let req = TestRequest::post()
        .uri(uri)
        .insert_header((header::CONTENT_TYPE, content_type))
        .set_payload(Bytes::copy_from_slice(body))
        .to_request();

    let res = call_service(srv, req).await;
    let status = res.status();
    let body = read_body(res).await;
    let value = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
    (status, value)
}

async fn get_json(
    srv: &impl actix_web::dev::Service<
        actix_http::Request,
        Response = actix_web::dev::ServiceResponse,
        Error = actix_web::Error,
    >,
    uri: &str,
) -> Profile {
    let req = TestRequest::get().uri(uri).to_request();
    let res = call_service(srv, req).await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = read_body(res).await;
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test(flavor = "local")]
async fn failed_extractions_never_poison_shared_target_across_requests() {
    let state = web::Data::new(Mutex::new(Profile::seed()));

    let app = App::new().app_data(state.clone()).service(
        web::resource("/profile")
            .route(web::post().to(update_profile))
            .route(web::get().to(get_profile)),
    );
    let srv = init_service(app).await;

    // 1. A valid URL-encoded form updates the target.
    let (status, body) = post_json(
        &srv,
        "/profile",
        "application/x-www-form-urlencoded",
        b"name=Alice&age=22&email=alice%40example.com",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "Alice");
    assert_eq!(body["age"], 22);

    // 2. A later-field type failure in JSON reports the stable path `age`
    //    and must not partially write the shared target.
    let (status, body) = post_json(
        &srv,
        "/profile",
        "application/json",
        br#"{"name":"Bob","age":"not-a-number","email":"bob@example.com"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "decode");
    assert_eq!(body["path"], "age");

    let current = get_json(&srv, "/profile").await;
    assert_eq!(
        current,
        Profile {
            name: "Alice".into(),
            age: 22,
            email: "alice@example.com".into(),
        },
        "failed JSON decode must leave the previous value intact"
    );

    // 3. A validation failure (under-age) in form encoding reports the field
    //    path and again leaves the target untouched.
    let (status, body) = post_json(
        &srv,
        "/profile",
        "application/x-www-form-urlencoded",
        b"name=Young&age=10&email=young%40example.com",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "validation");
    assert_eq!(body["path"], "age");
    let fields = body["fields"].as_array().expect("fields array");
    assert!(fields
        .iter()
        .any(|f| f["path"] == "age" && f["message"].as_str().unwrap().contains("18")));

    let current = get_json(&srv, "/profile").await;
    assert_eq!(current.name, "Alice");
    assert_eq!(current.age, 22);

    // 4. A wrong media type is a 415 category error and changes nothing.
    let (status, body) = post_json(&srv, "/profile", "text/plain", b"name=Intruder&age=99").await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(body["error"], "unsupported_media_type");

    let current = get_json(&srv, "/profile").await;
    assert_eq!(current.name, "Alice");

    // 5. An oversized body is a 413 and releases the stream; the target is
    //    unchanged.
    let long_name = "x".repeat(2048);
    let oversized = format!(r#"{{"name":"{long_name}","age":25,"email":"big@example.com"}}"#);
    let (status, body) =
        post_json(&srv, "/profile", "application/json", oversized.as_bytes()).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(body["error"], "overflow");

    let current = get_json(&srv, "/profile").await;
    assert_eq!(current.name, "Alice", "overflow must not commit anything");

    // 6. A truncated body fails with a structured decode error and no update.
    let (status, body) = post_json(
        &srv,
        "/profile",
        "application/json",
        br#"{"name":"Dan","age":"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "decode");
    assert!(body["path"].is_string());

    let current = get_json(&srv, "/profile").await;
    assert_eq!(current.name, "Alice");

    // 7. A subsequent valid JSON request succeeds and commits cleanly,
    //    proving no intermediate residue from the earlier failures.
    let (status, body) = post_json(
        &srv,
        "/profile",
        "application/json",
        br#"{"name":"Carol","age":25,"email":"carol@example.com"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "Carol");

    let current = get_json(&srv, "/profile").await;
    assert_eq!(
        current,
        Profile {
            name: "Carol".into(),
            age: 25,
            email: "carol@example.com".into(),
        }
    );
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Plain {
    name: String,
    count: i64,
}

/// Uses the crate-root re-export of the canonical extractor.
async fn echo_mixed(body: actix_web::FormJson<Plain>) -> web::Json<Plain> {
    web::Json(body.into_inner())
}

#[tokio::test(flavor = "local")]
async fn form_json_extractor_accepts_both_media_types_and_rejects_bad_ct() {
    let srv =
        init_service(App::new().service(web::resource("/plain").route(web::post().to(echo_mixed))))
            .await;

    let (status, body) = post_json(
        &srv,
        "/plain",
        "application/x-www-form-urlencoded",
        b"name=form-user&count=7",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "form-user");
    assert_eq!(body["count"], 7);

    let (status, body) = post_json(
        &srv,
        "/plain",
        "application/json",
        br#"{"name":"json-user","count":9}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "json-user");
    assert_eq!(body["count"], 9);

    // JSON with a charset parameter is still recognized.
    let (status, _) = post_json(
        &srv,
        "/plain",
        "application/json; charset=utf-8",
        br#"{"name":"charset","count":1}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Unsupported media type keeps the 415 category.
    let (status, body) = post_json(&srv, "/plain", "text/html", b"<html></html>").await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(body["error"], "unsupported_media_type");

    // Empty JSON body against required fields is a 400 decode error.
    let (status, body) = post_json(&srv, "/plain", "application/json", b"").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "decode");
}

async fn echo_validated(body: web::ValidatedFormJson<Profile>) -> web::Json<Profile> {
    web::Json(body.into_inner())
}

#[tokio::test(flavor = "local")]
async fn validated_extractor_reports_all_field_paths_over_http() {
    let srv = init_service(
        App::new().service(web::resource("/validated").route(web::post().to(echo_validated))),
    )
    .await;

    let (status, body) = post_json(
        &srv,
        "/validated",
        "application/json",
        br#"{"name":"Ada","age":36,"email":"ada@example.com"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "Ada");

    let (status, body) = post_json(
        &srv,
        "/validated",
        "application/json",
        br#"{"name":"  ","age":12,"email":"no-at-sign"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "validation");
    assert_eq!(body["path"], "name");

    let fields = body["fields"].as_array().expect("fields array");
    let paths: Vec<&str> = fields.iter().map(|f| f["path"].as_str().unwrap()).collect();
    assert_eq!(paths, vec!["name", "age", "email"]);

    // A valid form submission through the same validated extractor works.
    let (status, body) = post_json(
        &srv,
        "/validated",
        "application/x-www-form-urlencoded",
        b"name=Grace&age=41&email=grace%40example.com",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "Grace");
}

/// The existing mixed `Either<Json, Form>` extractor and the stock
/// `Form`/`Json` extractors keep working alongside the new atomic one.
#[tokio::test(flavor = "local")]
async fn existing_extractors_remain_compatible() {
    use actix_web::Either;

    async fn either_echo(form: Either<web::Json<Plain>, web::Form<Plain>>) -> web::Json<Plain> {
        let value = match form {
            Either::Left(json) => json.into_inner(),
            Either::Right(form) => form.into_inner(),
        };
        web::Json(value)
    }

    let srv = init_service(
        App::new().service(web::resource("/either").route(web::post().to(either_echo))),
    )
    .await;

    let (status, body) = post_json(
        &srv,
        "/either",
        "application/json",
        br#"{"name":"either-json","count":3}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "either-json");

    let (status, body) = post_json(
        &srv,
        "/either",
        "application/x-www-form-urlencoded",
        b"name=either-form&count=4",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "either-form");
    assert_eq!(body["count"], 4);
}

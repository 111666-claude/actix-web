//! For middleware documentation, see [`Compress`].

use std::{
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
};

use actix_http::{encoding::Encoder, ResponseHead};
use actix_service::{Service, Transform};
#[expect(deprecated, reason = "preserve the public ready future type")]
use actix_utils::future::{ready, Either, Ready};
use futures_core::ready;
use mime::Mime;
use once_cell::sync::Lazy;
use pin_project_lite::pin_project;

use crate::{
    body::{BodySize, EitherBody, MessageBody},
    http::{
        header::{self, AcceptEncoding, ContentEncoding, Encoding, HeaderValue},
        Method, StatusCode,
    },
    service::{ServiceRequest, ServiceResponse},
    Error, HttpMessage, HttpResponse,
};

/// Middleware for compressing response payloads.
///
/// # Encoding Negotiation
/// `Compress` will read the `Accept-Encoding` header to negotiate which compression codec to use.
/// Payloads are not compressed if the header is not sent. The `compress-*` [feature flags] are also
/// considered in this selection process.
///
/// # Pre-compressed Payload
/// If you are serving some data that is already using a compressed representation (e.g., a gzip
/// compressed HTML file from disk) you can signal this to `Compress` by setting an appropriate
/// `Content-Encoding` header. In addition to preventing double compressing the payload, this header
/// is required by the spec when using compressed representations and will inform the client that
/// the content should be uncompressed.
///
/// However, it is not advised to unconditionally serve encoded representations of content because
/// the client may not support it. The [`AcceptEncoding`] typed header has some utilities to help
/// perform manual encoding negotiation, if required. When negotiating content encoding, it is also
/// required by the spec to send a `Vary: Accept-Encoding` header.
///
/// A (naïve) example serving an pre-compressed Gzip file is included below.
///
/// # Examples
/// To enable automatic payload compression just include `Compress` as a top-level middleware:
/// ```
/// use actix_web::{middleware, web, App, HttpResponse};
///
/// let app = App::new()
///     .wrap(middleware::Compress::default())
///     .default_service(web::to(|| async { HttpResponse::Ok().body("hello world") }));
/// ```
///
/// Pre-compressed Gzip file being served from disk with correct headers added to bypass middleware:
/// ```no_run
/// use actix_web::{middleware, http::header, web, App, HttpResponse, Responder};
///
/// async fn index_handler() -> actix_web::Result<impl Responder> {
///     Ok(actix_files::NamedFile::open("./assets/index.html.gz")?
///         .customize()
///         .insert_header(header::ContentEncoding::Gzip))
/// }
///
/// let app = App::new()
///     .wrap(middleware::Compress::default())
///     .default_service(web::to(index_handler));
/// ```
///
/// [feature flags]: ../index.html#crate-features
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Compress;

#[expect(deprecated, reason = "preserve the public ready future type")]
impl<S, B> Transform<S, ServiceRequest> for Compress
where
    B: MessageBody,
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error>,
{
    type Response = ServiceResponse<EitherBody<Encoder<B>>>;
    type Error = Error;
    type Transform = CompressMiddleware<S>;
    type InitError = ();
    type Future = Ready<Result<Self::Transform, Self::InitError>>;

    fn new_transform(&self, service: S) -> Self::Future {
        ready(Ok(CompressMiddleware { service }))
    }
}

pub struct CompressMiddleware<S> {
    service: S,
}

#[expect(deprecated, reason = "preserve the public ready future type")]
impl<S, B> Service<ServiceRequest> for CompressMiddleware<S>
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error>,
    B: MessageBody,
{
    type Response = ServiceResponse<EitherBody<Encoder<B>>>;
    type Error = Error;
    #[allow(clippy::type_complexity)]
    type Future = Either<CompressResponse<S, B>, Ready<Result<Self::Response, Self::Error>>>;

    actix_service::forward_ready!(service);

    #[allow(clippy::borrow_interior_mutable_const)]
    fn call(&self, req: ServiceRequest) -> Self::Future {
        // Negotiate content-encoding once, from the request headers. The method is carried into
        // the response decision so HEAD responses commit the same headers without producing a body.
        let is_head = req.method() == Method::HEAD;
        let accept_encoding = req.get_header::<AcceptEncoding>();

        let accept_encoding = match accept_encoding {
            // missing header; fallback to identity
            None => {
                return Either::left(CompressResponse {
                    encoding: Encoding::identity(),
                    is_head,
                    fut: self.service.call(req),
                    _phantom: PhantomData,
                })
            }

            // valid accept-encoding header
            Some(accept_encoding) => accept_encoding,
        };

        match accept_encoding.negotiate(SUPPORTED_ENCODINGS.iter()) {
            None => {
                let mut res = HttpResponse::with_body(
                    StatusCode::NOT_ACCEPTABLE,
                    SUPPORTED_ENCODINGS_STRING.as_str(),
                );

                res.headers_mut()
                    .insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));

                Either::right(ready(Ok(req
                    .into_response(res)
                    .map_into_boxed_body()
                    .map_into_right_body())))
            }

            Some(encoding) => Either::left(CompressResponse {
                fut: self.service.call(req),
                encoding,
                is_head,
                _phantom: PhantomData,
            }),
        }
    }
}

pin_project! {
    pub struct CompressResponse<S, B>
    where
        S: Service<ServiceRequest>,
    {
        #[pin]
        fut: S::Future,
        encoding: Encoding,
        is_head: bool,
        _phantom: PhantomData<B>,
    }
}

impl<S, B> Future for CompressResponse<S, B>
where
    B: MessageBody,
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error>,
{
    type Output = Result<ServiceResponse<EitherBody<Encoder<B>>>, Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().project();

        match ready!(this.fut.poll(cx)) {
            Ok(resp) => {
                // The negotiated coding is fixed by `call`; resolve it once here. Unknown codings
                // never reach this point because negotiation only returns supported encodings.
                let negotiated = match this.encoding {
                    Encoding::Known(enc) => *enc,
                    Encoding::Unknown(enc) => {
                        unimplemented!("encoding '{enc}' should not be here");
                    }
                };
                let is_head = *this.is_head;

                Poll::Ready(Ok(resp.map_body(move |head, body| {
                    // The encoding decision is represented by a single value and committed to the
                    // head exactly once, before any body byte is produced. It is never revisited
                    // while the body streams and the status code is never rewritten after commit.
                    let body_size = body.size();

                    match EncodingDecision::evaluate(negotiated, is_head, head, body_size) {
                        EncodingDecision::Encode(encoding) => {
                            let encoder = Encoder::compress(encoding, body);

                            // Commit the head only when the adapter actually owns a codec. Codec
                            // selection cannot fail for a negotiated coding, but keep the head and
                            // body consistent if a codec is unavailable.
                            if encoder.is_encoding() {
                                commit_encoding_head(encoding, head);
                            }

                            EitherBody::left(encoder)
                        }

                        EncodingDecision::HeadEncoded(encoding) => {
                            // A HEAD response carries the same encoding headers as GET but must
                            // not generate a body: the source stream is dropped unpolled and the
                            // empty adapter reports stream framing for the committed headers.
                            commit_encoding_head(encoding, head);
                            EitherBody::left(Encoder::head_empty(BodySize::Stream))
                        }

                        EncodingDecision::HeadPassthrough(size) => {
                            // HEAD for an unencoded/pre-encoded representation: preserve the size
                            // framing the GET response would have reported and send no body.
                            EitherBody::left(Encoder::head_empty(size))
                        }

                        EncodingDecision::Passthrough => {
                            EitherBody::left(Encoder::passthrough(body))
                        }

                        EncodingDecision::Empty => {
                            // Empty representation or a status that forbids a body (e.g. 204):
                            // drop the source body and produce no bytes and no encoding header.
                            EitherBody::left(Encoder::head_empty(BodySize::Sized(0)))
                        }
                    }
                })))
            }

            Err(err) => Poll::Ready(Err(err)),
        }
    }
}

/// The single, committed outcome of content-encoding negotiation for one response.
///
/// A decision is computed once, after the downstream service returns a response and before the
/// response head is encoded or the body is polled. Every branch maps to exactly one head commit
/// strategy and one body adapter, so the encoding choice cannot be applied twice or changed after
/// the first byte is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EncodingDecision {
    /// Compress the body with `encoding`; commit `Content-Encoding`/`Vary` and stream framing.
    Encode(ContentEncoding),

    /// `HEAD` of a compressible representation: commit the same headers as [`Self::Encode`] but
    /// produce no body.
    HeadEncoded(ContentEncoding),

    /// `HEAD` of an unencoded or already-encoded representation; report the original `size`
    /// framing while producing no body.
    HeadPassthrough(BodySize),

    /// Forward the body unchanged; compression headers are not added.
    Passthrough,

    /// No body is produced (empty representation or a body-forbidding status such as 204).
    Empty,
}

impl EncodingDecision {
    /// Evaluate the unique encoding decision from the negotiated coding, request method, response
    /// head, and the source body's size hint.
    fn evaluate(
        negotiated: ContentEncoding,
        is_head: bool,
        head: &ResponseHead,
        body_size: BodySize,
    ) -> Self {
        // 204 No Content never carries a body, regardless of what a handler attached.
        if head.status == StatusCode::NO_CONTENT {
            return Self::Empty;
        }

        // Empty representations have nothing to compress and must not advertise an encoding.
        if matches!(body_size, BodySize::None | BodySize::Sized(0)) {
            return Self::Empty;
        }

        // A representation that already declares a content coding is pre-encoded (for example a
        // gzip file on disk); pass it through without double-compressing or altering its headers.
        if head.headers().contains_key(header::CONTENT_ENCODING) {
            return if is_head {
                Self::HeadPassthrough(body_size)
            } else {
                Self::Passthrough
            };
        }

        // 206 Partial Content carries a byte range of the original representation and must not
        // be compressed. 101 Switching Protocols upgrades the connection and is forwarded as-is.
        // Identity negotiation and the content-type predicate likewise exempt the response.
        let exempt = head.status == StatusCode::PARTIAL_CONTENT
            || head.status == StatusCode::SWITCHING_PROTOCOLS
            || negotiated == ContentEncoding::Identity
            || !compress_predicate(head.headers().get(header::CONTENT_TYPE));

        if exempt {
            return if is_head {
                Self::HeadPassthrough(body_size)
            } else {
                Self::Passthrough
            };
        }

        // The representation is compressible with the negotiated coding. Commit it once; HEAD
        // keeps the headers but skips body generation.
        if is_head {
            Self::HeadEncoded(negotiated)
        } else {
            Self::Encode(negotiated)
        }
    }
}

/// Content-type policy for automatic compression.
///
/// Mirrors the historical predicate: missing content types and SVG images are compressed, other
/// images and videos are not, and everything else is compressed.
fn compress_predicate(content_type: Option<&HeaderValue>) -> bool {
    match content_type {
        None => true,
        Some(hdr) => match hdr.to_str().ok().and_then(|hdr| hdr.parse::<Mime>().ok()) {
            Some(mime) if mime.type_() == mime::IMAGE => matches!(mime.subtype(), mime::SVG),
            Some(mime) if mime.type_() == mime::VIDEO => false,
            _ => true,
        },
    }
}

/// Commit the chosen encoding to the response head exactly once.
///
/// Inserts `Content-Encoding`, appends `accept-encoding` to `Vary` (preserving any existing
/// values), removes a stale `Content-Length` that described the uncompressed representation, and
/// switches the head to stream/chunked framing because the encoded length is not known up front.
fn commit_encoding_head(encoding: ContentEncoding, head: &mut ResponseHead) {
    head.headers_mut()
        .insert(header::CONTENT_ENCODING, encoding.to_header_value());
    head.headers_mut()
        .append(header::VARY, HeaderValue::from_static("accept-encoding"));
    head.headers_mut().remove(header::CONTENT_LENGTH);
    head.no_chunking(false);
}

static SUPPORTED_ENCODINGS_STRING: Lazy<String> = Lazy::new(|| {
    #[allow(unused_mut)] // only unused when no compress features enabled
    let mut encoding: Vec<&str> = vec![];

    #[cfg(feature = "compress-brotli")]
    {
        encoding.push("br");
    }

    #[cfg(feature = "compress-gzip")]
    {
        encoding.push("gzip");
        encoding.push("deflate");
    }

    #[cfg(feature = "compress-zstd")]
    {
        encoding.push("zstd");
    }

    assert!(
        !encoding.is_empty(),
        "encoding can not be empty unless __compress feature has been explicitly enabled by itself"
    );

    encoding.join(", ")
});

static SUPPORTED_ENCODINGS: &[Encoding] = &[
    Encoding::identity(),
    #[cfg(feature = "compress-brotli")]
    {
        Encoding::brotli()
    },
    #[cfg(feature = "compress-gzip")]
    {
        Encoding::gzip()
    },
    #[cfg(feature = "compress-gzip")]
    {
        Encoding::deflate()
    },
    #[cfg(feature = "compress-zstd")]
    {
        Encoding::zstd()
    },
];

// move cfg(feature) to prevents_double_compressing if more tests are added
#[cfg(feature = "compress-gzip")]
#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use static_assertions::assert_impl_all;

    use super::*;
    use crate::{http::header::ContentType, middleware::DefaultHeaders, test, web, App};

    const HTML_DATA_PART: &str = "<html><h1>hello world</h1></html";
    const HTML_DATA: &str = const_str::repeat!(HTML_DATA_PART, 100);

    const TEXT_DATA_PART: &str = "hello world ";
    const TEXT_DATA: &str = const_str::repeat!(TEXT_DATA_PART, 100);

    assert_impl_all!(Compress: Send, Sync);

    pub fn gzip_decode(bytes: impl AsRef<[u8]>) -> Vec<u8> {
        use std::io::Read as _;
        let mut decoder = flate2::read::GzDecoder::new(bytes.as_ref());
        let mut buf = Vec::new();
        decoder.read_to_end(&mut buf).unwrap();
        buf
    }

    #[track_caller]
    fn assert_successful_res_with_content_type<B>(res: &ServiceResponse<B>, ct: &str) {
        assert!(res.status().is_success());
        assert!(
            res.headers()
                .get(header::CONTENT_TYPE)
                .expect("Content-type header should be present")
                .to_str()
                .expect("Content-type header should be utf-8")
                .contains(ct),
            "response's content-type did not match {}",
            ct
        );
    }

    #[track_caller]
    fn assert_successful_gzip_res_with_content_type<B>(res: &ServiceResponse<B>, ct: &str) {
        assert_successful_res_with_content_type(res, ct);
        assert_eq!(
            res.headers()
                .get(header::CONTENT_ENCODING)
                .expect("Response should be gzip compressed"),
            "gzip",
        );
    }

    #[track_caller]
    fn assert_successful_identity_res_with_content_type<B>(res: &ServiceResponse<B>, ct: &str) {
        assert_successful_res_with_content_type(res, ct);
        assert!(
            res.headers().get(header::CONTENT_ENCODING).is_none(),
            "response should not be compressed",
        );
    }

    #[tokio::test(flavor = "local")]
    async fn prevents_double_compressing() {
        let app = test::init_service({
            App::new()
                .wrap(Compress::default())
                .route(
                    "/single",
                    web::get().to(move || HttpResponse::Ok().body(TEXT_DATA)),
                )
                .service(
                    web::resource("/double")
                        .wrap(Compress::default())
                        .wrap(DefaultHeaders::new().add(("x-double", "true")))
                        .route(web::get().to(move || HttpResponse::Ok().body(TEXT_DATA))),
                )
        })
        .await;

        let req = test::TestRequest::default()
            .uri("/single")
            .insert_header((header::ACCEPT_ENCODING, "gzip"))
            .to_request();
        let res = test::call_service(&app, req).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers().get("x-double"), None);
        assert_eq!(res.headers().get(header::CONTENT_ENCODING).unwrap(), "gzip");
        let bytes = test::read_body(res).await;
        assert_eq!(gzip_decode(bytes), TEXT_DATA.as_bytes());

        let req = test::TestRequest::default()
            .uri("/double")
            .insert_header((header::ACCEPT_ENCODING, "gzip"))
            .to_request();
        let res = test::call_service(&app, req).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers().get("x-double").unwrap(), "true");
        assert_eq!(res.headers().get(header::CONTENT_ENCODING).unwrap(), "gzip");
        let bytes = test::read_body(res).await;
        assert_eq!(gzip_decode(bytes), TEXT_DATA.as_bytes());
    }

    #[tokio::test(flavor = "local")]
    async fn retains_previously_set_vary_header() {
        let app = test::init_service({
            App::new()
                .wrap(Compress::default())
                .default_service(web::to(move || {
                    HttpResponse::Ok()
                        .insert_header((header::VARY, "x-test"))
                        .body(TEXT_DATA)
                }))
        })
        .await;

        let req = test::TestRequest::default()
            .insert_header((header::ACCEPT_ENCODING, "gzip"))
            .to_request();
        let res = test::call_service(&app, req).await;
        assert_eq!(res.status(), StatusCode::OK);
        #[allow(clippy::mutable_key_type)]
        let vary_headers = res.headers().get_all(header::VARY).collect::<HashSet<_>>();
        assert!(vary_headers.contains(&HeaderValue::from_static("x-test")));
        assert!(vary_headers.contains(&HeaderValue::from_static("accept-encoding")));
    }

    fn configure_predicate_test(cfg: &mut web::ServiceConfig) {
        cfg.route(
            "/html",
            web::get().to(|| {
                HttpResponse::Ok()
                    .content_type(ContentType::html())
                    .body(HTML_DATA)
            }),
        )
        .route(
            "/image",
            web::get().to(|| {
                HttpResponse::Ok()
                    .content_type(ContentType::jpeg())
                    .body(TEXT_DATA)
            }),
        );
    }

    #[tokio::test(flavor = "local")]
    async fn prevents_compression_jpeg() {
        let app = test::init_service(
            App::new()
                .wrap(Compress::default())
                .configure(configure_predicate_test),
        )
        .await;

        let req =
            test::TestRequest::with_uri("/html").insert_header((header::ACCEPT_ENCODING, "gzip"));
        let res = test::call_service(&app, req.to_request()).await;
        assert_successful_gzip_res_with_content_type(&res, "text/html");
        assert_ne!(test::read_body(res).await, HTML_DATA.as_bytes());

        let req =
            test::TestRequest::with_uri("/image").insert_header((header::ACCEPT_ENCODING, "gzip"));
        let res = test::call_service(&app, req.to_request()).await;
        assert_successful_identity_res_with_content_type(&res, "image/jpeg");
        assert_eq!(test::read_body(res).await, TEXT_DATA.as_bytes());
    }

    #[tokio::test(flavor = "local")]
    async fn prevents_compression_empty() {
        let app = test::init_service({
            App::new()
                .wrap(Compress::default())
                .default_service(web::to(move || HttpResponse::Ok().finish()))
        })
        .await;

        let req = test::TestRequest::default()
            .insert_header((header::ACCEPT_ENCODING, "gzip"))
            .to_request();
        let res = test::call_service(&app, req).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert!(!res.headers().contains_key(header::CONTENT_ENCODING));
        assert!(test::read_body(res).await.is_empty());
    }

    #[tokio::test(flavor = "local")]
    async fn skips_compression_partial_content() {
        let app = test::init_service({
            App::new()
                .wrap(Compress::default())
                .default_service(web::to(|| {
                    HttpResponse::PartialContent()
                        .insert_header((header::CONTENT_TYPE, "text/plain"))
                        .insert_header((header::CONTENT_RANGE, "bytes 0-10/100"))
                        .body(TEXT_DATA)
                }))
        })
        .await;

        let req = test::TestRequest::default()
            .insert_header((header::ACCEPT_ENCODING, "gzip"))
            .to_request();
        let res = test::call_service(&app, req).await;
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert!(!res.headers().contains_key(header::CONTENT_ENCODING));
        assert_eq!(test::read_body(res).await, TEXT_DATA.as_bytes());
    }
}

#[cfg(feature = "compress-brotli")]
#[cfg(test)]
mod tests_brotli {
    use super::*;
    use crate::{test, web, App};

    #[tokio::test(flavor = "local")]
    async fn prevents_compression_empty() {
        let app = test::init_service({
            App::new()
                .wrap(Compress::default())
                .default_service(web::to(move || HttpResponse::Ok().finish()))
        })
        .await;

        let req = test::TestRequest::default()
            .insert_header((header::ACCEPT_ENCODING, "br"))
            .to_request();
        let res = test::call_service(&app, req).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert!(!res.headers().contains_key(header::CONTENT_ENCODING));
        assert!(test::read_body(res).await.is_empty());
    }
}

#[cfg(test)]
mod decision_tests {
    use super::*;

    fn head(
        status: StatusCode,
        content_encoding: Option<&'static str>,
        content_type: Option<&'static str>,
    ) -> ResponseHead {
        let mut head = ResponseHead::new(status);
        if let Some(enc) = content_encoding {
            head.headers_mut()
                .insert(header::CONTENT_ENCODING, HeaderValue::from_static(enc));
        }
        if let Some(ct) = content_type {
            head.headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static(ct));
        }
        head
    }

    #[test]
    fn empty_and_no_content_never_encode() {
        let gzip = ContentEncoding::Gzip;

        for size in [BodySize::None, BodySize::Sized(0)] {
            let h = head(StatusCode::OK, None, Some("text/plain"));
            assert_eq!(
                EncodingDecision::evaluate(gzip, false, &h, size),
                EncodingDecision::Empty
            );
            assert_eq!(
                EncodingDecision::evaluate(gzip, true, &h, size),
                EncodingDecision::Empty
            );
        }

        // 204 wins even if a handler attached a non-empty body.
        let h = head(StatusCode::NO_CONTENT, None, None);
        assert_eq!(
            EncodingDecision::evaluate(gzip, false, &h, BodySize::Stream),
            EncodingDecision::Empty
        );
        assert_eq!(
            EncodingDecision::evaluate(gzip, true, &h, BodySize::Stream),
            EncodingDecision::Empty
        );
    }

    #[test]
    fn pre_encoded_and_partial_content_pass_through() {
        let gzip = ContentEncoding::Gzip;

        let h = head(StatusCode::OK, Some("gzip"), Some("text/plain"));
        assert_eq!(
            EncodingDecision::evaluate(gzip, false, &h, BodySize::Sized(29)),
            EncodingDecision::Passthrough
        );
        assert_eq!(
            EncodingDecision::evaluate(gzip, true, &h, BodySize::Sized(29)),
            EncodingDecision::HeadPassthrough(BodySize::Sized(29))
        );

        let h = head(StatusCode::PARTIAL_CONTENT, None, Some("text/plain"));
        assert_eq!(
            EncodingDecision::evaluate(gzip, false, &h, BodySize::Stream),
            EncodingDecision::Passthrough
        );
        assert_eq!(
            EncodingDecision::evaluate(gzip, true, &h, BodySize::Stream),
            EncodingDecision::HeadPassthrough(BodySize::Stream)
        );

        let h = head(StatusCode::SWITCHING_PROTOCOLS, None, None);
        assert_eq!(
            EncodingDecision::evaluate(gzip, false, &h, BodySize::Stream),
            EncodingDecision::Passthrough
        );
    }

    #[test]
    fn identity_and_predicate_exemptions_pass_through() {
        let h = head(StatusCode::OK, None, Some("text/html"));
        assert_eq!(
            EncodingDecision::evaluate(ContentEncoding::Identity, false, &h, BodySize::Stream),
            EncodingDecision::Passthrough
        );

        for ct in ["image/jpeg", "image/png", "video/mp4"] {
            let h = head(StatusCode::OK, None, Some(ct));
            assert_eq!(
                EncodingDecision::evaluate(ContentEncoding::Gzip, false, &h, BodySize::Stream),
                EncodingDecision::Passthrough,
                "{ct} should not be compressed"
            );
            assert_eq!(
                EncodingDecision::evaluate(ContentEncoding::Gzip, true, &h, BodySize::Stream),
                EncodingDecision::HeadPassthrough(BodySize::Stream),
                "{ct} HEAD should pass through"
            );
        }
    }

    #[test]
    fn compressible_get_encodes_and_head_commits_without_body() {
        let gzip = ContentEncoding::Gzip;

        for ct in [
            None,
            Some("text/plain"),
            Some("text/html; charset=utf-8"),
            Some("image/svg+xml"),
        ] {
            let h = head(StatusCode::OK, None, ct);
            assert_eq!(
                EncodingDecision::evaluate(gzip, false, &h, BodySize::Stream),
                EncodingDecision::Encode(gzip),
                "ct={ct:?}"
            );
            assert_eq!(
                EncodingDecision::evaluate(gzip, true, &h, BodySize::Stream),
                EncodingDecision::HeadEncoded(gzip),
                "ct={ct:?}"
            );
        }
    }

    #[test]
    fn predicate_matches_legacy_policy() {
        assert!(compress_predicate(None));
        assert!(compress_predicate(Some(&HeaderValue::from_static(
            "text/html"
        ))));
        assert!(compress_predicate(Some(&HeaderValue::from_static(
            "image/svg+xml"
        ))));
        assert!(!compress_predicate(Some(&HeaderValue::from_static(
            "image/jpeg"
        ))));
        assert!(!compress_predicate(Some(&HeaderValue::from_static(
            "video/mp4"
        ))));
        // Unparseable content types fall back to compressing.
        assert!(compress_predicate(Some(&HeaderValue::from_static(
            "not a mime"
        ))));
    }

    #[test]
    fn commit_encoding_head_sets_headers_and_clears_stale_length() {
        let mut h = head(StatusCode::OK, None, Some("text/plain"));
        h.headers_mut()
            .insert(header::CONTENT_LENGTH, HeaderValue::from_static("1234"));
        h.headers_mut()
            .append(header::VARY, HeaderValue::from_static("x-test"));

        commit_encoding_head(ContentEncoding::Gzip, &mut h);

        assert_eq!(
            h.headers().get(header::CONTENT_ENCODING),
            Some(&HeaderValue::from_static("gzip"))
        );
        assert!(!h.headers().contains_key(header::CONTENT_LENGTH));
        let vary: Vec<_> = h.headers().get_all(header::VARY).collect();
        assert_eq!(vary.len(), 2);
        assert!(vary.contains(&&HeaderValue::from_static("x-test")));
        assert!(vary.contains(&&HeaderValue::from_static("accept-encoding")));
        assert!(h.chunked(), "stream framing flag must be enabled");
    }
}

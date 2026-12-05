//! Atomic, content-type-aware extraction for payloads that may be either
//! URL-encoded form data or JSON.
//!
//! The built-in [`Form`](crate::web::Form) and [`Json`](crate::web::Json)
//! extractors each own one media type and each decode into a freshly built
//! value. Combining them with [`Either`](crate::web::Either) buffers the body
//! first but still leaves the caller to decide what to do with two possible
//! shapes and offers no single place where *read → decode → validate →
//! commit* happens as one atomic step.
//!
//! The types in this module close that gap:
//!
//! * [`FormJsonBody`] reads the request payload exactly once, enforces the
//!   size limit while reading, and only then decodes the buffered bytes.
//!   Decode errors carry a stable, canonical field path (for example
//!   `user.address.zip` or `items[0].name`) via path-tracked deserialization.
//! * [`AtomicValidate`] is the optional validation stage. A value is validated
//!   only after decoding succeeds; validation failures report every offending
//!   field path with a message.
//! * [`FormJson<T>`] and [`ValidatedFormJson<T>`] are the
//!   [`FromRequest`](crate::FromRequest) extractors for handlers.
//! * [`extract_into`] and [`extract_validated_into`] commit the fully
//!   extracted value into an existing target only after every stage succeeds,
//!   so a failed extraction leaves the target's previous value untouched.
//!
//! The payload stream is owned by the extraction future. If the future is
//! cancelled (for example because the client disconnected) or reading hits the
//! limit, the stream is dropped with the future, which releases the underlying
//! connection payload and stops all further parsing. The request body itself
//! is taken from the request [`Payload`] a single time.
//!
//! # Media type dispatch
//!
//! * `application/x-www-form-urlencoded` (with or without a `charset`
//!   parameter) is decoded as a URL-encoded form, honoring the declared
//!   charset.
//! * `application/json` and any `+json` suffix are decoded as JSON.
//! * Any other content type yields
//!   [`FormJsonErrorKind::UnsupportedMediaType`] (HTTP 415) without reading
//!   the body.
//! * When [`FormJsonConfig::content_type_required`] is disabled and no usable
//!   media type is present, the buffered payload is sniffed: a body whose
//!   first non-whitespace byte is `{` or `[` is treated as JSON, otherwise as
//!   a form.
//!
//! Empty bodies and `#[serde(default)]` fields keep the same semantics as the
//! regular [`Form`](crate::web::Form) / [`Json`](crate::web::Json) extractors,
//! because the same decoders are used.
//!
//! # Example: atomic update of shared state
//!
//! ```
//! use std::sync::Mutex;
//!
//! use actix_web::{web, HttpRequest, HttpResponse, Result};
//! use serde::{Deserialize, Serialize};
//!
//! use actix_web::web::{
//!     extract_validated_into, AtomicValidate, FieldViolation, FieldPath,
//!     FormJsonConfig,
//! };
//!
//! #[derive(Deserialize, Serialize, Clone)]
//! struct Profile {
//!     name: String,
//!     age: u8,
//! }
//!
//! impl AtomicValidate for Profile {
//!     fn validate_atomic(&self) -> std::result::Result<(), Vec<FieldViolation>> {
//!         let mut violations = Vec::new();
//!         if self.name.trim().is_empty() {
//!             violations.push(FieldViolation::new(
//!                 FieldPath::root().field("name"),
//!                 "name must not be empty",
//!             ));
//!         }
//!         if self.age < 18 {
//!             violations.push(FieldViolation::new(
//!                 FieldPath::root().field("age"),
//!                 "age must be at least 18",
//!             ));
//!         }
//!         if violations.is_empty() { Ok(()) } else { Err(violations) }
//!     }
//! }
//!
//! async fn update(
//!     req: HttpRequest,
//!     payload: web::Payload,
//!     state: web::Data<Mutex<Profile>>,
//! ) -> Result<HttpResponse> {
//!     let mut payload = payload.into_inner();
//!     let mut profile = state.lock().unwrap();
//!     // `profile` is only replaced when read, decode and validation all succeed.
//!     extract_validated_into(
//!         &req,
//!         &mut payload,
//!         &mut *profile,
//!         &FormJsonConfig::default(),
//!     )
//!     .await?;
//!     Ok(HttpResponse::Ok().json(&*profile))
//! }
//! ```

use std::{
    error::Error as StdError,
    fmt,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

use actix_http::{error::PayloadError, Payload};
use bytes::BytesMut;
use encoding_rs::{Encoding, UTF_8};
use futures_core::{future::LocalBoxFuture, ready};
use futures_util::{FutureExt as _, StreamExt as _};
use serde::de::DeserializeOwned;

#[cfg(feature = "__compress")]
use crate::dev::Decompress;
use crate::{
    error::{Error, ResponseError},
    extract::FromRequest,
    http::{header::CONTENT_LENGTH, StatusCode},
    web, HttpMessage, HttpRequest, HttpResponse,
};

/// The wire format selected for a request payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyFormat {
    /// `application/x-www-form-urlencoded`.
    Form,
    /// `application/json` (including `+json` suffixes).
    Json,
    /// No usable media type was present; resolve after buffering by sniffing.
    Auto,
}

impl BodyFormat {
    /// Stable machine-readable name used in error payloads.
    pub fn as_str(self) -> &'static str {
        match self {
            BodyFormat::Form => "form",
            BodyFormat::Json => "json",
            BodyFormat::Auto => "auto",
        }
    }
}

/// A stable, canonical field path such as `user.address.zip` or `items[0].name`.
///
/// The rendering convention is shared with the path tracker used during
/// deserialization: object fields are joined with `.` and sequence indices are
/// rendered as `[i]` directly after the preceding segment. The root path is the
/// empty string.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct FieldPath(String);

impl FieldPath {
    /// The root of the deserialized value.
    pub fn root() -> Self {
        Self(String::new())
    }

    /// Append an object field segment.
    pub fn field(mut self, name: &str) -> Self {
        if !self.0.is_empty() {
            self.0.push('.');
        }
        self.0.push_str(name);
        self
    }

    /// Append a sequence index segment, rendered as `[index]`.
    pub fn index(mut self, index: usize) -> Self {
        self.0.push_str(&format!("[{index}]"));
        self
    }

    /// Whether this path denotes the root value (no segments).
    pub fn is_root(&self) -> bool {
        self.0.is_empty()
    }

    /// The canonical string representation (`""` for the root).
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for FieldPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for FieldPath {
    fn from(path: &str) -> Self {
        Self(path.to_owned())
    }
}

impl From<String> for FieldPath {
    fn from(path: String) -> Self {
        Self(path)
    }
}

/// A single validation failure pinned to a stable [`FieldPath`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldViolation {
    /// Canonical path of the offending field; empty for the root value.
    pub path: FieldPath,
    /// Human-readable, stable explanation of the violation.
    pub message: String,
}

impl FieldViolation {
    /// Create a field violation.
    pub fn new(path: impl Into<FieldPath>, message: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            message: message.into(),
        }
    }

    /// Canonical path string.
    pub fn path_str(&self) -> &str {
        self.path.as_str()
    }
}

/// Domain validation for a successfully decoded value.
///
/// Implement this trait on the request type to fold validation into the same
/// atomic extraction. Return `Ok(())` when the value is valid; otherwise
/// return every [`FieldViolation`] with its stable field path.
///
/// The extractor never writes the decoded value anywhere until validation
/// returns `Ok`, so a validation failure cannot leave a target object
/// half-updated.
pub trait AtomicValidate {
    /// Validate the decoded value.
    fn validate_atomic(&self) -> Result<(), Vec<FieldViolation>>;
}

/// Categories of failure that can occur during an atomic mixed extraction.
///
/// The status mapping mirrors the established [`crate::error::JsonPayloadError`]
/// and [`crate::error::UrlencodedError`] categories: media-type problems are
/// `415`, limit overflow is `413`, transport payload errors propagate their
/// own status, and decode/validation/encoding problems are `400`.
#[derive(Debug)]
#[non_exhaustive]
pub enum FormJsonErrorKind {
    /// The request `Content-Type` is neither a supported form nor JSON type.
    UnsupportedMediaType {
        /// The offered media type, if a header was present and readable.
        offered: Option<String>,
    },

    /// The `Content-Length` header could not be parsed.
    UnknownLength,

    /// The payload was empty and no default was available from decoding.
    EmptyBody,

    /// The payload exceeded the configured limit.
    Overflow {
        /// Configured maximum accepted payload size in bytes.
        limit: usize,
        /// Length reported by `Content-Length`, when known up front.
        known_length: Option<usize>,
    },

    /// An error from the underlying payload stream (connection/decoder).
    Payload(PayloadError),

    /// The declared charset could not be used to decode the form body.
    Encoding,

    /// The buffered bytes could not be decoded as the selected format.
    Decode {
        /// Format that was attempted.
        format: BodyFormat,
    },

    /// One or more [`AtomicValidate`] checks failed.
    Validation,
}

impl FormJsonErrorKind {
    /// Stable machine-readable category name.
    pub fn name(&self) -> &'static str {
        match self {
            Self::UnsupportedMediaType { .. } => "unsupported_media_type",
            Self::UnknownLength => "unknown_length",
            Self::EmptyBody => "empty_body",
            Self::Overflow { .. } => "overflow",
            Self::Payload(_) => "payload",
            Self::Encoding => "encoding",
            Self::Decode { .. } => "decode",
            Self::Validation => "validation",
        }
    }
}

/// Error returned by [`FormJsonBody`], [`FormJson<T>`] and the `*_into`
/// helpers.
///
/// Every decode and validation failure carries a stable canonical
/// [`path`](Self::path) (empty string denotes the root value). The error
/// renders as a JSON response containing `error`, `message`, `path` and, for
/// validation failures, a `fields` array.
///
/// The payload is boxed so that moving the error through extraction futures
/// and `Result` values stays cheap; the public surface consists of the
/// accessors below.
#[derive(Debug)]
pub struct FormJsonError {
    inner: Box<FormJsonErrorInner>,
}

#[derive(Debug)]
struct FormJsonErrorInner {
    path: String,
    kind: FormJsonErrorKind,
    detail: String,
    violations: Vec<FieldViolation>,
    source: Option<Box<dyn StdError + Send + Sync>>,
}

impl FormJsonError {
    /// The stable canonical field path (`""` for the root).
    pub fn path(&self) -> &str {
        &self.inner.path
    }

    /// The error category.
    pub fn kind(&self) -> &FormJsonErrorKind {
        &self.inner.kind
    }

    /// Stable human-readable detail (the underlying decoder message, or the
    /// joined validation messages).
    pub fn detail(&self) -> &str {
        &self.inner.detail
    }

    /// All field violations for a [`FormJsonErrorKind::Validation`] error.
    pub fn violations(&self) -> &[FieldViolation] {
        &self.inner.violations
    }

    fn new(inner: FormJsonErrorInner) -> Self {
        Self {
            inner: Box::new(inner),
        }
    }

    pub(crate) fn content_type(offered: Option<String>) -> Self {
        let detail = match &offered {
            Some(ct) => format!(
                "Content type `{ct}` is not supported; expected application/x-www-form-urlencoded or application/json"
            ),
            None => {
                "Missing Content-Type; expected application/x-www-form-urlencoded or application/json"
                    .to_owned()
            }
        };
        Self::new(FormJsonErrorInner {
            path: String::new(),
            kind: FormJsonErrorKind::UnsupportedMediaType { offered },
            detail,
            violations: Vec::new(),
            source: None,
        })
    }

    pub(crate) fn unknown_length() -> Self {
        Self::new(FormJsonErrorInner {
            path: String::new(),
            kind: FormJsonErrorKind::UnknownLength,
            detail: "Content-Length header is invalid".to_owned(),
            violations: Vec::new(),
            source: None,
        })
    }

    pub(crate) fn overflow(limit: usize, known_length: Option<usize>) -> Self {
        let detail = match known_length {
            Some(len) => {
                format!("Payload size ({len} bytes) exceeds the allowed limit ({limit} bytes)")
            }
            None => format!("Payload exceeds the allowed limit ({limit} bytes)"),
        };
        Self::new(FormJsonErrorInner {
            path: String::new(),
            kind: FormJsonErrorKind::Overflow {
                limit,
                known_length,
            },
            detail,
            violations: Vec::new(),
            source: None,
        })
    }

    pub(crate) fn payload(err: PayloadError) -> Self {
        let detail = err.to_string();
        // The error is owned by `kind`; `StdError::source` surfaces it from
        // there, so no separate source box is needed.
        Self::new(FormJsonErrorInner {
            path: String::new(),
            kind: FormJsonErrorKind::Payload(err),
            detail,
            violations: Vec::new(),
            source: None,
        })
    }

    pub(crate) fn encoding() -> Self {
        Self::new(FormJsonErrorInner {
            path: String::new(),
            kind: FormJsonErrorKind::Encoding,
            detail: "Could not decode the request body using the declared charset".to_owned(),
            violations: Vec::new(),
            source: None,
        })
    }

    pub(crate) fn decode<E>(format: BodyFormat, path: String, source: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        let detail = source.to_string();
        let path = refine_path(path, &detail);
        Self::new(FormJsonErrorInner {
            path,
            kind: FormJsonErrorKind::Decode { format },
            detail,
            violations: Vec::new(),
            source: Some(Box::new(source)),
        })
    }

    /// Build a validation error from field violations.
    pub fn validation(violations: Vec<FieldViolation>) -> Self {
        let path = violations
            .first()
            .map(|v| v.path.as_str().to_owned())
            .unwrap_or_default();
        let detail = violations
            .iter()
            .map(|v| format!("{}: {}", v.path, v.message))
            .collect::<Vec<_>>()
            .join("; ");
        Self::new(FormJsonErrorInner {
            path,
            kind: FormJsonErrorKind::Validation,
            detail,
            violations,
            source: None,
        })
    }

    fn status_code(&self) -> StatusCode {
        match &self.inner.kind {
            FormJsonErrorKind::UnsupportedMediaType { .. } => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            FormJsonErrorKind::Overflow { .. } => StatusCode::PAYLOAD_TOO_LARGE,
            FormJsonErrorKind::Payload(err) => err.status_code(),
            _ => StatusCode::BAD_REQUEST,
        }
    }
}

impl fmt::Display for FormJsonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = &*self.inner;
        match &inner.kind {
            FormJsonErrorKind::Validation if !inner.violations.is_empty() => {
                write!(f, "Atomic extraction validation failed: ")?;
                for (i, violation) in inner.violations.iter().enumerate() {
                    if i > 0 {
                        f.write_str("; ")?;
                    }
                    write!(f, "{}: {}", violation.path, violation.message)?;
                }
                Ok(())
            }
            _ if !inner.path.is_empty() => {
                write!(
                    f,
                    "Atomic {} extraction failed at field `{}`: {}",
                    inner.kind.name(),
                    inner.path,
                    inner.detail
                )
            }
            _ => write!(
                f,
                "Atomic {} extraction failed: {}",
                inner.kind.name(),
                inner.detail
            ),
        }
    }
}

impl StdError for FormJsonError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        if let Some(source) = self.inner.source.as_ref() {
            return Some(source.as_ref() as &(dyn StdError + 'static));
        }
        match &self.inner.kind {
            FormJsonErrorKind::Payload(err) => Some(err),
            _ => None,
        }
    }
}

impl ResponseError for FormJsonError {
    fn status_code(&self) -> StatusCode {
        FormJsonError::status_code(self)
    }

    fn error_response(&self) -> HttpResponse {
        let inner = &*self.inner;
        let mut body = serde_json::json!({
            "error": inner.kind.name(),
            "message": self.to_string(),
            "detail": inner.detail,
            "path": inner.path,
        });

        if !inner.violations.is_empty() {
            body["fields"] = serde_json::Value::Array(
                inner
                    .violations
                    .iter()
                    .map(|v| {
                        serde_json::json!({
                            "path": v.path.as_str(),
                            "message": v.message,
                        })
                    })
                    .collect(),
            );
        }

        HttpResponse::build(self.status_code()).json(body)
    }
}

/// Extract path information that a decoder did not attach but that is present
/// in the error message (notably `missing field `name``).
fn refine_path(path: String, detail: &str) -> String {
    if !path.is_empty() {
        return path;
    }
    let marker = "missing field `";
    if let Some(start) = detail.find(marker) {
        let rest = &detail[start + marker.len()..];
        if let Some(end) = rest.find('`') {
            return rest[..end].to_owned();
        }
    }
    path
}

/// Convert a path-tracker path to the canonical string used by this module.
fn tracker_path(path: &serde_path_to_error::Path) -> String {
    let rendered = path.to_string();
    if rendered == "." {
        String::new()
    } else {
        rendered
    }
}

fn is_json_mime(mime: &mime::Mime) -> bool {
    mime.subtype() == mime::JSON || mime.suffix() == Some(mime::JSON)
}

fn is_form_mime(mime: &mime::Mime) -> bool {
    mime.type_().as_str() == "application" && mime.subtype().as_str() == "x-www-form-urlencoded"
}

/// Configuration for [`FormJson`] / [`FormJsonBody`] atomic mixed extraction.
///
/// Add an instance to the app via [`App::app_data`](crate::App::app_data) (or
/// wrap it in [`web::Data`]) to customize the limit, media-type policy and
/// error handling.
#[derive(Clone)]
pub struct FormJsonConfig {
    limit: usize,
    content_type_required: bool,
    accept_form: bool,
    accept_json: bool,
    err_handler: FormJsonErrHandler,
}

type FormJsonErrHandler = Option<Rc<dyn Fn(FormJsonError, &HttpRequest) -> Error>>;

/// Default maximum accepted payload size: 2 MiB (matching [`crate::web::Json`]).
pub const DEFAULT_FORM_JSON_LIMIT: usize = 2_097_152;

const DEFAULT_CONFIG: FormJsonConfig = FormJsonConfig {
    limit: DEFAULT_FORM_JSON_LIMIT,
    content_type_required: true,
    accept_form: true,
    accept_json: true,
    err_handler: None,
};

impl FormJsonConfig {
    /// Set the maximum accepted payload size in bytes.
    ///
    /// The limit is enforced both against `Content-Length` up front and while
    /// streaming chunks. Exceeding it yields
    /// [`FormJsonErrorKind::Overflow`] (HTTP 413) and releases the stream.
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    /// Set whether a `Content-Type` header is required.
    ///
    /// When `false`, a missing or unparsable media type triggers content
    /// sniffing after the body is buffered. Defaults to `true`.
    pub fn content_type_required(mut self, required: bool) -> Self {
        self.content_type_required = required;
        self
    }

    /// Enable or disable URL-encoded form acceptance. Defaults to enabled.
    pub fn accept_form(mut self, accept: bool) -> Self {
        self.accept_form = accept;
        self
    }

    /// Enable or disable JSON acceptance. Defaults to enabled.
    pub fn accept_json(mut self, accept: bool) -> Self {
        self.accept_json = accept;
        self
    }

    /// Set a custom error handler, mirroring [`crate::web::JsonConfig`].
    pub fn error_handler<F>(mut self, f: F) -> Self
    where
        F: Fn(FormJsonError, &HttpRequest) -> Error + 'static,
    {
        self.err_handler = Some(Rc::new(f));
        self
    }

    /// Extract config from app data, checking both `T` and `Data<T>`.
    fn from_req(req: &HttpRequest) -> &Self {
        req.app_data::<Self>()
            .or_else(|| req.app_data::<web::Data<Self>>().map(|d| d.as_ref()))
            .unwrap_or(&DEFAULT_CONFIG)
    }
}

impl Default for FormJsonConfig {
    fn default() -> Self {
        DEFAULT_CONFIG
    }
}

/// Classify the request media type before touching the payload stream.
fn classify_format(
    req: &HttpRequest,
    config: &FormJsonConfig,
) -> Result<BodyFormat, FormJsonError> {
    let raw = req.content_type();

    if raw.is_empty() {
        if config.content_type_required {
            return Err(FormJsonError::content_type(None));
        }
        return Ok(BodyFormat::Auto);
    }

    let mime = req
        .mime_type()
        .map_err(|_| FormJsonError::content_type(Some(raw.to_owned())))?;
    let Some(mime) = mime else {
        return Err(FormJsonError::content_type(Some(raw.to_owned())));
    };

    if is_form_mime(&mime) {
        if !config.accept_form {
            return Err(FormJsonError::content_type(Some(raw.to_owned())));
        }
        Ok(BodyFormat::Form)
    } else if is_json_mime(&mime) {
        if !config.accept_json {
            return Err(FormJsonError::content_type(Some(raw.to_owned())));
        }
        Ok(BodyFormat::Json)
    } else {
        Err(FormJsonError::content_type(Some(raw.to_owned())))
    }
}

/// Parse the `Content-Length` header the same way the built-in extractors do.
fn parse_content_length(req: &HttpRequest) -> Result<Option<usize>, ()> {
    if let Some(value) = req.headers().get(CONTENT_LENGTH) {
        let text = value.to_str().map_err(|_| ())?;
        Ok(Some(text.parse::<usize>().map_err(|_| ())?))
    } else {
        Ok(None)
    }
}

fn sniff_format(bytes: &[u8]) -> BodyFormat {
    match bytes.iter().find(|b| !b.is_ascii_whitespace()) {
        Some(&b'{' | &b'[') => BodyFormat::Json,
        _ => BodyFormat::Form,
    }
}

/// Decode fully buffered bytes with path tracking for the selected format.
fn decode_atomic<T>(
    format: BodyFormat,
    body: &[u8],
    encoding: &'static Encoding,
) -> Result<T, FormJsonError>
where
    T: DeserializeOwned,
{
    match format {
        BodyFormat::Json => {
            // `serde_json::Deserializer` implements `Deserializer` for the
            // mutable reference (its `Read` is borrowed), so pass `&mut`.
            let mut deserializer = serde_json::Deserializer::from_slice(body);
            match serde_path_to_error::deserialize::<_, T>(&mut deserializer) {
                Ok(value) => Ok(value),
                Err(error) => {
                    let path = tracker_path(error.path());
                    let inner = error.into_inner();
                    Err(FormJsonError::decode(BodyFormat::Json, path, inner))
                }
            }
        }

        BodyFormat::Form => {
            // The URL-encoded parser works on bytes; for non-UTF-8 charsets the
            // whole body is transcoded first, matching `UrlEncoded`.
            let transcode;
            let input: &[u8] = if encoding == UTF_8 {
                body
            } else {
                let decoded = encoding
                    .decode_without_bom_handling_and_without_replacement(body)
                    .ok_or_else(FormJsonError::encoding)?;
                transcode = decoded.into_owned();
                transcode.as_bytes()
            };

            let parser = form_urlencoded::parse(input);
            let deserializer = serde_urlencoded::Deserializer::new(parser);
            match serde_path_to_error::deserialize::<_, T>(deserializer) {
                Ok(value) => Ok(value),
                Err(error) => {
                    let path = tracker_path(error.path());
                    let inner = error.into_inner();
                    Err(FormJsonError::decode(BodyFormat::Form, path, inner))
                }
            }
        }

        BodyFormat::Auto => {
            // `Auto` is resolved to a concrete format before decoding.
            debug_assert!(false, "Auto format must be resolved before decoding");
            Err(FormJsonError::content_type(None))
        }
    }
}

/// Future that reads and decodes a mixed form/JSON request payload atomically.
///
/// This is the engine behind [`FormJson`]. It can also be awaited directly when
/// building custom extractors or handlers that need the raw typed value.
pub struct FormJsonBody<T> {
    #[cfg(feature = "__compress")]
    stream: Option<Decompress<Payload>>,
    #[cfg(not(feature = "__compress"))]
    stream: Option<Payload>,

    limit: usize,
    length: Option<usize>,
    encoding: &'static Encoding,
    format: BodyFormat,
    err: Option<FormJsonError>,
    fut: Option<LocalBoxFuture<'static, Result<T, FormJsonError>>>,
    _marker: PhantomData<T>,
}

impl<T> Unpin for FormJsonBody<T> {}

impl<T> FormJsonBody<T> {
    /// Create a new extraction future from request parts and config.
    pub fn new(req: &HttpRequest, payload: &mut Payload, config: &FormJsonConfig) -> Self {
        let format = match classify_format(req, config) {
            Ok(format) => format,
            Err(err) => return Self::terminal(err),
        };

        let encoding = match req.encoding() {
            Ok(encoding) => encoding,
            Err(_) => {
                return Self::terminal(FormJsonError::content_type(Some(
                    "unrecognized charset".to_owned(),
                )))
            }
        };

        let length = match parse_content_length(req) {
            Ok(length) => length,
            Err(()) => return Self::terminal(FormJsonError::unknown_length()),
        };

        let limit = config.limit;

        let stream = {
            cfg_if::cfg_if! {
                if #[cfg(feature = "__compress")] {
                    Decompress::from_headers(payload.take(), req.headers()).limit(limit)
                } else {
                    payload.take()
                }
            }
        };

        Self {
            stream: Some(stream),
            limit,
            length,
            encoding,
            format,
            err: None,
            fut: None,
            _marker: PhantomData,
        }
    }

    fn terminal(err: FormJsonError) -> Self {
        Self {
            stream: None,
            limit: DEFAULT_FORM_JSON_LIMIT,
            length: None,
            encoding: UTF_8,
            format: BodyFormat::Json,
            err: Some(err),
            fut: None,
            _marker: PhantomData,
        }
    }

    /// Override the maximum accepted payload size.
    ///
    /// Prefer configuring via [`FormJsonConfig::limit`]; this builder is
    /// provided for parity with [`crate::web::JsonBody::limit`].
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;

        #[cfg(feature = "__compress")]
        {
            self.stream = self.stream.map(|stream| stream.limit(limit));
        }

        self
    }
}

impl<T> Future for FormJsonBody<T>
where
    T: DeserializeOwned + 'static,
{
    type Output = Result<T, FormJsonError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(ref mut fut) = self.fut {
            return Pin::new(fut).poll(cx);
        }

        if let Some(err) = self.err.take() {
            return Poll::Ready(Err(err));
        }

        // Reject a declared oversized body before touching the stream.
        let limit = self.limit;
        if let Some(length) = self.length.take() {
            if length > limit {
                return Poll::Ready(Err(FormJsonError::overflow(limit, Some(length))));
            }
        }

        let encoding = self.encoding;
        let format = self.format;
        let mut stream = self
            .stream
            .take()
            .expect("FormJsonBody polled after completion");

        self.fut = Some(
            async move {
                let mut body = BytesMut::with_capacity(8192);

                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.map_err(|err| match err {
                        PayloadError::Overflow => FormJsonError::overflow(limit, None),
                        err => FormJsonError::payload(err),
                    })?;

                    if body.len() + chunk.len() > limit {
                        // Returning here drops `stream` (and the underlying
                        // payload) immediately; no further chunk is read.
                        return Err(FormJsonError::overflow(limit, None));
                    }

                    body.extend_from_slice(&chunk);
                }

                let bytes = body.freeze();
                let format = match format {
                    BodyFormat::Auto => sniff_format(&bytes),
                    format => format,
                };

                decode_atomic::<T>(format, &bytes, encoding)
            }
            .boxed_local(),
        );

        self.poll(cx)
    }
}

/// Extract a typed value from a URL-encoded form **or** JSON request body,
/// atomically and with stable field-path errors.
///
/// The media type is selected from `Content-Type` (see the [module
/// docs](self)). On failure the extractor returns a [`FormJsonError`] converted
/// into an [`actix_web::Error`](Error) and the handler is not invoked; any
/// target state the handler would have updated is therefore untouched.
///
/// Use [`ValidatedFormJson`] when the type implements [`AtomicValidate`].
#[derive(Debug)]
pub struct FormJson<T>(pub T);

impl_more::impl_deref_and_mut!(<T> in FormJson<T> => T);

impl<T> FormJson<T> {
    /// Unwrap into the inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

/// Alias emphasizing the atomic extraction guarantee.
pub type AtomicFormJson<T> = FormJson<T>;

/// Alias emphasizing the mixed form/JSON media-type handling.
pub type MixedFormJson<T> = FormJson<T>;

/// Alias for [`FormJsonConfig`].
pub type AtomicFormJsonConfig = FormJsonConfig;

/// Alias for [`FormJsonError`].
pub type AtomicExtractError = FormJsonError;

/// Alias for [`FormJsonErrorKind`].
pub type AtomicErrorKind = FormJsonErrorKind;

/// Alias for [`FormJsonBody`].
pub type AtomicBody<T> = FormJsonBody<T>;

type ErrHandler = Option<Rc<dyn Fn(FormJsonError, &HttpRequest) -> Error>>;

fn map_error(err: FormJsonError, req: &HttpRequest, handler: &ErrHandler) -> Error {
    match handler {
        Some(handler) => handler(err, req),
        None => err.into(),
    }
}

/// Future for the [`FormJson<T>`] extractor.
pub struct FormJsonExtractFut<T> {
    fut: FormJsonBody<T>,
    req: HttpRequest,
    err_handler: ErrHandler,
}

impl<T> Future for FormJsonExtractFut<T>
where
    T: DeserializeOwned + 'static,
{
    type Output = Result<FormJson<T>, Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let result = ready!(Pin::new(&mut this.fut).poll(cx));

        Poll::Ready(match result {
            Ok(value) => Ok(FormJson(value)),
            Err(err) => Err(map_error(err, &this.req, &this.err_handler)),
        })
    }
}

impl<T> FromRequest for FormJson<T>
where
    T: DeserializeOwned + 'static,
{
    type Error = Error;
    type Future = FormJsonExtractFut<T>;

    #[inline]
    fn from_request(req: &HttpRequest, payload: &mut Payload) -> Self::Future {
        let config = FormJsonConfig::from_req(req).clone();
        let err_handler = config.err_handler.clone();

        FormJsonExtractFut {
            fut: FormJsonBody::new(req, payload, &config),
            req: req.clone(),
            err_handler,
        }
    }
}

/// Extract a mixed form/JSON body and run [`AtomicValidate`] before producing
/// the value.
///
/// Decode and validation are part of the same atomic extraction: if validation
/// fails, the extractor resolves to a [`FormJsonErrorKind::Validation`] error
/// with stable field paths and the handler is never called.
#[derive(Debug)]
pub struct ValidatedFormJson<T>(pub T);

impl_more::impl_deref_and_mut!(<T> in ValidatedFormJson<T> => T);

impl<T> ValidatedFormJson<T> {
    /// Unwrap into the inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

/// Alias for [`ValidatedFormJson`].
pub type AtomicValidatedFormJson<T> = ValidatedFormJson<T>;

/// Future for the [`ValidatedFormJson<T>`] extractor.
pub struct ValidatedFormJsonExtractFut<T> {
    fut: FormJsonBody<T>,
    req: HttpRequest,
    err_handler: ErrHandler,
}

impl<T> Future for ValidatedFormJsonExtractFut<T>
where
    T: DeserializeOwned + AtomicValidate + 'static,
{
    type Output = Result<ValidatedFormJson<T>, Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let result = ready!(Pin::new(&mut this.fut).poll(cx));

        let result = match result {
            Ok(value) => match value.validate_atomic() {
                Ok(()) => Ok(ValidatedFormJson(value)),
                Err(violations) => Err(FormJsonError::validation(violations)),
            },
            Err(err) => Err(err),
        };

        Poll::Ready(match result {
            Ok(value) => Ok(value),
            Err(err) => Err(map_error(err, &this.req, &this.err_handler)),
        })
    }
}

impl<T> FromRequest for ValidatedFormJson<T>
where
    T: DeserializeOwned + AtomicValidate + 'static,
{
    type Error = Error;
    type Future = ValidatedFormJsonExtractFut<T>;

    #[inline]
    fn from_request(req: &HttpRequest, payload: &mut Payload) -> Self::Future {
        let config = FormJsonConfig::from_req(req).clone();
        let err_handler = config.err_handler.clone();

        ValidatedFormJsonExtractFut {
            fut: FormJsonBody::new(req, payload, &config),
            req: req.clone(),
            err_handler,
        }
    }
}

/// Atomically extract a mixed form/JSON payload into an existing `target`.
///
/// The body is read once and decoded into a fresh value; when `T` implements
/// [`AtomicValidate`], validation runs before the commit. `target` is assigned
/// only after every stage succeeds. On error `target` keeps its previous value.
///
/// This is the building block for handlers that update shared state (for
/// example a `web::Data<Mutex<T>>`): a failed or cancelled request can never
/// leave a partially written object that a later request would observe.
pub async fn extract_validated_into<T>(
    req: &HttpRequest,
    payload: &mut Payload,
    target: &mut T,
    config: &FormJsonConfig,
) -> Result<(), FormJsonError>
where
    T: DeserializeOwned + AtomicValidate + 'static,
{
    let value = FormJsonBody::<T>::new(req, payload, config).await?;
    value.validate_atomic().map_err(FormJsonError::validation)?;
    *target = value;
    Ok(())
}

/// Atomically extract a mixed form/JSON payload into an existing `target`
/// without a separate domain-validation stage (serde decoding is the
/// validation).
///
/// `target` is assigned only after the full body has been read and decoded
/// successfully; on error it retains its previous value.
pub async fn extract_into<T>(
    req: &HttpRequest,
    payload: &mut Payload,
    target: &mut T,
    config: &FormJsonConfig,
) -> Result<(), FormJsonError>
where
    T: DeserializeOwned + 'static,
{
    let value = FormJsonBody::<T>::new(req, payload, config).await?;
    *target = value;
    Ok(())
}

/// Alias for [`extract_validated_into`] using the atomic vocabulary.
pub async fn atomic_extract_into<T>(
    req: &HttpRequest,
    payload: &mut Payload,
    target: &mut T,
    config: &FormJsonConfig,
) -> Result<(), FormJsonError>
where
    T: DeserializeOwned + AtomicValidate + 'static,
{
    extract_validated_into(req, payload, target, config).await
}

#[cfg(test)]
mod tests {
    // Test-only serde shapes have fields that are deserialized but never read.
    #![allow(dead_code)]

    use std::{
        cell::Cell,
        collections::VecDeque,
        pin::Pin,
        rc::Rc,
        task::{Context, Poll},
    };

    use bytes::Bytes;
    use futures_core::Stream;
    use serde::Deserialize;

    use super::*;
    use crate::{
        http::header::{HeaderValue, CONTENT_TYPE},
        test::TestRequest,
    };

    #[derive(Debug, Deserialize, PartialEq)]
    struct Info {
        hello: String,
        counter: i64,
    }

    #[derive(Debug, Deserialize, PartialEq, Default)]
    struct WithDefaults {
        #[serde(default)]
        name: String,
        #[serde(default)]
        count: i64,
    }

    #[derive(Debug, Deserialize, PartialEq, Clone)]
    struct Profile {
        name: String,
        age: u8,
        email: String,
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
                    "email must contain @",
                ));
            }
            if violations.is_empty() {
                Ok(())
            } else {
                Err(violations)
            }
        }
    }

    fn json_req(body: &'static [u8]) -> (HttpRequest, Payload) {
        TestRequest::default()
            .insert_header((CONTENT_TYPE, HeaderValue::from_static("application/json")))
            .set_payload(Bytes::from_static(body))
            .to_http_parts()
    }

    fn form_req(body: &'static [u8]) -> (HttpRequest, Payload) {
        TestRequest::default()
            .insert_header((
                CONTENT_TYPE,
                HeaderValue::from_static("application/x-www-form-urlencoded"),
            ))
            .set_payload(Bytes::from_static(body))
            .to_http_parts()
    }

    #[tokio::test(flavor = "local")]
    async fn decodes_json_and_form_atomically() {
        let (req, mut pl) = json_req(b"{\"hello\":\"world\",\"counter\":123}");
        let value = FormJsonBody::<Info>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap();
        assert_eq!(
            value,
            Info {
                hello: "world".into(),
                counter: 123
            }
        );

        let (req, mut pl) = form_req(b"hello=world&counter=123");
        let value = FormJsonBody::<Info>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap();
        assert_eq!(
            value,
            Info {
                hello: "world".into(),
                counter: 123
            }
        );
    }

    #[tokio::test(flavor = "local")]
    async fn json_type_error_reports_stable_field_path() {
        let (req, mut pl) = json_req(b"{\"hello\":\"world\",\"counter\":\"not-a-number\"}");
        let err = FormJsonBody::<Info>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap_err();

        assert!(matches!(err.kind(), FormJsonErrorKind::Decode { .. }));
        assert_eq!(err.path(), "counter", "path was `{}`", err.path());
        assert!(err.detail().contains("expected i64") || err.detail().contains("invalid type"));

        // The rendered error and JSON response both carry the same stable path.
        let rendered = err.to_string();
        assert!(rendered.contains("counter"));
        let response = HttpResponse::from_error(err);
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test(flavor = "local")]
    async fn form_type_error_reports_stable_field_path() {
        let (req, mut pl) = form_req(b"hello=world&counter=abc");
        let err = FormJsonBody::<Info>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap_err();

        assert!(matches!(err.kind(), FormJsonErrorKind::Decode { .. }));
        assert_eq!(err.path(), "counter");
    }

    #[tokio::test(flavor = "local")]
    async fn nested_and_indexed_paths_are_stable() {
        #[derive(Deserialize, Debug)]
        struct Outer {
            user: User,
            items: Vec<Item>,
        }
        #[derive(Deserialize, Debug)]
        struct User {
            address: Address,
        }
        #[derive(Deserialize, Debug)]
        struct Address {
            zip: u32,
        }
        #[derive(Deserialize, Debug)]
        struct Item {
            name: String,
        }

        let (req, mut pl) = json_req(b"{\"user\":{\"address\":{\"zip\":\"nope\"}},\"items\":[]}");
        let err = FormJsonBody::<Outer>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap_err();
        assert_eq!(err.path(), "user.address.zip");

        let (req, mut pl) =
            json_req(b"{\"user\":{\"address\":{\"zip\":1}},\"items\":[{\"name\":123}]}");
        let err = FormJsonBody::<Outer>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap_err();
        assert_eq!(err.path(), "items[0].name");
    }

    #[tokio::test(flavor = "local")]
    async fn truncated_json_reports_error_and_stable_path() {
        let bodies: &[&[u8]] = &[
            b"{\"hello\":\"world\",\"counter\":12",
            b"{\"hello\": \"wor",
            b"[1,2,3",
        ];

        for body in bodies {
            let build = || {
                TestRequest::default()
                    .insert_header((CONTENT_TYPE, HeaderValue::from_static("application/json")))
                    .set_payload(Bytes::copy_from_slice(body))
                    .to_http_parts()
            };

            let (req, mut pl) = build();
            let err = FormJsonBody::<Info>::new(&req, &mut pl, &FormJsonConfig::default())
                .await
                .unwrap_err();
            assert!(matches!(err.kind(), FormJsonErrorKind::Decode { .. }));

            // Re-running the same truncated input yields the same path.
            let (req2, mut pl2) = build();
            let err2 = FormJsonBody::<Info>::new(&req2, &mut pl2, &FormJsonConfig::default())
                .await
                .unwrap_err();
            assert_eq!(err.path(), err2.path());
        }
    }

    #[tokio::test(flavor = "local")]
    async fn missing_field_path_is_recovered_from_message() {
        let (req, mut pl) = json_req(b"{\"hello\":\"world\"}");
        let err = FormJsonBody::<Info>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap_err();
        assert_eq!(err.path(), "counter");

        let (req, mut pl) = form_req(b"hello=world");
        let err = FormJsonBody::<Info>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap_err();
        assert_eq!(err.path(), "counter");
    }

    #[tokio::test(flavor = "local")]
    async fn empty_form_with_defaults_succeeds() {
        let (req, mut pl) = form_req(b"");
        let value = FormJsonBody::<WithDefaults>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap();
        assert_eq!(value, WithDefaults::default());
    }

    #[tokio::test(flavor = "local")]
    async fn wrong_media_type_is_415_and_does_not_read_body() {
        let (req, mut pl) = TestRequest::default()
            .insert_header((CONTENT_TYPE, HeaderValue::from_static("text/plain")))
            .set_payload(Bytes::from_static(b"hello=world"))
            .to_http_parts();

        let err = FormJsonBody::<Info>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap_err();
        assert!(matches!(
            err.kind(),
            FormJsonErrorKind::UnsupportedMediaType { .. }
        ));
        assert_eq!(err.status_code(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        let response = HttpResponse::from_error(err);
        assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    #[tokio::test(flavor = "local")]
    async fn known_length_overflow_is_413() {
        // Content-Length exceeds the limit; the upfront check rejects before
        // any payload chunk is read (no payload needs to be attached).
        let (req, mut pl) = TestRequest::default()
            .insert_header((CONTENT_TYPE, HeaderValue::from_static("application/json")))
            .insert_header((CONTENT_LENGTH, HeaderValue::from_static("1000")))
            .to_http_parts();

        let err = FormJsonBody::<Info>::new(&req, &mut pl, &FormJsonConfig::default().limit(64))
            .await
            .unwrap_err();
        assert!(matches!(
            err.kind(),
            FormJsonErrorKind::Overflow {
                limit: 64,
                known_length: Some(1000),
            }
        ));
        assert_eq!(err.status_code(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test(flavor = "local")]
    async fn validation_failures_collect_stable_paths() {
        let (req, mut pl) = json_req(br#"{"name":"  ","age":10,"email":"not-an-email"}"#);
        let err = ValidatedFormJsonExtractFut::<Profile> {
            fut: FormJsonBody::new(&req, &mut pl, &FormJsonConfig::default()),
            req: req.clone(),
            err_handler: None,
        }
        .await
        .unwrap_err();

        let resp = HttpResponse::from_error(err);
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let body = crate::body::to_bytes(resp.into_body()).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let paths: Vec<&str> = value["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["path"].as_str().unwrap())
            .collect();
        assert_eq!(paths, vec!["name", "age", "email"]);
        assert_eq!(value["path"], "name");
    }

    #[tokio::test(flavor = "local")]
    async fn validated_success_passes() {
        let (req, mut pl) = json_req(br#"{"name":"Ada","age":36,"email":"ada@example.com"}"#);
        let out = ValidatedFormJson::<Profile>::from_request(&req, &mut pl)
            .await
            .unwrap();
        assert_eq!(out.into_inner().name, "Ada");
    }

    #[tokio::test(flavor = "local")]
    async fn extract_into_commits_only_after_success() {
        let mut target = Profile {
            name: "seed".into(),
            age: 30,
            email: "seed@example.com".into(),
        };

        // Failed extraction must leave the target untouched.
        let (req, mut pl) = json_req(br#"{"name":"Bob","age":17,"email":"bob@example.com"}"#);
        let err = extract_validated_into(&req, &mut pl, &mut target, &FormJsonConfig::default())
            .await
            .unwrap_err();
        assert!(matches!(err.kind(), FormJsonErrorKind::Validation));
        assert_eq!(target.name, "seed");
        assert_eq!(target.age, 30);
        assert_eq!(target.email, "seed@example.com");

        // A later successful request commits atomically.
        let (req, mut pl) = form_req(b"name=Carol&age=25&email=carol%40example.com");
        extract_validated_into(&req, &mut pl, &mut target, &FormJsonConfig::default())
            .await
            .unwrap();
        assert_eq!(
            target,
            Profile {
                name: "Carol".into(),
                age: 25,
                email: "carol@example.com".into(),
            }
        );
    }

    // ---- instrumented stream for cancellation / release guarantees ----

    struct TrackedStream {
        chunks: VecDeque<Result<Bytes, PayloadError>>,
        polls: Rc<Cell<usize>>,
        dropped: Rc<Cell<bool>>,
    }

    impl Stream for TrackedStream {
        type Item = Result<Bytes, PayloadError>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let this = self.get_mut();
            this.polls.set(this.polls.get() + 1);
            if let Some(chunk) = this.chunks.pop_front() {
                return Poll::Ready(Some(chunk));
            }
            Poll::Pending
        }
    }

    impl Drop for TrackedStream {
        fn drop(&mut self) {
            self.dropped.set(true);
        }
    }

    fn tracked_payload(
        chunks: Vec<Result<Bytes, PayloadError>>,
    ) -> (Payload, Rc<Cell<usize>>, Rc<Cell<bool>>) {
        let polls = Rc::new(Cell::new(0));
        let dropped = Rc::new(Cell::new(false));
        let stream = TrackedStream {
            chunks: chunks.into_iter().collect(),
            polls: polls.clone(),
            dropped: dropped.clone(),
        };
        let payload: Payload = Payload::Stream {
            payload: Box::pin(stream),
        };
        (payload, polls, dropped)
    }

    #[tokio::test(flavor = "local")]
    async fn cancellation_releases_stream_and_stops_parsing() {
        let (req, _dummy) = TestRequest::default()
            .insert_header((CONTENT_TYPE, HeaderValue::from_static("application/json")))
            .to_http_parts();
        let (mut payload, polls, dropped) = tracked_payload(vec![]);

        let mut body = FormJsonBody::<Info>::new(&req, &mut payload, &FormJsonConfig::default());

        let waker = futures_util::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let poll = Pin::new(&mut body).poll(&mut cx);
        assert!(poll.is_pending());
        assert!(polls.get() >= 1);
        assert!(!dropped.get());

        // Simulate the request future being cancelled (client disconnect).
        drop(body);
        assert!(
            dropped.get(),
            "payload stream must be released on cancellation"
        );
    }

    #[tokio::test(flavor = "local")]
    async fn overflow_releases_stream_and_never_reads_again() {
        let (req, _dummy) = TestRequest::default()
            .insert_header((CONTENT_TYPE, HeaderValue::from_static("application/json")))
            .to_http_parts();
        let big = Bytes::from(vec![b'x'; 128]);
        let (mut payload, polls, dropped) = tracked_payload(vec![Ok(big)]);

        let err =
            FormJsonBody::<Info>::new(&req, &mut payload, &FormJsonConfig::default().limit(16))
                .await
                .unwrap_err();

        assert!(matches!(
            err.kind(),
            FormJsonErrorKind::Overflow { limit: 16, .. }
        ));
        assert_eq!(polls.get(), 1, "must stop after the overflowing chunk");
        assert!(dropped.get(), "stream must be released after overflow");
    }

    #[tokio::test(flavor = "local")]
    async fn body_is_consumed_at_most_once() {
        let (req, mut pl) = json_req(b"{\"hello\":\"world\",\"counter\":1}");

        let first = FormJsonBody::<Info>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap();
        assert_eq!(first.counter, 1);

        // The request payload slot was taken; a second extraction sees an
        // empty stream and fails at decode rather than replaying the body.
        let second = FormJsonBody::<Info>::new(&req, &mut pl, &FormJsonConfig::default())
            .await
            .unwrap_err();
        assert!(matches!(second.kind(), FormJsonErrorKind::Decode { .. }));
    }

    #[tokio::test(flavor = "local")]
    async fn custom_error_handler_is_used() {
        let (req, mut pl) = form_req(b"counter=not-a-number");
        let config = FormJsonConfig::default().error_handler(|err, _req| {
            crate::error::InternalError::from_response(err, HttpResponse::Conflict().finish())
                .into()
        });

        let body_err = FormJsonBody::<Info>::new(&req, &mut pl, &config)
            .await
            .unwrap_err();
        let mapped = map_error(body_err, &req, &config.err_handler);
        let response = HttpResponse::from_error(mapped);
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }

    #[tokio::test(flavor = "local")]
    async fn extractor_uses_app_config_and_error_handler() {
        let (req, mut pl) = TestRequest::default()
            .insert_header((
                CONTENT_TYPE,
                HeaderValue::from_static("application/x-www-form-urlencoded"),
            ))
            .set_payload(Bytes::from_static(b"counter=not-a-number"))
            .app_data(FormJsonConfig::default().error_handler(|err, _req| {
                crate::error::InternalError::from_response(
                    err,
                    HttpResponse::UnprocessableEntity().finish(),
                )
                .into()
            }))
            .to_http_parts();

        let err = FormJson::<Info>::from_request(&req, &mut pl)
            .await
            .unwrap_err();
        let response = HttpResponse::from_error(err);
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }
}

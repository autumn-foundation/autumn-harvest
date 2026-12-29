//! The built-in HTTP step: one request to an endpoint that the worker names.
//!
//! # Contract
//!
//! - The input names an endpoint of the worker's [`BuiltinSteps`]. The
//!   endpoint holds the base URL, the credential headers and the transport.
//!   The input gives only a path below the base URL.
//! - A path starts with `/`. It has no `..` segment, no `\`, no `?`, no `#`
//!   and no control character. Query pairs go in `query`.
//! - A step header cannot replace an endpoint header, and it cannot set
//!   `host`, `authorization`, `cookie`, a `proxy-` header or a framing
//!   header.
//! - The transport follows no redirect.
//! - A 2xx status, or a status in `ok_status`, is success. The output has
//!   the status, the response headers except `set-cookie`, and the body.
//!   A JSON body is JSON. Another body is text.
//! - `GET`, `HEAD`, `PUT` and `DELETE` retry on a lost connection, a
//!   timeout, a 5xx, a 408 and a 429. `POST` and `PATCH` retry only when the
//!   request did not go out, or on a 408 or a 429. Set `idempotent` to
//!   retry them as `PUT`.
//! - The exchange ends before the attempt deadline, less
//!   [`DEADLINE_RESERVE`](super::DEADLINE_RESERVE). So the step, not a worker
//!   timeout, decides whether a slow `POST` can retry.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::{BuiltinSteps, HTTP_ACTIVITY, StepFailure};
use crate::context::ActivityContext;
use crate::info::ActivityInfo;

/// The default largest response body, in bytes.
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 1024 * 1024;
/// The largest path, in bytes.
pub const MAX_PATH_BYTES: usize = 2048;
/// The most step headers and the most query pairs.
pub const MAX_PAIRS: usize = 64;
/// The longest `Retry-After` wait that the step passes on.
pub const MAX_RETRY_AFTER: Duration = Duration::from_mins(15);

/// An HTTP method that the step can send.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum HttpMethod {
    /// `GET`.
    Get,
    /// `HEAD`.
    Head,
    /// `POST`.
    Post,
    /// `PUT`.
    Put,
    /// `PATCH`.
    Patch,
    /// `DELETE`.
    Delete,
}

impl HttpMethod {
    /// The method name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Head => "HEAD",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
        }
    }

    /// Whether a second send has the same effect as one (RFC 9110 9.2.2).
    #[must_use]
    pub const fn is_idempotent(self) -> bool {
        !matches!(self, Self::Post | Self::Patch)
    }
}

/// One checked HTTP step input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRequest {
    /// The endpoint name.
    pub endpoint: String,
    /// The method.
    pub method: HttpMethod,
    /// The path below the base URL.
    pub path: String,
    /// The query pairs.
    pub query: BTreeMap<String, String>,
    /// The step headers, with lower-case names.
    pub headers: BTreeMap<String, String>,
    /// The JSON body.
    pub body: Option<Value>,
    /// Statuses that also count as success.
    pub ok_status: Vec<u16>,
    /// Whether a `POST` or a `PATCH` can retry.
    pub idempotent: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRequest {
    endpoint: String,
    #[serde(default = "default_method")]
    method: HttpMethod,
    path: String,
    #[serde(default)]
    query: BTreeMap<String, Value>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "present_value")]
    body: Option<Value>,
    #[serde(default)]
    ok_status: Vec<u16>,
    #[serde(default)]
    idempotent: bool,
}

const fn default_method() -> HttpMethod {
    HttpMethod::Get
}

/// Keep an explicit `null` body as `Some(Null)`.
fn present_value<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

/// Headers that a step cannot set.
const FORBIDDEN_HEADERS: &[&str] = &[
    "authorization",
    "connection",
    "content-length",
    "cookie",
    "expect",
    "host",
    "keep-alive",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

impl HttpRequest {
    /// Read and check a step input.
    ///
    /// # Errors
    ///
    /// A permanent `InvalidHttpStep` failure when the input does not parse or
    /// breaks a rule of the module contract.
    pub fn parse(input: Value) -> Result<Self, StepFailure> {
        let raw: RawRequest = serde_json::from_value(input)
            .map_err(|e| invalid(format!("the input does not parse: {e}")))?;
        check_path(&raw.path)?;
        if raw.query.len() > MAX_PAIRS || raw.headers.len() > MAX_PAIRS {
            return Err(invalid(format!(
                "more than {MAX_PAIRS} query pairs or headers"
            )));
        }
        let query = raw
            .query
            .into_iter()
            .filter_map(|(k, v)| super::sql::param_text(&v).map(|t| (k, t)))
            .collect();
        let mut headers = BTreeMap::new();
        for (name, value) in raw.headers {
            let name = name.to_ascii_lowercase();
            check_header(&name, &value)?;
            headers.insert(name, value);
        }
        if raw.body.is_some() && matches!(raw.method, HttpMethod::Get | HttpMethod::Head) {
            return Err(invalid("a GET or HEAD step has no body"));
        }
        if let Some(bad) = raw.ok_status.iter().find(|s| !(100..=599).contains(*s)) {
            return Err(invalid(format!("ok_status {bad} is not an HTTP status")));
        }
        Ok(Self {
            endpoint: raw.endpoint,
            method: raw.method,
            path: raw.path,
            query,
            headers,
            body: raw.body,
            ok_status: raw.ok_status,
            idempotent: raw.idempotent,
        })
    }

    /// Whether a second send is safe.
    #[must_use]
    pub const fn can_resend(&self) -> bool {
        self.idempotent || self.method.is_idempotent()
    }
}

fn invalid(message: impl Into<String>) -> StepFailure {
    StepFailure::permanent("InvalidHttpStep", message)
}

fn check_path(path: &str) -> Result<(), StepFailure> {
    if path.len() > MAX_PATH_BYTES {
        return Err(invalid(format!(
            "the path is longer than {MAX_PATH_BYTES} bytes"
        )));
    }
    if !path.starts_with('/') || path.starts_with("//") {
        return Err(invalid("the path must start with one `/`"));
    }
    if path
        .chars()
        .any(|c| c.is_control() || matches!(c, '\\' | '?' | '#' | ' '))
    {
        return Err(invalid(
            "the path has a control character, a space, `\\`, `?` or `#`",
        ));
    }
    let dot_segment = path.split('/').any(|segment| {
        let decoded = segment.to_ascii_lowercase().replace("%2e", ".");
        decoded == "." || decoded == ".."
    });
    if dot_segment || path.to_ascii_lowercase().contains("%2f") {
        return Err(invalid(
            "the path has a `.` or `..` segment, or an encoded `/`",
        ));
    }
    Ok(())
}

fn check_header(name: &str, value: &str) -> Result<(), StepFailure> {
    let token = !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b));
    if !token {
        return Err(invalid(format!("`{name}` is not a header name")));
    }
    if FORBIDDEN_HEADERS.contains(&name) || name.starts_with("proxy-") {
        return Err(invalid(format!("a step cannot set the header `{name}`")));
    }
    if value.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) {
        return Err(invalid(format!("the header `{name}` has a line break")));
    }
    Ok(())
}

/// The request that a transport sends.
#[derive(Clone, PartialEq, Eq)]
pub struct OutboundRequest {
    /// The method.
    pub method: HttpMethod,
    /// The full URL.
    pub url: url::Url,
    /// The headers. Endpoint headers come first.
    pub headers: Vec<(String, String)>,
    /// The body bytes.
    pub body: Option<Vec<u8>>,
    /// The deadline of the whole exchange.
    pub timeout: Duration,
    /// The largest body to read.
    pub max_response_bytes: usize,
}

impl std::fmt::Debug for OutboundRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Header values can hold a credential.
        let names: Vec<&str> = self.headers.iter().map(|(n, _)| n.as_str()).collect();
        f.debug_struct("OutboundRequest")
            .field("method", &self.method)
            .field("url", &self.url.as_str())
            .field("headers", &names)
            .finish_non_exhaustive()
    }
}

/// A response that a transport read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    /// The status code.
    pub status: u16,
    /// The headers, with lower-case names.
    pub headers: Vec<(String, String)>,
    /// The body, at most `max_response_bytes`.
    pub body: Vec<u8>,
}

/// Why a transport got no response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportError {
    /// The request did not go out. A second attempt is safe.
    NotSent(String),
    /// The request can have gone out: a timeout or a lost connection.
    Lost(String),
    /// The response body was longer than `max_response_bytes`.
    TooLarge,
}

/// The future that an [`HttpTransport`] returns.
pub type HttpFuture =
    Pin<Box<dyn Future<Output = Result<HttpResponse, TransportError>> + Send + 'static>>;

/// A client that sends one request and follows no redirect.
///
/// [`ReqwestTransport`] (feature `builtin-http`) is the plain client. A
/// gateway, for example a San Mateo proxy, can be a transport too.
pub trait HttpTransport: Send + Sync + 'static {
    /// Send `request` and read the response.
    fn send(&self, request: OutboundRequest) -> HttpFuture;
}

/// An endpoint that the HTTP step can reach.
pub struct HttpEndpoint {
    base: url::Url,
    headers: Vec<(String, String)>,
    methods: Vec<HttpMethod>,
    timeout: Duration,
    max_response_bytes: usize,
    transport: Arc<dyn HttpTransport>,
}

impl HttpEndpoint {
    /// An endpoint at `base` that allows `GET` only, with a 30 second
    /// timeout and a 1 MiB response limit.
    ///
    /// # Errors
    ///
    /// A message when `base` is not an `http` or `https` URL, or when it has
    /// a query, a fragment or a user name.
    pub fn new(base: &str, transport: impl HttpTransport) -> Result<Self, String> {
        let base = url::Url::parse(base).map_err(|e| format!("the base URL: {e}"))?;
        if !matches!(base.scheme(), "http" | "https") {
            return Err("the base URL must use http or https".to_owned());
        }
        if base.query().is_some() || base.fragment().is_some() || !base.username().is_empty() {
            return Err("the base URL must have no query, fragment or user".to_owned());
        }
        Ok(Self {
            base,
            headers: Vec::new(),
            methods: vec![HttpMethod::Get],
            timeout: Duration::from_secs(30),
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            transport: Arc::new(transport),
        })
    }

    /// Send `name: value` on each request, for example a credential.
    ///
    /// # Errors
    ///
    /// A message when the name or the value cannot be a header.
    pub fn header(mut self, name: &str, value: impl Into<String>) -> Result<Self, String> {
        let name = name.to_ascii_lowercase();
        let value = value.into();
        let token = !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b));
        if !token || value.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) {
            return Err(format!("`{name}` is not a valid header"));
        }
        self.headers.push((name, value));
        Ok(self)
    }

    /// Allow these methods. The default is `GET` only.
    #[must_use]
    pub fn methods(mut self, methods: &[HttpMethod]) -> Self {
        self.methods = methods.to_vec();
        self
    }

    /// Set the deadline of each exchange.
    #[must_use]
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Set the largest response body.
    #[must_use]
    pub const fn max_response_bytes(mut self, bytes: usize) -> Self {
        self.max_response_bytes = bytes;
        self
    }

    /// The outbound request for a checked step input.
    ///
    /// # Errors
    ///
    /// A permanent failure when the endpoint does not allow the method, or
    /// when the body does not serialize.
    pub fn outbound(&self, request: &HttpRequest) -> Result<OutboundRequest, StepFailure> {
        if !self.methods.contains(&request.method) {
            return Err(StepFailure::permanent(
                "MethodNotAllowed",
                format!(
                    "the endpoint `{}` does not allow {}",
                    request.endpoint,
                    request.method.as_str()
                ),
            ));
        }
        let mut url = self.base.clone();
        let path = format!("{}{}", self.base.path().trim_end_matches('/'), request.path);
        url.set_path(&path);
        if !request.query.is_empty() {
            url.query_pairs_mut().extend_pairs(&request.query);
        }
        let mut headers = self.headers.clone();
        for (name, value) in &request.headers {
            if headers.iter().any(|(n, _)| n == name) {
                return Err(invalid(format!(
                    "the endpoint sets the header `{name}`; a step cannot replace it"
                )));
            }
            headers.push((name.clone(), value.clone()));
        }
        let body = match &request.body {
            None => None,
            Some(value) => {
                if !headers.iter().any(|(n, _)| n == "content-type") {
                    headers.push(("content-type".to_owned(), "application/json".to_owned()));
                }
                Some(serde_json::to_vec(value).map_err(|e| invalid(e.to_string()))?)
            }
        };
        Ok(OutboundRequest {
            method: request.method,
            url,
            headers,
            body,
            timeout: self.timeout,
            max_response_bytes: self.max_response_bytes,
        })
    }
}

impl std::fmt::Debug for HttpEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&str> = self.headers.iter().map(|(n, _)| n.as_str()).collect();
        f.debug_struct("HttpEndpoint")
            .field("base", &self.base.as_str())
            .field("headers", &names)
            .field("methods", &self.methods)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

/// The [`ActivityInfo`] of [`HTTP_ACTIVITY`].
#[must_use]
pub fn activity_info() -> ActivityInfo {
    super::step_info(HTTP_ACTIVITY, handle)
}

fn handle(
    ctx: &ActivityContext,
    input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        let steps = super::steps(ctx).map_err(StepFailure::into_payload)?;
        let budget = super::step_budget(ctx.time_remaining()).map_err(StepFailure::into_payload)?;
        run_within(steps, input, budget)
            .await
            .map_err(StepFailure::into_payload)
    })
}

/// Run one HTTP step input against `steps`.
///
/// # Errors
///
/// The [`StepFailure`] of the check, the transport or the status.
pub async fn run(steps: &BuiltinSteps, input: Value) -> Result<Value, StepFailure> {
    run_within(steps, input, None).await
}

/// Run one HTTP step input against `steps` within `budget`.
///
/// The exchange timeout is the shorter of the endpoint timeout and the
/// budget. A transport that runs past it counts as a lost request.
///
/// # Errors
///
/// The [`StepFailure`] of the check, the transport or the status.
pub async fn run_within(
    steps: &BuiltinSteps,
    input: Value,
    budget: Option<Duration>,
) -> Result<Value, StepFailure> {
    let request = HttpRequest::parse(input)?;
    let endpoint = steps.http_endpoint(&request.endpoint).ok_or_else(|| {
        StepFailure::permanent(
            "UnknownEndpoint",
            format!("this worker has no endpoint `{}`", request.endpoint),
        )
    })?;
    let mut outbound = endpoint.outbound(&request)?;
    outbound.timeout = super::bounded(outbound.timeout, budget);
    let limit = outbound.timeout;
    let sent = tokio::time::timeout(limit, endpoint.transport.send(outbound))
        .await
        .unwrap_or_else(|_| {
            Err(TransportError::Lost(
                "the exchange ran out of time".to_owned(),
            ))
        });
    let response = sent.map_err(|e| transport_failure(&e, request.can_resend()))?;
    finish(&request, &response)
}

fn transport_failure(error: &TransportError, can_resend: bool) -> StepFailure {
    match error {
        TransportError::NotSent(m) => StepFailure::retryable("HttpNotSent", m.clone()),
        TransportError::Lost(m) if can_resend => StepFailure::retryable("HttpLost", m.clone()),
        TransportError::Lost(m) => StepFailure::permanent("HttpOutcomeUnknown", m.clone()),
        TransportError::TooLarge => {
            StepFailure::permanent("HttpResponseTooLarge", "the response body is too large")
        }
    }
}

/// The step output of a response, or the failure of its status.
///
/// # Errors
///
/// A [`StepFailure`] for a status that is not success. See the module
/// contract for which ones retry.
pub fn finish(request: &HttpRequest, response: &HttpResponse) -> Result<Value, StepFailure> {
    let status = response.status;
    let success = (200..300).contains(&status) || request.ok_status.contains(&status);
    if !success {
        return Err(status_failure(request, response));
    }
    let mut headers = Map::new();
    for (name, value) in &response.headers {
        if name == "set-cookie" {
            continue;
        }
        // A repeated header keeps its last value.
        headers.insert(name.clone(), Value::String(value.clone()));
    }
    let is_json = response.headers.iter().any(|(n, v)| {
        n == "content-type" && {
            let media = v
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            media == "application/json" || media.ends_with("+json")
        }
    });
    let body = if response.body.is_empty() {
        Value::Null
    } else if is_json {
        serde_json::from_slice(&response.body)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&response.body).into_owned()))
    } else {
        Value::String(String::from_utf8_lossy(&response.body).into_owned())
    };
    Ok(json!({ "status": status, "headers": headers, "body": body }))
}

fn status_failure(request: &HttpRequest, response: &HttpResponse) -> StepFailure {
    let status = response.status;
    let message = format!(
        "{} {} returned {status}",
        request.method.as_str(),
        request.path
    );
    let details = json!({ "status": status });
    // 408 and 429 mean that the server did not act on the request.
    let not_processed = status == 408 || status == 429;
    let failure = if not_processed || (status >= 500 && request.can_resend()) {
        let failure = StepFailure::retryable("HttpStatus", message);
        match retry_after(response) {
            Some(wait) => failure.with_retry_after(wait),
            None => failure,
        }
    } else if status >= 500 {
        StepFailure::permanent("HttpOutcomeUnknown", message)
    } else {
        StepFailure::permanent("HttpStatus", message)
    };
    failure.with_details(details)
}

/// The `Retry-After` wait in seconds, capped at [`MAX_RETRY_AFTER`].
fn retry_after(response: &HttpResponse) -> Option<Duration> {
    let value = response
        .headers
        .iter()
        .find(|(n, _)| n == "retry-after")
        .map(|(_, v)| v.trim())?;
    let seconds: u64 = value.parse().ok()?;
    Some(Duration::from_secs(seconds).min(MAX_RETRY_AFTER))
}

#[cfg(feature = "builtin-http")]
pub use reqwest_transport::ReqwestTransport;

#[cfg(feature = "builtin-http")]
mod reqwest_transport {
    use super::{
        HttpFuture, HttpMethod, HttpResponse, HttpTransport, OutboundRequest, TransportError,
    };

    /// The plain HTTP transport. It follows no redirect and uses the
    /// post-quantum TLS provider of [`crate::pq_tls`].
    #[derive(Debug, Clone)]
    pub struct ReqwestTransport {
        client: reqwest::Client,
    }

    impl ReqwestTransport {
        /// A new client.
        ///
        /// # Errors
        ///
        /// A message when the client cannot be built.
        pub fn new() -> Result<Self, String> {
            crate::pq_tls::install_default();
            let client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(std::time::Duration::from_secs(10))
                .build()
                .map_err(|e| format!("no HTTP client: {e}"))?;
            Ok(Self { client })
        }
    }

    impl HttpTransport for ReqwestTransport {
        fn send(&self, request: OutboundRequest) -> HttpFuture {
            let client = self.client.clone();
            Box::pin(async move {
                let method = match request.method {
                    HttpMethod::Get => reqwest::Method::GET,
                    HttpMethod::Head => reqwest::Method::HEAD,
                    HttpMethod::Post => reqwest::Method::POST,
                    HttpMethod::Put => reqwest::Method::PUT,
                    HttpMethod::Patch => reqwest::Method::PATCH,
                    HttpMethod::Delete => reqwest::Method::DELETE,
                };
                let mut builder = client.request(method, request.url).timeout(request.timeout);
                for (name, value) in &request.headers {
                    builder = builder.header(name, value);
                }
                if let Some(body) = request.body {
                    builder = builder.body(body);
                }
                let mut response = builder.send().await.map_err(|e| {
                    // Error text can hold the URL; it holds no header value.
                    if e.is_connect() || e.is_builder() {
                        TransportError::NotSent(e.without_url().to_string())
                    } else {
                        TransportError::Lost(e.without_url().to_string())
                    }
                })?;
                let status = response.status().as_u16();
                let headers = response
                    .headers()
                    .iter()
                    .filter_map(|(n, v)| {
                        v.to_str()
                            .ok()
                            .map(|v| (n.as_str().to_owned(), v.to_owned()))
                    })
                    .collect();
                let mut body = Vec::new();
                while let Some(chunk) = response
                    .chunk()
                    .await
                    .map_err(|e| TransportError::Lost(e.without_url().to_string()))?
                {
                    if body.len() + chunk.len() > request.max_response_bytes {
                        return Err(TransportError::TooLarge);
                    }
                    body.extend_from_slice(&chunk);
                }
                Ok(HttpResponse {
                    status,
                    headers,
                    body,
                })
            })
        }
    }
}

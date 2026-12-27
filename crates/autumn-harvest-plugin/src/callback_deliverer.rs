//! Default outbound HTTP transport for durable completion callbacks (issue #605).
//!
//! `autumn-harvest` core ships no HTTP client.
//! [`autumn_harvest::completion_callback::CompletionCallbackDeliverer`] is a
//! thin transport seam, as `PayloadStore` and `HistoryArchiver` are.
//! [`ReqwestCallbackDeliverer`] is the default implementation. The plugin
//! wires it on both backends when an embedder configures completion
//! callbacks with no deliverer of their own. The Postgres scanner and the
//! `SQLite` delivery pump each send through it.

use autumn_harvest::completion_callback::{
    CompletionCallbackDeliverer, DeliverFuture, DeliveryAttempt, parse_retry_after,
};
use std::time::Duration;

/// Default request timeout for a completion-callback delivery attempt.
pub const DEFAULT_DELIVERY_TIMEOUT: Duration = Duration::from_secs(10);

/// A [`CompletionCallbackDeliverer`] backed by a `reqwest::Client`.
///
/// Redirects are never followed (`redirect::Policy::none()`). An allowlisted
/// host can respond with a 3xx that points at a non-allowlisted (e.g.
/// internal) address. Chasing it would bypass the SSRF guard enforced at
/// registration/enqueue time. A 3xx is reported as its literal status code.
/// `DeliveryAttempt::is_success` classifies it as a failure, because only
/// 2xx is success. So it takes the normal retry/backoff/dead-letter path.
///
/// A `Retry-After` response header goes onto the attempt. Core uses it as
/// the backoff floor (issue #1832).
pub struct ReqwestCallbackDeliverer {
    client: reqwest::Client,
}

impl ReqwestCallbackDeliverer {
    /// Build a deliverer with [`DEFAULT_DELIVERY_TIMEOUT`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_timeout(DEFAULT_DELIVERY_TIMEOUT)
    }

    /// Build a deliverer with a custom per-request timeout.
    ///
    /// # Panics
    /// Never panics in practice. The internal `expect` guards a
    /// `reqwest::Client` builder failure. That cannot occur for this static,
    /// valid configuration (a timeout and a redirect policy).
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "the static client configuration is valid"
    )]
    pub fn with_timeout(timeout: Duration) -> Self {
        let client = crate::http::client_builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("reqwest client with a static, valid configuration must build");
        Self { client }
    }
}

impl Default for ReqwestCallbackDeliverer {
    fn default() -> Self {
        Self::new()
    }
}

impl CompletionCallbackDeliverer for ReqwestCallbackDeliverer {
    fn deliver<'a>(
        &'a self,
        target_url: &'a str,
        body: &'a [u8],
        headers: &'a [(&'static str, String)],
    ) -> DeliverFuture<'a> {
        Box::pin(async move {
            let mut request = self
                .client
                .post(target_url)
                .header("Content-Type", "application/json")
                .body(body.to_vec());
            for (name, value) in headers {
                request = request.header(*name, value);
            }

            match request.send().await {
                Ok(response) => {
                    let attempt = DeliveryAttempt::success(response.status().as_u16());
                    // Core clamps the hint and ignores it on a permanent 4xx.
                    let retry_after = response
                        .headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| parse_retry_after(value, jiff::Timestamp::now()));
                    match retry_after {
                        Some(delay) => attempt.with_retry_after(delay),
                        None => attempt,
                    }
                }
                Err(error) => DeliveryAttempt::transport_error(error.to_string()),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deliverer_is_object_safe_and_send_sync() {
        fn assert_bounds<T: CompletionCallbackDeliverer>() {}
        assert_bounds::<ReqwestCallbackDeliverer>();
        let _: Box<dyn CompletionCallbackDeliverer> = Box::new(ReqwestCallbackDeliverer::new());
    }

    /// Serve one canned HTTP response on a loopback port.
    async fn one_response_server(response: &'static str) -> String {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut buf = [0_u8; 4096];
            let _ = socket.read(&mut buf).await;
            let _ = socket.write_all(response.as_bytes()).await;
        });
        format!("http://{addr}/hook")
    }

    #[tokio::test]
    async fn deliver_reports_the_retry_after_header() {
        let url = one_response_server(
            "HTTP/1.1 429 Too Many Requests\r\nretry-after: 10\r\n\
             content-length: 0\r\nconnection: close\r\n\r\n",
        )
        .await;
        let attempt = ReqwestCallbackDeliverer::new()
            .deliver(&url, b"{}", &[])
            .await;
        assert_eq!(attempt.status, Some(429));
        assert_eq!(attempt.retry_after, Some(Duration::from_secs(10)));
    }

    #[tokio::test]
    async fn deliver_without_retry_after_reports_none() {
        let url = one_response_server(
            "HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        )
        .await;
        let attempt = ReqwestCallbackDeliverer::new()
            .deliver(&url, b"{}", &[])
            .await;
        assert_eq!(attempt.status, Some(400));
        assert_eq!(attempt.retry_after, None);
    }

    #[test]
    fn default_matches_new() {
        let _ = ReqwestCallbackDeliverer::default();
        let _ = ReqwestCallbackDeliverer::new();
        let _ = ReqwestCallbackDeliverer::with_timeout(Duration::from_secs(5));
    }
}

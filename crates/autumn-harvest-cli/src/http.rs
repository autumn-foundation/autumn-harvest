//! HTTP transport, event streams and the worker drain wait.

use super::MAX_CONNECT_TIMEOUT;
use super::SSE_IDLE_TIMEOUT;
use super::args::ApiMethod;
use super::args::ApiRequest;
use super::args::Cli;
use super::commands::Commands;
use super::error::CliError;
use super::output::render_response;
use super::paths::path_segment;
use super::resource_commands::WorkerCommand;
use serde_json::Value;

/// Execute the API request represented by the CLI arguments.
///
/// # Errors
///
/// Returns an error if request construction fails, the HTTP request fails, the
/// API returns a non-success status, or the response body is not valid JSON.
pub async fn execute(cli: &Cli) -> Result<Value, CliError> {
    execute_request(cli, &cli.api_request()?).await
}

/// Send `request` with the settings of `cli`, and parse the JSON response.
///
/// # Errors
///
/// As [`execute`].
pub async fn execute_request(cli: &Cli, request: &ApiRequest) -> Result<Value, CliError> {
    let timeout = cli.request_timeout();
    let client = http_client(timeout)?;
    let url = format!("{}{}", cli.base_url.trim_end_matches('/'), request.path);
    let builder = match request.method {
        ApiMethod::Get => client.get(url),
        ApiMethod::Patch => client.patch(url),
        ApiMethod::Post => client.post(url),
        ApiMethod::Put => client.put(url),
        ApiMethod::Delete => client.delete(url),
    };
    // Issue #1579: a bare `Accept: */*` (curl's own default) makes the
    // server's error-page negotiation treat the request as browser
    // navigation. It then returns an HTML error page, not the
    // documented JSON body, on a validation error. State the CLI's
    // real expectation here so its behavior never depends on a
    // client-library default.
    let builder = builder.header("Accept", "application/json");
    let builder = if let Some(token) = &cli.token {
        builder.bearer_auth(token)
    } else {
        builder
    };
    // Mutating requests identify the CLI as the call source and carry the
    // operator identity and correlation id when supplied.
    let builder = if request.method == ApiMethod::Get {
        builder
    } else {
        let mut b = builder.header("x-harvest-source", "cli");
        if let Some(actor) = &cli.actor {
            b = b.header("x-harvest-actor", actor);
        }
        if let Some(rid) = &cli.request_id {
            b = b.header("x-request-id", rid);
        }
        b
    };
    let builder = if let Some(body) = &request.body {
        builder.json(body)
    } else {
        builder
    };

    let response = builder
        .send()
        .await
        .map_err(|e| transport_error(e, timeout))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|e| transport_error(e, timeout))?;
    if !status.is_success() {
        return Err(CliError::Http { status, body });
    }
    if body.trim().is_empty() {
        return Ok(Value::Null);
    }

    serde_json::from_str(&body).map_err(CliError::ParseResponse)
}

/// An HTTP client whose every request ends within `timeout` (issue #1832).
///
/// # Errors
///
/// Returns [`CliError::Request`] if the TLS backend fails to start.
pub fn http_client(timeout: std::time::Duration) -> Result<reqwest::Client, CliError> {
    Ok(http_client_builder()
        .timeout(timeout)
        .connect_timeout(timeout.min(MAX_CONNECT_TIMEOUT))
        .build()?)
}

/// An HTTP client for an SSE stream (issue #1832).
///
/// A total timeout would cut a live stream. So this client bounds only the
/// connect phase and the silence between two reads.
fn sse_client(timeout: std::time::Duration) -> Result<reqwest::Client, CliError> {
    Ok(http_client_builder()
        .connect_timeout(timeout.min(MAX_CONNECT_TIMEOUT))
        .read_timeout(timeout.max(SSE_IDLE_TIMEOUT))
        .build()?)
}

/// Map a transport error. A timeout names the limit that expired.
fn transport_error(error: reqwest::Error, timeout: std::time::Duration) -> CliError {
    if !error.is_timeout() {
        CliError::Request(error)
    } else if error.is_connect() {
        CliError::ConnectTimeout {
            seconds: timeout.min(MAX_CONNECT_TIMEOUT).as_secs(),
        }
    } else {
        CliError::Timeout {
            seconds: timeout.as_secs(),
        }
    }
}

/// Send `request` and wait at most `timeout` for the response headers.
///
/// A non-2xx response becomes [`CliError::Http`]. Its body must arrive in the
/// same `timeout` as the headers. Only a 2xx stream has no total limit, so a
/// live stream can run for as long as it needs.
async fn send_for_stream(
    request: reqwest::RequestBuilder,
    timeout: std::time::Duration,
) -> Result<reqwest::Response, CliError> {
    let deadline = tokio::time::Instant::now() + timeout;
    let timed_out = |_| CliError::Timeout {
        seconds: timeout.as_secs(),
    };
    let response = tokio::time::timeout_at(deadline, request.send())
        .await
        .map_err(timed_out)?
        .map_err(|e| transport_error(e, timeout))?;
    let status = response.status();
    if !status.is_success() {
        let body = tokio::time::timeout_at(deadline, response.text())
            .await
            .map_err(timed_out)?
            .map_err(|e| transport_error(e, timeout))?;
        return Err(CliError::Http { status, body });
    }
    Ok(response)
}

/// Open the SSE stream for `execution_id` and print events to stdout.
///
/// Each complete SSE event block is printed as `<event-type>: <data>`.
/// The function returns when the server sends `event: stream-end` or the
/// connection closes. SSE comment lines (keepalives) are silently discarded.
pub async fn run_events_tail(
    cli: &Cli,
    execution_id: &str,
    last_event_id: Option<i32>,
) -> Result<(), CliError> {
    let path = format!("/executions/{}", path_segment(execution_id));
    let url = format!(
        "{}{}/events/stream",
        cli.base_url.trim_end_matches('/'),
        path
    );

    let timeout = cli.http_timeout();
    let client = sse_client(timeout)?;
    let mut builder = client
        .get(&url)
        .header("Accept", "text/event-stream")
        .header("Cache-Control", "no-cache");

    if let Some(token) = &cli.token {
        builder = builder.bearer_auth(token);
    }
    if let Some(id) = last_event_id {
        builder = builder.header("Last-Event-ID", id.to_string());
    }

    let mut response = send_for_stream(builder, timeout).await?;
    let mut buf: Vec<u8> = Vec::new();
    // SSE fields for the current event block.
    let mut ev_id = String::new();
    let mut ev_type = String::new();
    let mut ev_data = String::new();

    loop {
        let chunk = response
            .chunk()
            .await
            .map_err(|e| transport_error(e, timeout.max(SSE_IDLE_TIMEOUT)))?;
        let Some(bytes) = chunk else {
            // Server closed the connection.
            break;
        };
        buf.extend_from_slice(&bytes);

        // Process complete lines from buf.
        while let Some(nl) = buf.iter().position(|&b| b == b'\n') {
            let line_bytes = &buf[..nl];
            // Strip trailing CR for CRLF line endings.
            let line_bytes = line_bytes.strip_suffix(b"\r").unwrap_or(line_bytes);
            let line = String::from_utf8_lossy(line_bytes).into_owned();
            buf.drain(..=nl);

            if line.is_empty() {
                // Empty line = dispatch event block.
                if !ev_data.is_empty() || !ev_type.is_empty() {
                    let display_type = if ev_type.is_empty() {
                        "message"
                    } else {
                        &ev_type
                    };
                    println!("{display_type}: {ev_data}");
                    if ev_type == "stream-end" {
                        return Ok(());
                    }
                    if ev_type == "stream-error" {
                        return Err(CliError::SseStreamError {
                            message: ev_data.clone(),
                        });
                    }
                }
                ev_id.clear();
                ev_type.clear();
                ev_data.clear();
            } else if line.starts_with(':') {
                // SSE comment (keepalive ping) — discard silently.
            } else {
                let (key, value) = line.find(':').map_or((line.as_str(), ""), |colon_idx| {
                    let (k, mut v) = line.split_at(colon_idx);
                    v = &v[1..];
                    if v.starts_with(' ') {
                        v = &v[1..];
                    }
                    (k, v)
                });
                match key {
                    "id" => {
                        ev_id = value.to_string();
                        let _ = &ev_id; // suppress unused warning; stored for protocol correctness
                    }
                    "event" => {
                        ev_type = value.to_string();
                    }
                    "data" => {
                        if !ev_data.is_empty() {
                            ev_data.push('\n');
                        }
                        ev_data.push_str(value);
                    }
                    _ => {}
                }
            }
        }
    }

    Ok(())
}

/// Issue drain then poll `GET /workers/{id}` until status reaches `Stopped`
/// or `wait_timeout_secs` elapses. Prints each poll result as it arrives.
pub async fn run_worker_drain_wait(
    cli: &Cli,
    worker_id: &str,
    wait_timeout_secs: u64,
) -> Result<(), CliError> {
    // Kick off the drain.
    let response = execute(cli).await?;
    let rendered = render_response(cli, &response)?;
    println!("{rendered}");

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(wait_timeout_secs);
    let poll_interval = std::time::Duration::from_secs(2);

    loop {
        tokio::time::sleep(poll_interval).await;

        let poll_cli = Cli {
            base_url: cli.base_url.clone(),
            token: cli.token.clone(),
            actor: cli.actor.clone(),
            request_id: cli.request_id.clone(),
            output: cli.output,
            http_timeout_secs: cli.http_timeout_secs,
            command: Commands::Worker {
                command: WorkerCommand::Get {
                    worker_id: worker_id.to_string(),
                },
            },
        };
        let worker_value = execute(&poll_cli).await?;
        let status = worker_value
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("Unknown")
            .to_string();

        let rendered = render_response(cli, &worker_value)?;
        println!("{rendered}");

        if status == "Stopped" {
            return Ok(());
        }

        if std::time::Instant::now() >= deadline {
            return Err(CliError::DrainWaitTimeout {
                worker_id: worker_id.to_string(),
                last_status: status,
            });
        }
    }
}

/// Return a client builder with a process crypto provider in place.
///
/// Reqwest 0.13 builds with `rustls-no-provider` and panics when no provider is
/// installed. This keeps `aws-lc-rs` out of the CLI build.
fn http_client_builder() -> reqwest::ClientBuilder {
    // An `Err` means that a provider is already installed, which is sufficient.
    let _ = rustls::crypto::ring::default_provider().install_default();
    reqwest::Client::builder()
}

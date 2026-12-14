//! A container start that survives a Docker request timeout (issue #2970).
//!
//! `testcontainers` gives each Docker request a fixed two-minute timeout. It
//! does not retry a request timeout. A slow daemon then fails the test. Issue
//! #2970 shows that failure in the coverage nightly: `CreateContainer` timed
//! out on an image that the job pulled before.
//!
//! Only a request timeout of the create call, or of the pull after a 404, gets
//! another attempt. The start and the readiness check run under the startup
//! timeout of 60 seconds, so a request timeout cannot occur there. Any other
//! error, such as no Docker host, fails at once, so a real fault stays visible.
//!
//! The daemon can finish a create after the client stops waiting. A retry can
//! then leave a container behind in the `Created` state. The CI runner is
//! temporary, so this is safe.

use std::future::Future;

use testcontainers::bollard::errors::Error as BollardError;
use testcontainers::core::error::{ClientError, TestcontainersError};

/// The maximum number of attempts for one container start.
pub const ATTEMPTS: usize = 3;

/// Returns true if `error` is a request timeout of a create or a pull.
pub const fn is_request_timeout(error: &TestcontainersError) -> bool {
    matches!(
        error,
        TestcontainersError::Client(
            ClientError::CreateContainer(BollardError::RequestTimeoutError)
                | ClientError::PullImage {
                    err: BollardError::RequestTimeoutError,
                    ..
                }
        )
    )
}

/// Runs `start` until it succeeds, up to `attempts` times.
///
/// Only an error that [`is_request_timeout`] accepts gets another attempt.
/// The function returns the last error. An `attempts` value of zero gives one
/// attempt.
pub async fn start_with_retry<T, F, Fut>(
    attempts: usize,
    mut start: F,
) -> Result<T, TestcontainersError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, TestcontainersError>>,
{
    let mut attempt = 1;
    loop {
        match start().await {
            Err(error) if attempt < attempts && is_request_timeout(&error) => {
                eprintln!("container start attempt {attempt}/{attempts} failed: {error}");
                attempt += 1;
            }
            outcome => return outcome,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    fn create_timeout() -> TestcontainersError {
        ClientError::CreateContainer(BollardError::RequestTimeoutError).into()
    }

    fn pull_timeout() -> TestcontainersError {
        ClientError::PullImage {
            descriptor: "postgres:16".to_owned(),
            err: BollardError::RequestTimeoutError,
        }
        .into()
    }

    fn no_host() -> TestcontainersError {
        ClientError::InvalidDockerHost("tcp://nowhere".to_owned()).into()
    }

    #[test]
    fn a_create_or_pull_timeout_is_a_request_timeout() {
        assert!(is_request_timeout(&create_timeout()));
        assert!(is_request_timeout(&pull_timeout()));
    }

    #[test]
    fn another_error_is_not_a_request_timeout() {
        assert!(!is_request_timeout(&no_host()));
        let refused = ClientError::CreateContainer(BollardError::DockerResponseServerError {
            status_code: 409,
            message: "conflict".to_owned(),
        });
        assert!(!is_request_timeout(&refused.into()));
        // The startup timeout covers the start call, so a start timeout is
        // not retried. A retry there would leak a started container.
        let start = ClientError::StartContainer(BollardError::RequestTimeoutError);
        assert!(!is_request_timeout(&start.into()));
        assert!(!is_request_timeout(&TestcontainersError::other(
            "not ready"
        )));
    }

    #[tokio::test]
    async fn a_request_timeout_gets_another_attempt() {
        let calls = Cell::new(0);
        let got = start_with_retry(ATTEMPTS, || {
            calls.set(calls.get() + 1);
            let first = calls.get() == 1;
            async move { if first { Err(create_timeout()) } else { Ok(7) } }
        })
        .await;
        assert_eq!(got.ok(), Some(7));
        assert_eq!(calls.get(), 2);
    }

    #[tokio::test]
    async fn another_error_fails_at_once() {
        let calls = Cell::new(0);
        let got: Result<(), _> = start_with_retry(ATTEMPTS, || {
            calls.set(calls.get() + 1);
            async { Err(no_host()) }
        })
        .await;
        assert!(matches!(
            got,
            Err(TestcontainersError::Client(ClientError::InvalidDockerHost(
                _
            )))
        ));
        assert_eq!(calls.get(), 1);
    }

    #[tokio::test]
    async fn a_timeout_then_another_error_stops_at_that_error() {
        let calls = Cell::new(0);
        let got: Result<(), _> = start_with_retry(ATTEMPTS, || {
            calls.set(calls.get() + 1);
            let first = calls.get() == 1;
            async move { Err(if first { create_timeout() } else { no_host() }) }
        })
        .await;
        assert!(matches!(
            got,
            Err(TestcontainersError::Client(ClientError::InvalidDockerHost(
                _
            )))
        ));
        assert_eq!(calls.get(), 2);
    }

    #[tokio::test]
    async fn the_attempts_stop_at_the_bound_and_return_the_last_error() {
        let calls = Cell::new(0);
        let got: Result<(), _> = start_with_retry(ATTEMPTS, || {
            calls.set(calls.get() + 1);
            let last = calls.get() == ATTEMPTS;
            async move {
                Err(if last {
                    pull_timeout()
                } else {
                    create_timeout()
                })
            }
        })
        .await;
        assert!(matches!(
            got,
            Err(TestcontainersError::Client(ClientError::PullImage { .. }))
        ));
        assert_eq!(calls.get(), ATTEMPTS);
    }

    #[tokio::test]
    async fn a_bound_of_zero_still_makes_one_attempt() {
        let calls = Cell::new(0);
        let got: Result<(), _> = start_with_retry(0, || {
            calls.set(calls.get() + 1);
            async { Err(create_timeout()) }
        })
        .await;
        assert!(got.is_err());
        assert_eq!(calls.get(), 1);
    }
}

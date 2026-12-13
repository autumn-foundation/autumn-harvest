//! A container start that survives a Docker request timeout (issue #2970).
//!
//! `testcontainers` gives each Docker request a fixed two-minute timeout and
//! retries nothing. A slow daemon then fails the whole suite. Issue #2970
//! shows that failure in the coverage nightly: `CreateContainer` timed out on
//! an image that the job had pulled before.
//!
//! Only a request timeout gets another attempt. Any other error, such as no
//! Docker host, fails at once, so a real fault stays visible.

use std::future::Future;

use testcontainers::bollard::errors::Error as BollardError;
use testcontainers::core::error::{ClientError, TestcontainersError};

/// The attempts for one container start.
pub const ATTEMPTS: usize = 3;

/// Tells if `error` is a Docker request timeout.
pub const fn is_transient(error: &TestcontainersError) -> bool {
    matches!(
        error,
        TestcontainersError::Client(
            ClientError::CreateContainer(BollardError::RequestTimeoutError)
                | ClientError::StartContainer(BollardError::RequestTimeoutError)
                | ClientError::InspectContainer(BollardError::RequestTimeoutError)
                | ClientError::PullImage {
                    err: BollardError::RequestTimeoutError,
                    ..
                }
        )
    )
}

/// Runs `start` until it succeeds, up to `attempts` times.
///
/// Only an error that [`is_transient`] accepts gets another attempt. The
/// function returns the last error. A bound of zero gives one attempt.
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
            Err(error) if attempt < attempts && is_transient(&error) => {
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

    fn timeout() -> TestcontainersError {
        ClientError::CreateContainer(BollardError::RequestTimeoutError).into()
    }

    fn no_host() -> TestcontainersError {
        ClientError::InvalidDockerHost("tcp://nowhere".to_owned()).into()
    }

    #[test]
    fn a_request_timeout_of_each_container_call_is_transient() {
        let calls = [
            ClientError::CreateContainer(BollardError::RequestTimeoutError),
            ClientError::StartContainer(BollardError::RequestTimeoutError),
            ClientError::InspectContainer(BollardError::RequestTimeoutError),
            ClientError::PullImage {
                descriptor: "postgres:16".to_owned(),
                err: BollardError::RequestTimeoutError,
            },
        ];
        for call in calls {
            let message = call.to_string();
            assert!(is_transient(&call.into()), "{message}");
        }
    }

    #[test]
    fn another_error_is_not_transient() {
        assert!(!is_transient(&no_host()));
        let refused = ClientError::CreateContainer(BollardError::DockerResponseServerError {
            status_code: 409,
            message: "conflict".to_owned(),
        });
        assert!(!is_transient(&refused.into()));
        assert!(!is_transient(&TestcontainersError::other("not ready")));
    }

    #[tokio::test]
    async fn a_request_timeout_gets_another_attempt() {
        let calls = Cell::new(0);
        let got = start_with_retry(ATTEMPTS, || {
            calls.set(calls.get() + 1);
            let first = calls.get() == 1;
            async move { if first { Err(timeout()) } else { Ok(7) } }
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
    async fn the_attempts_stop_at_the_bound_and_return_the_last_error() {
        let calls = Cell::new(0);
        let got: Result<(), _> = start_with_retry(ATTEMPTS, || {
            calls.set(calls.get() + 1);
            async { Err(timeout()) }
        })
        .await;
        assert!(got.as_ref().is_err_and(is_transient));
        assert_eq!(calls.get(), ATTEMPTS);
    }

    #[tokio::test]
    async fn one_attempt_is_the_least() {
        let calls = Cell::new(0);
        let got: Result<(), _> = start_with_retry(0, || {
            calls.set(calls.get() + 1);
            async { Err(timeout()) }
        })
        .await;
        assert!(got.is_err());
        assert_eq!(calls.get(), 1);
    }
}

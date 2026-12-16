//! The wave runner behind activity fan-out.

use crate::error::{HarvestError, HarvestResult};
use serde_json::Value;

/// The failure limit of one fan-out (issue #1986).
#[derive(Clone, Copy)]
pub(in crate::context) struct FailureLimit {
    pub(in crate::context) tolerated: usize,
    pub(in crate::context) total: usize,
}

/// Split a fan-out slot outcome into an item failure or an engine error.
///
/// `ActivityFailed` and `Timeout` are item failures. Every other error
/// aborts the fan-out, as in the collect-all helpers.
pub(in crate::context) fn classify_fan_out_slot(
    slot: HarvestResult<Value>,
) -> HarvestResult<Result<Value, String>> {
    match slot {
        Ok(v) => Ok(Ok(v)),
        Err(e @ (HarvestError::ActivityFailed { .. } | HarvestError::Timeout { .. })) => {
            Ok(Err(e.to_string()))
        }
        Err(e) => Err(e),
    }
}

/// Map one classified slot to a manifest item.
///
/// With the result writer, a recorded `StoredResult` becomes `Stored`. Any
/// other value goes through `decode`.
pub(in crate::context) fn fan_out_item<T>(
    slot: Result<Value, String>,
    writer: bool,
    decode: impl FnOnce(Value) -> HarvestResult<T>,
) -> HarvestResult<crate::fan_out::FanOutItem<T>> {
    use crate::fan_out::{FanOutItem, StoredResult};
    match slot {
        Err(error) => Ok(FanOutItem::Failed(error)),
        Ok(value) => StoredResult::from_recorded_value(&value)
            .filter(|_| writer)
            .map_or_else(
                || decode(value).map(FanOutItem::Value),
                |stored| Ok(FanOutItem::Stored(stored)),
            ),
    }
}

/// Join one fan-out wave and apply the failure limit (issue #1986).
///
/// Every wake polls every slot before it decides. `try_join_all` stops at
/// the first error and leaves later slots unpolled. Their recorded events
/// are then unconsumed, and a workflow that catches the error drifts (issue
/// #1791). An engine error still aborts at once, as in the collect-all
/// helpers.
pub(in crate::context) async fn join_fan_out_wave<F>(
    wave: Vec<F>,
    failures: &mut usize,
    limit: FailureLimit,
    results: &mut Vec<Result<Value, String>>,
) -> HarvestResult<()>
where
    F: std::future::Future<Output = HarvestResult<Result<Value, String>>>,
{
    use std::task::Poll;

    let mut slots: Vec<_> = wave
        .into_iter()
        .map(|f| Box::pin(futures::future::maybe_done(f)))
        .collect();
    let prior = *failures;
    let wave_failures = std::future::poll_fn(|cx| {
        let mut pending = false;
        let mut wave_failures = 0;
        for slot in &mut slots {
            if slot.as_mut().poll(cx).is_pending() {
                pending = true;
                continue;
            }
            match slot.as_mut().output_mut() {
                Some(Ok(Err(_))) => wave_failures += 1,
                Some(Err(_)) => {
                    if let Some(Err(error)) = slot.as_mut().take_output() {
                        return Poll::Ready(Err(error));
                    }
                }
                _ => {}
            }
        }
        if prior + wave_failures > limit.tolerated {
            Poll::Ready(Err(HarvestError::FanOutFailureThresholdExceeded {
                tolerated: limit.tolerated,
                total: limit.total,
            }))
        } else if pending {
            Poll::Pending
        } else {
            Poll::Ready(Ok(wave_failures))
        }
    })
    .await?;
    *failures = prior + wave_failures;
    for slot in &mut slots {
        if let Some(outcome) = slot.as_mut().take_output() {
            results.push(outcome?);
        }
    }
    Ok(())
}

//! Activity fan-out.

use crate::context::WorkflowContext;
use crate::context::activity::{
    FailureLimit, classify_fan_out_slot, fan_out_item, join_fan_out_wave,
};
use crate::context::activity_input::ActivityInput;
use crate::context::command::{LoserCancelReason, WorkflowCommand};
use crate::error::{HarvestError, HarvestResult, PayloadKind};
use crate::replay::HistoryMatch;
use serde_json::Value;

impl WorkflowContext {
    // ── Fan-out / parallel activities (issue #359) ───────────────────────────

    /// Generate the next fan-out sequence number for marker naming.
    ///
    /// **Numbers are never given back, even if the call that allocated one
    /// fails before it records a marker.** Examples: a fresh dispatch's
    /// payload-cap validation fails, or the workflow catches a fan-out
    /// error and runs another fan-out.
    ///
    /// An earlier revision released and reused the number in that case. Then
    /// a *different*, unrelated fan-out call site inherited the failed call's
    /// number. On replay the failed call's `peek_fan_out_count` could match
    /// the *other* call's marker and count. In the collect-all-error case it
    /// could even match its recorded children. That **silent misattribution**
    /// is strictly worse than the plain "expected `fan_out:N`, got `fan_out:M`"
    /// divergence that burning the number produces.
    ///
    /// A caught-and-continued fan-out failure that does not replay cleanly is
    /// an accepted, narrower limitation. A numbering trick must not hide it.
    /// Issue #952 fixed the *uncaught* half. A cycle that fails on a
    /// config-dependent check now replays cleanly. Its trailing terminal
    /// `WorkflowFailed` is transparent to in-progress matches. See
    /// `replayer_tests::early_config_dependent_failure_replays_cleanly`.
    /// A failure the workflow **catches** and continues past leaves no
    /// terminal event and no history footprint at all. So replay still
    /// re-decides it against live configuration, and #952 defers that case
    /// explicitly.
    pub(super) fn next_fan_out_seq(&self) -> u32 {
        let mut seq = self.fan_out_seq.lock().expect("fan_out_seq lock poisoned");
        *seq += 1;
        *seq
    }

    /// Check an activity fan-out against history, then record its marker.
    ///
    /// A fresh dispatch first checks every input against the depth cap
    /// (issue #2224). A deep input then fails the whole fan-out before the
    /// marker or any earlier activity is queued.
    fn check_activity_fan_out(
        &self,
        seq: u32,
        activities: &[(String, Value, String)],
    ) -> HarvestResult<bool> {
        let count = activities.len();
        let fresh_dispatch = self.peek_fan_out_count(seq, count)?;
        if fresh_dispatch {
            self.check_activity_fan_out_depth(activities)?;
            self.record_fan_out_marker(seq, count);
        }
        Ok(fresh_dispatch)
    }

    /// Check every input of a fresh activity fan-out against the depth cap
    /// (issue #2224). The caller records no marker before this check passes.
    fn check_activity_fan_out_depth(
        &self,
        activities: &[(String, Value, String)],
    ) -> HarvestResult<()> {
        for (name, input, _) in activities {
            self.check_payload_depth(PayloadKind::ActivityInput, Some(name), input)?;
        }
        Ok(())
    }

    /// Check the fan-out count against event history **without** pushing the
    /// `RecordMarker` command on a fresh dispatch.
    ///
    /// A caller can run more validation after this check. An example is the
    /// payload-cap pre-check of a fan-out. The check runs between "this is a
    /// fresh dispatch" and the commit of the `fan_out:{n}` marker.
    ///
    /// A validation failure in between then leaves no marker without a
    /// dispatch attempt. Such a marker is a hazard. A terminal execution whose
    /// history holds a `fan_out:{n}` marker but no children would replay by
    /// matching the marker (`fresh_dispatch == false`). It would then diverge
    /// when it tries to re-derive a `ChildWorkflowStarted` that was never
    /// recorded.
    pub(super) fn peek_fan_out_count(&self, seq: u32, count: usize) -> HarvestResult<bool> {
        let marker_result = self.match_history(|m| m.match_fan_out_marker(seq, count));
        match marker_result {
            HistoryMatch::NoMatch => Ok(true),
            HistoryMatch::Matched { .. } => Ok(false),
            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!(
                    "fan_out #{seq}: history has {expected} but current code supplies {actual} — \
                         the input collection changed size between deploy and replay; \
                         use ctx.version() to guard this fan-out if the size change is intentional"
                ),
                event_index,
                Some(expected),
                Some(actual),
            )),
            _ => unreachable!("match_fan_out_marker only returns Matched, NoMatch, or Diverged"),
        }
    }

    /// Push the `RecordMarker { name: "fan_out:{n}" }` command. Only called
    /// on a fresh dispatch (`peek_fan_out_count` returned `true`), and only
    /// once the caller has confirmed the whole group can actually be
    /// attempted (see [`peek_fan_out_count`](Self::peek_fan_out_count)).
    pub(super) fn record_fan_out_marker(&self, seq: u32, count: usize) {
        self.push_command(WorkflowCommand::RecordMarker {
            name: format!("fan_out:{seq}"),
            details: Value::from(count as u64),
        });
    }

    /// The writer mode of a fan-out, as history records it (issue #1986).
    ///
    /// A fresh dispatch with the writer records `fan_out_writer:{seq}` right
    /// after the `fan_out:{seq}` marker. Replay reads the mode from history,
    /// not from the current options. A deploy can change the option for an
    /// in-flight run. Replay then still reads each recorded item as recorded.
    fn fan_out_writer_mode(&self, seq: u32, fresh: bool, wanted: bool) -> bool {
        let name = format!("fan_out_writer:{seq}");
        if fresh {
            if wanted {
                self.push_command(WorkflowCommand::RecordMarker {
                    name,
                    details: Value::from(1u64),
                });
            }
            return wanted;
        }
        matches!(
            self.match_history(|m| m.match_u64_marker(&name, 1)),
            HistoryMatch::Matched { .. }
        )
    }

    /// Record or verify the stop marker of a fan-out (issue #1986).
    ///
    /// A fan-out that stops on its failure tolerance records how many slots
    /// it dispatched. Replay reads the count ahead of the slots, through
    /// `peek_u64_marker_ahead`, so the recorded prefix never takes an
    /// activity that the workflow scheduled after the stop.
    fn record_fan_out_stop(&self, name: &str, dispatched: usize) -> HarvestResult<()> {
        let dispatched = dispatched as u64;
        match self.match_history(|m| m.match_u64_marker(name, dispatched)) {
            HistoryMatch::NoMatch => {
                self.push_command(WorkflowCommand::RecordMarker {
                    name: name.to_string(),
                    details: Value::from(dispatched),
                });
                Ok(())
            }
            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!(
                    "{name}: the fan-out stopped with {expected} but history has {actual}; \
                     use ctx.version() to guard a tolerance change for in-flight runs"
                ),
                event_index,
                Some(expected),
                Some(actual),
            )),
            _ => Ok(()),
        }
    }

    /// Record or verify a condition-skip decision for a DAG node in event history.
    ///
    /// Called by the unified-DAG dispatch loop when a node's condition predicate
    /// returns `false`.  On **live execution** (past end of history) it pushes a
    /// `RecordMarker` command so future replays know the branch decision.  On
    /// **replay** it matches the existing `MarkerRecorded` event. Another event
    /// at the cursor means the condition changed its value since the first run.
    /// That returns a `NonDeterministic` error.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::NonDeterministic`] when the recorded history
    /// diverges from the current code. Either the condition predicate is not a
    /// pure function of upstream outputs, or a code change altered the branch
    /// decision for an in-flight execution.
    pub fn dag_skip_marker(
        &self,
        task_index: usize,
        activity_name: &str,
        upstreams: &[usize],
    ) -> HarvestResult<()> {
        let marker_name = format!("dag_skip:{task_index}");
        let match_result =
            self.match_history(|m| m.match_named_marker(&marker_name, activity_name, upstreams));
        match match_result {
            HistoryMatch::NoMatch => {
                self.push_command(WorkflowCommand::RecordMarker {
                    name: marker_name,
                    details: serde_json::json!({
                        "task": activity_name,
                        "reason": "condition_false",
                        "upstreams": upstreams,
                    }),
                });
                Ok(())
            }
            HistoryMatch::Matched { .. } => Ok(()),
            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!(
                    "dag condition skip for task {task_index} ({activity_name}) diverged from \
                     history — the condition predicate must be a pure function of upstream outputs \
                     and must not change across deploys for in-flight executions; \
                     use ctx.version() to guard branch changes: \
                     expected {expected}, got {actual}"
                ),
                event_index,
                Some(expected),
                Some(actual),
            )),
            _ => unreachable!("match_named_marker only returns Matched, NoMatch, or Diverged"),
        }
    }

    /// Execute N activities **in parallel** (fail-fast variant).
    ///
    /// Dispatches every `(name, input, queue)` tuple concurrently and returns
    /// a `Vec` of outputs in the **same order as the input slice**, regardless
    /// of completion order.  Returns on the **first** activity failure. History
    /// still records all sibling activities, and replay restores their results.
    /// The workflow function receives only the first error.
    ///
    /// # Replay safety
    ///
    /// A `MarkerRecorded { name: "fan_out:{n}", details: <count> }` event is
    /// appended immediately before the activity events on the first live run.
    /// Replay verifies the count. If the input collection grew or shrank since
    /// the original run, [`HarvestError::NonDeterministic`] is returned before
    /// any activity is dispatched.
    ///
    /// Derive the input collection **only** from already-recorded state:
    /// workflow input, prior activity outputs, signals. Never use
    /// non-deterministic sources such as the system clock or a random number.
    ///
    /// # Cancellation
    ///
    /// Checks `is_cancelled()` before dispatching.  Returns
    /// [`HarvestError::Cancelled`] immediately when the workflow has been
    /// cancelled.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NonDeterministic`] if `activities.len()` differs
    ///   from the count recorded in history.
    /// - [`HarvestError::Cancelled`] if the workflow was cancelled.
    /// - [`HarvestError::ActivityFailed`] (or other activity error) on the
    ///   first failure in the group.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn execute_activity_fan_out_raw(
        &self,
        activities: Vec<(String, Value, String)>,
    ) -> HarvestResult<Vec<Value>> {
        self.fan_out_raw_impl(activities, None, None).await
    }

    async fn fan_out_raw_impl(
        &self,
        activities: Vec<(String, Value, String)>,
        retry: Option<crate::policy::RetryPolicy>,
        timeout: Option<std::time::Duration>,
    ) -> HarvestResult<Vec<Value>> {
        self.check_cancellation()?;

        let seq = self.next_fan_out_seq();
        let _fresh_dispatch = self.check_activity_fan_out(seq, &activities)?;

        if activities.is_empty() {
            return Ok(Vec::new());
        }

        let futures: Vec<_> = activities
            .into_iter()
            .map(|(name, input, queue)| {
                let retry = retry.clone();
                async move {
                    self.execute_activity_raw_with_opts(&name, input, &queue, retry, timeout)
                        .await
                }
            })
            .collect();

        futures::future::try_join_all(futures).await
    }

    /// Execute N activities **in parallel** (collect-all variant).
    ///
    /// Dispatches every `(name, input, queue)` tuple concurrently and returns
    /// a `Vec<Result<Value, String>>` in the **same order as the input slice**.
    /// Unlike [`execute_activity_fan_out_raw`](Self::execute_activity_fan_out_raw),
    /// **all** activities run to completion regardless of failures. The
    /// returned `Err` variants capture per-slot errors, and the fan-out does
    /// not abort early.
    ///
    /// # Replay safety
    ///
    /// Same count-marker semantics as the fail-fast variant.
    ///
    /// # Cancellation
    ///
    /// Checks `is_cancelled()` before dispatching.  Returns
    /// `Err(HarvestError::Cancelled)` immediately when the workflow has been
    /// cancelled.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NonDeterministic`] if `activities.len()` differs
    ///   from the count recorded in history.
    /// - [`HarvestError::Cancelled`] if the workflow was cancelled.
    ///
    /// Individual per-slot failures are returned as `Err(String)` inside the
    /// `Vec`; the outer `Result` only fails for engine-level errors.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn execute_activity_fan_out_collect_raw(
        &self,
        activities: Vec<(String, Value, String)>,
    ) -> HarvestResult<Vec<Result<Value, String>>> {
        self.fan_out_collect_raw_impl(activities, None, None).await
    }

    async fn fan_out_collect_raw_impl(
        &self,
        activities: Vec<(String, Value, String)>,
        retry: Option<crate::policy::RetryPolicy>,
        timeout: Option<std::time::Duration>,
    ) -> HarvestResult<Vec<Result<Value, String>>> {
        self.check_cancellation()?;

        let seq = self.next_fan_out_seq();
        let _fresh_dispatch = self.check_activity_fan_out(seq, &activities)?;

        if activities.is_empty() {
            return Ok(Vec::new());
        }

        let futures: Vec<_> = activities
            .into_iter()
            .map(|(name, input, queue)| {
                let retry = retry.clone();
                async move {
                    classify_fan_out_slot(
                        self.execute_activity_raw_with_opts(&name, input, &queue, retry, timeout)
                            .await,
                    )
                }
            })
            .collect();

        futures::future::try_join_all(futures).await
    }

    /// Typed fail-fast fan-out: run the same activity for every input in
    /// `inputs` in parallel and return the outputs in input order.
    ///
    /// All slots share the same `ActivityInfo` (name, queue, retry defaults).
    /// Use [`execute_activity_fan_out_raw`](Self::execute_activity_fan_out_raw)
    /// for heterogeneous activity names.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if any input cannot be
    /// serialized.  Propagates all errors from
    /// [`execute_activity_fan_out_raw`](Self::execute_activity_fan_out_raw).
    pub async fn execute_activity_fan_out<I, O>(
        &self,
        info: &crate::info::ActivityInfo,
        inputs: Vec<I>,
    ) -> HarvestResult<Vec<O>>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        if info.is_local {
            return Err(HarvestError::Config(format!(
                "activity '{}' is marked local = true; fan-out requires remote activities",
                info.name
            )));
        }
        let queue = info.default_queue.unwrap_or("default").to_string();
        let activities = inputs
            .into_iter()
            .map(|i| {
                let json_input = serde_json::to_value(i)?;
                Ok((info.name.to_string(), json_input, queue.clone()))
            })
            .collect::<Result<Vec<_>, serde_json::Error>>()?;

        let (retry, start_to_close) = self.activity_call_defaults(info);
        let raw_results = self
            .fan_out_raw_impl(activities, retry, start_to_close)
            .await?;
        raw_results
            .into_iter()
            .map(|v| serde_json::from_value(v).map_err(HarvestError::Serialization))
            .collect()
    }

    /// Typed collect-all fan-out: run the same activity for every input in
    /// `inputs` in parallel and return per-slot `Result<O, String>` in input order.
    ///
    /// All slots share the same `ActivityInfo`.  Use
    /// [`execute_activity_fan_out_collect_raw`](Self::execute_activity_fan_out_collect_raw)
    /// for heterogeneous activity names.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if any input cannot be
    /// serialized.  Propagates engine-level errors from
    /// [`execute_activity_fan_out_collect_raw`](Self::execute_activity_fan_out_collect_raw).
    pub async fn execute_activity_fan_out_collect<I, O>(
        &self,
        info: &crate::info::ActivityInfo,
        inputs: Vec<I>,
    ) -> HarvestResult<Vec<Result<O, String>>>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        if info.is_local {
            return Err(HarvestError::Config(format!(
                "activity '{}' is marked local = true; fan-out requires remote activities",
                info.name
            )));
        }
        let queue = info.default_queue.unwrap_or("default").to_string();
        let activities = inputs
            .into_iter()
            .map(|i| {
                let json_input = serde_json::to_value(i)?;
                Ok((info.name.to_string(), json_input, queue.clone()))
            })
            .collect::<Result<Vec<_>, serde_json::Error>>()?;

        let (retry, start_to_close) = self.activity_call_defaults(info);
        let raw_results = self
            .fan_out_collect_raw_impl(activities, retry, start_to_close)
            .await?;
        let typed: Vec<Result<O, String>> = raw_results
            .into_iter()
            .map(|slot| match slot {
                Ok(v) => serde_json::from_value::<O>(v)
                    .map(Ok)
                    .map_err(HarvestError::Serialization),
                Err(e) => Ok(Err(e)),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(typed)
    }

    // ── Bounded / windowed activity fan-out (issue #750) ─────────────────

    /// Execute N activities in parallel with a bounded number **in flight at a
    /// time** (fail-fast variant).
    ///
    /// This is the durable, replay-safe equivalent of
    /// [`futures::stream::StreamExt::buffer_unordered`]. All `N` inputs are
    /// processed. At most `max_in_flight` of *this call's* activities are
    /// scheduled-but-not-completed at once. Results return in **input order**.
    /// Apart from the backpressure, it is identical to
    /// [`execute_activity_fan_out_raw`](Self::execute_activity_fan_out_raw).
    ///
    /// # Window semantics
    ///
    /// The window is a **live-dispatch scheduling** concern only — it never
    /// appears in recorded history. `max_in_flight == 0` (or `< 1`) is clamped
    /// **up to 1** (a defined, documented outcome — never a panic, hang, or
    /// silent no-op). `max_in_flight >= N` produces behavior and history
    /// **identical** to the unbounded
    /// [`execute_activity_fan_out_raw`](Self::execute_activity_fan_out_raw).
    ///
    /// Inputs are processed in **input order** in successive waves of at most
    /// `max_in_flight`. So history records the `ActivityScheduled` events in
    /// input order `0..N`. That makes replay **window-independent**. The same
    /// recorded history replays *and resumes* to identical results under any
    /// configured window, **larger or smaller** than the one that recorded it.
    ///
    /// This holds because a windowed call runs in **two phases**. First it
    /// *resumes* the already-scheduled input-order prefix as one homogeneous
    /// batch. Every prefix slot is in history, so each resolves to `Matched`
    /// or emits only `WaitForActivity`, never `ScheduleActivity`. Only after
    /// that prefix resolves does it dispatch the fresh remainder in `W`-sized
    /// waves.
    ///
    /// So a mid-flight window **increase** cannot regroup an in-flight slot
    /// with fresh slots into a mixed `[WaitForActivity + ScheduleActivity]`
    /// suspension batch. Issue #950 made that batch persistable, so it is no
    /// longer a terminal failure. The two-phase resume stays because it keeps
    /// the recorded command order independent of the configured window.
    ///
    /// On a window **decrease**, already-scheduled work drains during the
    /// resume phase before the smaller window governs dispatch. That work is
    /// bounded by the old, larger window. So peak in-flight can briefly exceed
    /// the lowered window. That is correct: the window bounds *new* dispatch,
    /// never work already in flight.
    ///
    /// Fail-fast: the **first** activity failure aborts the call, and later
    /// waves are **never dispatched**. This backpressure semantic is
    /// deliberate. A bounded fail-fast may process fewer items than the
    /// unbounded path.
    ///
    /// # Replay safety
    ///
    /// Records the **same** `MarkerRecorded { name: "fan_out:{n}", details: N }`
    /// event and per-input activity events as the unbounded path — the window
    /// `W` is **never** recorded. The recorded count is `N`; a mismatch between
    /// recorded `N` and current-code `N` still surfaces
    /// [`HarvestError::NonDeterministic`], exactly as the unbounded path does.
    ///
    /// # Cancellation
    ///
    /// `is_cancelled()` is checked up front and again at the start of every
    /// drive cycle (before dispatching any further wave). Returns
    /// [`HarvestError::Cancelled`] when the workflow has been cancelled.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NonDeterministic`] if `activities.len()` differs from
    ///   the count recorded in history.
    /// - [`HarvestError::Cancelled`] if the workflow was cancelled.
    /// - [`HarvestError::ActivityFailed`] (or other activity error) on the
    ///   first failure in the group.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn execute_activity_fan_out_raw_windowed(
        &self,
        activities: Vec<(String, Value, String)>,
        max_in_flight: usize,
    ) -> HarvestResult<Vec<Value>> {
        self.fan_out_raw_windowed_impl(activities, max_in_flight, None, None)
            .await
    }

    async fn fan_out_raw_windowed_impl(
        &self,
        activities: Vec<(String, Value, String)>,
        max_in_flight: usize,
        retry: Option<crate::policy::RetryPolicy>,
        timeout: Option<std::time::Duration>,
    ) -> HarvestResult<Vec<Value>> {
        self.check_cancellation()?;

        let seq = self.next_fan_out_seq();
        let count = activities.len();
        let _fresh_dispatch = self.check_activity_fan_out(seq, &activities)?;

        if activities.is_empty() {
            return Ok(Vec::new());
        }

        // `max_in_flight == 0` (or `< 1`) clamps up to 1 — never a panic, hang,
        // or silent no-op. The window is a live-dispatch concern only and is
        // never recorded in history.
        let window = max_in_flight.max(1);

        // Number of this fan-out's slots ALREADY scheduled in recorded history.
        // They form a contiguous input-order prefix `[0..scheduled_prefix)`.
        // The fan-out dispatches strictly in input order, and the count marker
        // was just consumed, so the cursor sits on slot 0. `count` caps the
        // read. So after a fully-completed fan-out, a later, unrelated activity
        // cannot inflate the prefix.
        let scheduled_prefix = self.match_history(|m| m.count_pending_scheduled_activities(count));

        let mut activities = activities;
        let mut results = Vec::with_capacity(count);

        // ── Phase 1: RESUME the already-scheduled prefix as ONE homogeneous
        // batch. Every slot in `[0..scheduled_prefix)` is in history, so each
        // future resolves to `Matched` (pushes nothing) or `ActivityInProgress`
        // (pushes only `WaitForActivity`), never `ScheduleActivity`. So a
        // mid-flight window CHANGE cannot regroup an in-flight slot with fresh
        // slots into a mixed `[WaitForActivity + ScheduleActivity]` suspension
        // batch (issue #750). Issue #950 made that batch persistable. The split
        // keeps the recorded command order independent of the window. If any
        // prefix slot is still in flight, the `try_join_all` below stays pending.
        // Phase 2 is then not reached this cycle, and no fresh dispatch mixes
        // with the resume.
        if scheduled_prefix > 0 {
            self.check_cancellation()?;
            let prefix_futs = activities
                .drain(..scheduled_prefix)
                .map(|(name, input, queue)| {
                    let retry = retry.clone();
                    async move {
                        self.execute_activity_raw_with_opts(&name, input, &queue, retry, timeout)
                            .await
                    }
                });
            let prefix_results = futures::future::try_join_all(prefix_futs).await?;
            results.extend(prefix_results);
        }

        // ── Phase 2: DISPATCH the fresh remainder `[scheduled_prefix..count)` in
        // `window`-sized waves. Every wave here is all-`ScheduleActivity` (fresh,
        // never in history yet), so it is homogeneous by construction.
        while !activities.is_empty() {
            // Cancellation is honored at the start of every drive cycle, before
            // dispatching any further wave.
            self.check_cancellation()?;
            let take = window.min(activities.len());
            let wave_futs = activities.drain(..take).map(|(name, input, queue)| {
                let retry = retry.clone();
                async move {
                    self.execute_activity_raw_with_opts(&name, input, &queue, retry, timeout)
                        .await
                }
            });
            // Fail-fast: the first activity failure aborts the call and later
            // waves are never dispatched.
            let wave_results = futures::future::try_join_all(wave_futs).await?;
            results.extend(wave_results);
        }
        Ok(results)
    }

    /// Execute N activities in parallel with a bounded number **in flight at a
    /// time** (collect-all variant).
    ///
    /// Like
    /// [`execute_activity_fan_out_raw_windowed`](Self::execute_activity_fan_out_raw_windowed)
    /// but **all** `N` inputs run to completion regardless of per-slot failures.
    /// The returned `Err` variants capture per-slot errors, and the fan-out
    /// does not abort early. So every wave is dispatched.
    ///
    /// See
    /// [`execute_activity_fan_out_raw_windowed`](Self::execute_activity_fan_out_raw_windowed)
    /// for the window semantics, replay-safety, and `max_in_flight == 0` clamp.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NonDeterministic`] if `activities.len()` differs from
    ///   the count recorded in history.
    /// - [`HarvestError::Cancelled`] if the workflow was cancelled.
    ///
    /// Individual per-slot failures are returned as `Err(String)` inside the
    /// `Vec`; the outer `Result` only fails for engine-level errors.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn execute_activity_fan_out_collect_raw_windowed(
        &self,
        activities: Vec<(String, Value, String)>,
        max_in_flight: usize,
    ) -> HarvestResult<Vec<Result<Value, String>>> {
        self.fan_out_collect_raw_windowed_impl(activities, max_in_flight, None, None)
            .await
    }

    async fn fan_out_collect_raw_windowed_impl(
        &self,
        activities: Vec<(String, Value, String)>,
        max_in_flight: usize,
        retry: Option<crate::policy::RetryPolicy>,
        timeout: Option<std::time::Duration>,
    ) -> HarvestResult<Vec<Result<Value, String>>> {
        self.check_cancellation()?;

        let seq = self.next_fan_out_seq();
        let count = activities.len();
        let _fresh_dispatch = self.check_activity_fan_out(seq, &activities)?;

        if activities.is_empty() {
            return Ok(Vec::new());
        }

        // See `fan_out_raw_windowed_impl` for the `max_in_flight == 0` clamp and
        // the two-phase resume-then-dispatch structure.
        let window = max_in_flight.max(1);

        // Already-scheduled input-order prefix (see `fan_out_raw_windowed_impl`).
        let scheduled_prefix = self.match_history(|m| m.count_pending_scheduled_activities(count));

        // Per-slot classification shared by both phases: engine errors abort the
        // fan-out (`Err`); an activity failure/timeout is captured in the slot
        // (`Ok(Err(..))`) so `try_join_all` never short-circuits.
        let classify = classify_fan_out_slot;

        let mut activities = activities;
        let mut results = Vec::with_capacity(count);

        // ── Phase 1: RESUME the already-scheduled prefix as ONE homogeneous
        // batch. `fan_out_raw_windowed_impl` explains how this keeps a
        // mid-flight window change from forming a mixed suspension batch.
        if scheduled_prefix > 0 {
            self.check_cancellation()?;
            let prefix_futs = activities
                .drain(..scheduled_prefix)
                .map(|(name, input, queue)| {
                    let retry = retry.clone();
                    async move {
                        classify(
                            self.execute_activity_raw_with_opts(
                                &name, input, &queue, retry, timeout,
                            )
                            .await,
                        )
                    }
                });
            let prefix_results = futures::future::try_join_all(prefix_futs).await?;
            results.extend(prefix_results);
        }

        // ── Phase 2: DISPATCH the fresh remainder in `window`-sized waves.
        // Per-slot failures are `Ok(Err(..))`, so `try_join_all` does not
        // short-circuit — every wave is dispatched and all N inputs are
        // processed. Only an engine-level error aborts the fan-out.
        while !activities.is_empty() {
            // Cancellation is honored at the start of every drive cycle, before
            // dispatching any further wave.
            self.check_cancellation()?;
            let take = window.min(activities.len());
            let wave_futs = activities.drain(..take).map(|(name, input, queue)| {
                let retry = retry.clone();
                async move {
                    classify(
                        self.execute_activity_raw_with_opts(&name, input, &queue, retry, timeout)
                            .await,
                    )
                }
            });
            let wave_results = futures::future::try_join_all(wave_futs).await?;
            results.extend(wave_results);
        }
        Ok(results)
    }

    /// Typed bounded fail-fast fan-out of one activity over `inputs`.
    ///
    /// At most `max_in_flight` run at a time. Outputs return in input order.
    ///
    /// Typed sibling of
    /// [`execute_activity_fan_out_raw_windowed`](Self::execute_activity_fan_out_raw_windowed);
    /// all slots share the same `ActivityInfo` (name, queue, retry defaults).
    /// See it for window semantics, the `max_in_flight == 0` clamp, and replay
    /// safety.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if any input cannot be
    /// serialized. Propagates all errors from
    /// [`execute_activity_fan_out_raw_windowed`](Self::execute_activity_fan_out_raw_windowed).
    pub async fn execute_activity_fan_out_windowed<I, O>(
        &self,
        info: &crate::info::ActivityInfo,
        inputs: Vec<I>,
        max_in_flight: usize,
    ) -> HarvestResult<Vec<O>>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        if info.is_local {
            return Err(HarvestError::Config(format!(
                "activity '{}' is marked local = true; fan-out requires remote activities",
                info.name
            )));
        }
        let queue = info.default_queue.unwrap_or("default").to_string();
        let activities = inputs
            .into_iter()
            .map(|i| {
                let json_input = serde_json::to_value(i)?;
                Ok((info.name.to_string(), json_input, queue.clone()))
            })
            .collect::<Result<Vec<_>, serde_json::Error>>()?;

        let (retry, start_to_close) = self.activity_call_defaults(info);
        let raw_results = self
            .fan_out_raw_windowed_impl(activities, max_in_flight, retry, start_to_close)
            .await?;
        raw_results
            .into_iter()
            .map(|v| serde_json::from_value(v).map_err(HarvestError::Serialization))
            .collect()
    }

    /// Typed bounded collect-all fan-out of one activity over `inputs`.
    ///
    /// At most `max_in_flight` run at a time. Per-slot `Result<O, String>`
    /// values return in input order.
    ///
    /// Typed sibling of
    /// [`execute_activity_fan_out_collect_raw_windowed`](Self::execute_activity_fan_out_collect_raw_windowed);
    /// all slots share the same `ActivityInfo`. See it for window semantics, the
    /// `max_in_flight == 0` clamp, and replay safety.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if any input cannot be
    /// serialized. Propagates engine-level errors from
    /// [`execute_activity_fan_out_collect_raw_windowed`](Self::execute_activity_fan_out_collect_raw_windowed).
    pub async fn execute_activity_fan_out_collect_windowed<I, O>(
        &self,
        info: &crate::info::ActivityInfo,
        inputs: Vec<I>,
        max_in_flight: usize,
    ) -> HarvestResult<Vec<Result<O, String>>>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        if info.is_local {
            return Err(HarvestError::Config(format!(
                "activity '{}' is marked local = true; fan-out requires remote activities",
                info.name
            )));
        }
        let queue = info.default_queue.unwrap_or("default").to_string();
        let activities = inputs
            .into_iter()
            .map(|i| {
                let json_input = serde_json::to_value(i)?;
                Ok((info.name.to_string(), json_input, queue.clone()))
            })
            .collect::<Result<Vec<_>, serde_json::Error>>()?;

        let (retry, start_to_close) = self.activity_call_defaults(info);
        let raw_results = self
            .fan_out_collect_raw_windowed_impl(activities, max_in_flight, retry, start_to_close)
            .await?;
        let typed: Vec<Result<O, String>> = raw_results
            .into_iter()
            .map(|slot| match slot {
                Ok(v) => serde_json::from_value::<O>(v)
                    .map(Ok)
                    .map_err(HarvestError::Serialization),
                Err(e) => Ok(Err(e)),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(typed)
    }

    // ── Fan-out with options (issue #1986) ───────────────────────────────

    /// Execute N activities in parallel with [`FanOutOptions`].
    ///
    /// [`FanOutOptions`]: crate::fan_out::FanOutOptions
    ///
    /// The options add three things to the collect-all fan-out:
    ///
    /// - **Window.** `max_in_flight` limits the items in flight, as
    ///   [`execute_activity_fan_out_collect_raw_windowed`](Self::execute_activity_fan_out_collect_raw_windowed)
    ///   does. A value of 0 counts as 1.
    /// - **Failure tolerance.** The fan-out completes when at most N items
    ///   fail. It fails with
    ///   [`HarvestError::FanOutFailureThresholdExceeded`] when more fail. A
    ///   windowed fan-out then dispatches no further wave. The stop cancels
    ///   the activities still in flight, as `ctx.race()` cancels its losers.
    /// - **Result writer.** The worker writes each result through the
    ///   `PayloadStore`. History records a small
    ///   [`StoredResult`](crate::fan_out::StoredResult) for the item, not the
    ///   value. Its size does not depend on the result. An activity worker
    ///   without a store records the value inline.
    ///
    /// The returned [`FanOutResults`](crate::fan_out::FanOutResults) is the
    /// manifest. It holds one item per input, in input order.
    ///
    /// # Replay safety
    ///
    /// The fan-out records the same `fan_out:{n}` marker as the other
    /// helpers. History records neither the window nor the tolerance.
    ///
    /// Each wave polls every slot before it counts the failures. So the
    /// fan-out consumes every recorded slot of the wave, and a workflow can
    /// catch the threshold error and go on (issue #1791). Failures only
    /// accumulate, so a replay that sees more results makes the same decision.
    ///
    /// A fan-out that stops records a `fan_out_stop:{n}` marker with the
    /// number of slots it dispatched. Replay reads it ahead, so the fan-out
    /// never takes an activity that the workflow scheduled after the stop. The
    /// stop also consumes the start events of its slots that still run, and
    /// removes their waits. Change a tolerance for in-flight runs behind
    /// `ctx.version()`. History records the writer mode, so a change to it
    /// needs no guard.
    ///
    /// Do not run a windowed fan-out in a `join!` with other activity
    /// dispatch. On resume, it treats the recorded schedules after it as its
    /// own. The `_windowed` helpers have the same limit (issue #750).
    ///
    /// # Errors
    ///
    /// - [`HarvestError::FanOutFailureThresholdExceeded`] when more items
    ///   fail than the tolerance allows. Only `ActivityFailed` and `Timeout`
    ///   count as item failures.
    /// - [`HarvestError::Config`] on a fresh dispatch with the result writer
    ///   and no `PayloadStore`. The check does not run on replay.
    /// - [`HarvestError::NonDeterministic`] if `activities.len()` differs
    ///   from the recorded count.
    /// - [`HarvestError::Cancelled`] if the workflow was cancelled.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn execute_activity_fan_out_raw_with(
        &self,
        activities: Vec<(String, Value, String)>,
        options: &crate::fan_out::FanOutOptions,
    ) -> HarvestResult<crate::fan_out::FanOutResults<Value>> {
        let (slots, tolerated, writer) = self
            .fan_out_with_impl(activities, options, None, None)
            .await?;
        let items = slots
            .into_iter()
            .map(|slot| fan_out_item(slot, writer, Ok))
            .collect::<HarvestResult<Vec<_>>>()?;
        Ok(crate::fan_out::FanOutResults::new(items, tolerated))
    }

    /// Typed sibling of
    /// [`execute_activity_fan_out_raw_with`](Self::execute_activity_fan_out_raw_with).
    ///
    /// All slots share the same `ActivityInfo`. An inline value decodes to
    /// `O`. A stored result stays a reference.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] for a local activity, and
    /// [`HarvestError::Serialization`] if an input does not serialize or an
    /// inline value does not decode. Propagates the errors of
    /// [`execute_activity_fan_out_raw_with`](Self::execute_activity_fan_out_raw_with).
    pub async fn execute_activity_fan_out_with<I, O>(
        &self,
        info: &crate::info::ActivityInfo,
        inputs: Vec<I>,
        options: &crate::fan_out::FanOutOptions,
    ) -> HarvestResult<crate::fan_out::FanOutResults<O>>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        if info.is_local {
            return Err(HarvestError::Config(format!(
                "activity '{}' is marked local = true; fan-out requires remote activities",
                info.name
            )));
        }
        let queue = info.default_queue.unwrap_or("default").to_string();
        let activities = inputs
            .into_iter()
            .map(|i| {
                let json_input = serde_json::to_value(i)?;
                Ok((info.name.to_string(), json_input, queue.clone()))
            })
            .collect::<Result<Vec<_>, serde_json::Error>>()?;

        let (retry, start_to_close) = self.activity_call_defaults(info);
        let (slots, tolerated, writer) = self
            .fan_out_with_impl(activities, options, retry, start_to_close)
            .await?;
        let items = slots
            .into_iter()
            .map(|slot| {
                fan_out_item(slot, writer, |v| {
                    serde_json::from_value(v).map_err(HarvestError::Serialization)
                })
            })
            .collect::<HarvestResult<Vec<_>>>()?;
        Ok(crate::fan_out::FanOutResults::new(items, tolerated))
    }

    /// Shared body of the fan-out helpers that take options.
    ///
    /// Returns the classified slots in input order, the tolerated count and
    /// the writer mode that history records.
    /// The structure is the windowed fan-out's: resume the recorded prefix,
    /// then dispatch the rest in waves. No window means one wave.
    async fn fan_out_with_impl(
        &self,
        activities: Vec<(String, Value, String)>,
        options: &crate::fan_out::FanOutOptions,
        retry: Option<crate::policy::RetryPolicy>,
        timeout: Option<std::time::Duration>,
    ) -> HarvestResult<(Vec<Result<Value, String>>, usize, bool)> {
        self.check_cancellation()?;

        let seq = self.next_fan_out_seq();
        let count = activities.len();
        // Check the store before the marker, so a failed check records
        // nothing. Replay does not check again: the store can change.
        let fresh = self.peek_fan_out_count(seq, count)?;
        if fresh {
            if options.result_writer() && self.payload_offload_threshold.is_none() {
                return Err(HarvestError::Config(
                    "a fan-out with a result writer needs a PayloadStore; \
                     register one with HarvestBuilder::payload_store"
                        .into(),
                ));
            }
            self.check_activity_fan_out_depth(&activities)?;
            self.record_fan_out_marker(seq, count);
        }
        let writer = self.fan_out_writer_mode(seq, fresh, options.result_writer());

        let tolerated = options.tolerance().max_failures(count);
        if activities.is_empty() {
            return Ok((Vec::new(), tolerated, writer));
        }
        let window = options.max_in_flight().map_or(count, |w| w.max(1));

        // The recorded prefix holds only this fan-out's slots. A fan-out that
        // stopped recorded how many slots it dispatched. The prefix stops
        // there, so it never takes an activity that the workflow scheduled
        // after a caught threshold error.
        let stop_marker = format!("fan_out_stop:{seq}");
        let dispatched_before_stop = self
            .match_history(|m| m.peek_u64_marker_ahead(&stop_marker))
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(count)
            .min(count);
        let prefix_ids =
            self.match_history(|m| m.pending_scheduled_activity_ids(dispatched_before_stop));

        let dispatch = |(name, input, queue): (String, Value, String)| {
            let retry = retry.clone();
            async move {
                classify_fan_out_slot(
                    self.execute_activity_raw_full(
                        &name,
                        ActivityInput::ready(input),
                        &queue,
                        retry,
                        timeout,
                        None,
                        None,
                        None,
                        writer,
                    )
                    .await,
                )
            }
        };

        let mut activities = activities;
        let mut results = Vec::with_capacity(count);
        let mut failures = 0;
        let limit = FailureLimit {
            tolerated,
            total: count,
        };
        // Phase 1 resumes the recorded prefix as one batch. Phase 2 sends the
        // rest in waves. See `fan_out_raw_windowed_impl` for why.
        let joined = async {
            if !prefix_ids.is_empty() {
                self.check_cancellation()?;
                let wave = activities
                    .drain(..prefix_ids.len())
                    .map(&dispatch)
                    .collect();
                join_fan_out_wave(wave, &mut failures, limit, &mut results).await?;
            }
            while !activities.is_empty() {
                self.check_cancellation()?;
                let take = window.min(activities.len());
                let wave = activities.drain(..take).map(&dispatch).collect();
                join_fan_out_wave(wave, &mut failures, limit, &mut results).await?;
            }
            Ok(())
        }
        .await;
        if let Err(HarvestError::FanOutFailureThresholdExceeded { .. }) = &joined {
            // A slot still in flight leaves its start and heartbeat events in
            // front of the cursor. Consume them, so the step after a caught
            // error does not diverge on them (as `ctx.race()` does, issue
            // #1126). Only a recorded slot can be in flight at a stop.
            self.match_history(|m| m.consume_race_loser_frontier(&prefix_ids, &[]));
            // Nothing waits on an abandoned slot. Its `WaitForActivity` would
            // read as a new command to strict replay, so remove it, as
            // `AwaitConditionTimeoutFut` removes a stale `StartTimer`.
            let candidates: std::collections::HashSet<_> = prefix_ids.iter().collect();
            let mut in_flight = Vec::new();
            self.commands
                .lock()
                .expect("commands lock poisoned")
                .retain(|buffered| match &buffered.cmd {
                    WorkflowCommand::WaitForActivity { activity_id, .. }
                        if candidates.contains(activity_id) =>
                    {
                        in_flight.push(*activity_id);
                        false
                    }
                    _ => true,
                });
            // Cancel the slots still in flight, as `ctx.race()` cancels its
            // losers. The worker cancels each open task row and records a
            // terminal for it. So no result can arrive after the workflow
            // ends, where replay would not consume it.
            if !in_flight.is_empty() {
                self.push_command(WorkflowCommand::CancelRaceLosers {
                    reason: LoserCancelReason::RaceLoser,
                    activities: in_flight,
                    children: Vec::new(),
                    timers: Vec::new(),
                });
            }
            self.record_fan_out_stop(&stop_marker, count - activities.len())?;
        }
        joined?;
        Ok((results, tolerated, writer))
    }
}

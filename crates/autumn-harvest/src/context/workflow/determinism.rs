//! Side effects, deterministic time and random values, and version markers.

use crate::context::WorkflowContext;
use crate::context::command::WorkflowCommand;
use crate::context::search_attrs::{validate_search_attr_key, validate_search_attr_value};
use crate::context::state::SagaUnwindObservation;
use crate::error::{HarvestError, HarvestResult, NonDeterministicDetails, PayloadKind};
use crate::replay::{HistoryMatch, PatchMarkerMatch, SagaMarkerMatch};
use jiff::Timestamp;
use serde_json::Value;

impl WorkflowContext {
    // ── Search attribute mutations ────────────────────────────────────

    /// Merge-patch the search attributes for this workflow execution.
    ///
    /// Keys present in `patch` with `Some(value)` overwrite the stored attribute.
    /// Keys present with `None` remove the attribute. Keys absent from `patch`
    /// are untouched (merge semantics, not full replacement).
    ///
    /// This is a **fire-and-forget metadata operation**: the method returns
    /// immediately and the DB write is processed by the worker after the next
    /// suspension or completion. Workflow logic must not branch on the return
    /// value to maintain determinism.
    ///
    /// During **replay**, this call is a no-op — the attributes are already
    /// correct in the database from the previous live execution cycle.
    ///
    /// # Key constraints
    ///
    /// - Non-empty, ≤ 64 characters, matching `[a-zA-Z0-9_-]+`.
    /// - Not one of the reserved engine keys: `exec_id`, `workflow_name`,
    ///   `shard_id`, `status`, `run_id`, `failure_cause`, `event_index`,
    ///   `expected`, `actual`, `workflow_type`, `build_id`. The last six are
    ///   the replay-non-determinism diagnostic keys (issue #603).
    /// - Must not start with the `_harvest` prefix.
    ///
    /// # Value constraints
    ///
    /// Values must be JSON primitives (string, number, boolean, or `null`).
    /// Objects and arrays are rejected.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::InvalidSearchAttribute`] if any key or value
    /// violates the above constraints. The entire patch is rejected atomically —
    /// no partial updates are applied.
    pub fn upsert_search_attrs(
        &self,
        patch: impl IntoIterator<Item = (String, Option<Value>)>,
    ) -> HarvestResult<()> {
        let patch: std::collections::HashMap<String, Option<Value>> = patch.into_iter().collect();

        if patch.is_empty() {
            return Ok(());
        }

        for (key, value) in &patch {
            validate_search_attr_key(key)?;
            if let Some(v) = value {
                validate_search_attr_value(v)?;
            }
        }

        // During replay the DB update already happened; suppress the command.
        if self.is_replaying() {
            return Ok(());
        }

        self.push_command(WorkflowCommand::UpsertSearchAttributes { patch });
        Ok(())
    }

    // ── Side effects ──────────────────────────────────────────────────

    /// Execute a quick, deterministic inline side-effect.
    ///
    /// Workflows must be completely deterministic. Operations like generating random
    /// numbers, reading the current time, or creating UUIDs will cause the workflow
    /// to behave differently during replay. `side_effect` solves this by recording
    /// the result of the closure during live execution and reusing that exact result
    /// during future replays.
    ///
    /// Use this for fast, non-failing operations that do not warrant the
    /// overhead of a full activity.
    ///
    /// During **live execution**, runs the closure, serializes the result,
    /// pushes a `RecordMarker` command to history, and returns the result.
    /// During **replay**, ignores the closure, deserializes the stored result
    /// from history, and returns it.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::context::WorkflowContext;
    ///
    /// # fn example(ctx: &WorkflowContext) -> autumn_harvest::HarvestResult<()> {
    /// // Read the current system time once and freeze it in history.
    /// // On replay, the time read is skipped and the history value is returned.
    /// let current_time: u64 = ctx.side_effect("get-time", || {
    ///     std::time::SystemTime::now()
    ///         .duration_since(std::time::UNIX_EPOCH)
    ///         .unwrap()
    ///         .as_secs()
    /// })?;
    ///
    /// println!("The time is frozen at: {}", current_time);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns `HarvestError::NonDeterministic` if history diverged.
    /// Returns `HarvestError::Serialization` if the payload cannot be serialized.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub fn side_effect<F, T>(&self, id: &str, f: F) -> HarvestResult<T>
    where
        F: FnOnce() -> T,
        T: serde::Serialize + serde::de::DeserializeOwned,
    {
        let history_match = self.match_history(|m| m.match_side_effect(id));

        match history_match {
            HistoryMatch::Matched { output } => {
                serde_json::from_value(output).map_err(HarvestError::Serialization)
            }

            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("side effect mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),

            HistoryMatch::Failed { .. }
            | HistoryMatch::TimedOut { .. }
            | HistoryMatch::ActivityInProgress { .. }
            | HistoryMatch::AwaitingExternalCompletion { .. }
            | HistoryMatch::ChildInProgress { .. }
            | HistoryMatch::LocalActivityInProgress { .. }
            | HistoryMatch::ExternalSignalInProgress { .. }
            | HistoryMatch::ExternalSignalFailed { .. }
            | HistoryMatch::ExternalCancelInProgress { .. }
            | HistoryMatch::ExternalCancelFailed { .. }
            | HistoryMatch::ExternalAwaitInProgress { .. }
            | HistoryMatch::ExternalAwaitFailed { .. }
            | HistoryMatch::DetachedChildSpawned { .. } => {
                unreachable!("match_side_effect only returns Matched, Diverged or NoMatch")
            }

            HistoryMatch::NoMatch => {
                self.check_strict_replay_no_match(&format!("SideEffectRecorded({id})"))?;

                // An invalid captured value fails as a recorded one does. Drift
                // fails before `f` runs.
                let (result, output) = match self
                    .captured_scope_record(crate::event::SideEffectKind::Custom, Some(id))
                {
                    crate::cancellation_scope::Captured::NotReplaying => {
                        let result = f();
                        let output = serde_json::to_value(&result)?;
                        self.check_payload_depth(PayloadKind::SideEffectValue, None, &output)?;

                        // Enforce side-effect payload cap before recording.
                        // SideEffectRecorded events are written via pre_suspension_events_from_commands
                        // using plain store::append_events (no offloader), so the offload bypass must
                        // NOT apply here even when a PayloadStore is configured.
                        let observed = serde_json::to_string(&output).map_or(0, |s| s.len() as u64);
                        if observed > self.payload_max_side_effect {
                            return Err(HarvestError::PayloadTooLarge {
                                kind: PayloadKind::SideEffectValue,
                                observed_bytes: observed,
                                cap_bytes: self.payload_max_side_effect,
                                workflow_type: self.workflow_name.clone(),
                                activity_name: None,
                            });
                        }
                        (result, output)
                    }
                    // A captured value replays as recorded, as a recorded one does.
                    // The live cap does not apply to it again.
                    crate::cancellation_scope::Captured::Value(value) => {
                        let result = serde_json::from_value::<T>(value.clone())
                            .map_err(HarvestError::Serialization)?;
                        (result, value)
                    }
                    crate::cancellation_scope::Captured::Drift(drift) => {
                        return Err(self.scope_nd_error(
                            format!("non-deterministic replay: {drift}"),
                            format!("SideEffectRecorded({id})"),
                        ));
                    }
                };

                self.push_command(WorkflowCommand::RecordSideEffect {
                    kind: crate::event::SideEffectKind::Custom,
                    name: Some(id.to_string()),
                    value: output,
                });

                Ok(result)
            }
        }
    }

    // ── Deterministic built-in primitives (issue #384) ────────────────────────

    /// Record the first non-determinism error seen by an infallible primitive.
    ///
    /// Only the first error is retained; later divergences in the same execution
    /// cycle do not overwrite it. The executor drains this via
    /// [`take_deferred_nd_error`](Self::take_deferred_nd_error).
    pub(super) fn record_deferred_nd(&self, msg: String) {
        {
            let mut slot = self
                .deferred_nd_error
                .lock()
                .expect("deferred_nd_error lock poisoned");
            if slot.is_none() {
                *slot = Some(msg);
            }
        }
        if let Ok(mut details_slot) = self.nd_details.lock() {
            details_slot.get_or_insert_with(|| NonDeterministicDetails {
                event_index: i32::try_from(self.match_history(|m| m.position())).ok(),
                expected: None,
                actual: None,
                workflow_type: Some(self.workflow_name.clone()),
                build_id: self.build_id.clone(),
            });
        }
    }

    /// Take the first deferred non-determinism error recorded by an infallible
    /// primitive (`system_now`, `new_uuid`, `random_*`), if any.
    ///
    /// Called by the executor after the workflow handler returns so a divergence
    /// absorbed by a plain-value primitive still fails the replay cleanly.
    ///
    /// # Panics
    ///
    /// Panics if the internal `deferred_nd_error` mutex is poisoned.
    #[must_use]
    pub fn take_deferred_nd_error(&self) -> Option<String> {
        self.deferred_nd_error
            .lock()
            .expect("deferred_nd_error lock poisoned")
            .take()
    }

    /// Shared lowering for the infallible built-in primitives.
    ///
    /// During replay it matches a [`WorkflowEvent::SideEffectRecorded`] of
    /// `kind` at the cursor and returns the recorded value. On the first live
    /// run it invokes `f`, records the value, and emits a `RecordSideEffect`
    /// command. On a genuine divergence it records a deferred non-determinism
    /// error, which the executor converts to `Failed`. It then falls back to a
    /// freshly computed value, so the rest of the cycle can still run.
    fn capture_builtin<F, T>(&self, kind: crate::event::SideEffectKind, f: F) -> T
    where
        F: FnOnce() -> T,
        T: serde::Serialize + serde::de::DeserializeOwned,
    {
        self.capture_builtin_validated(kind, |_| true, f)
    }

    /// Like [`capture_builtin`](Self::capture_builtin) but additionally validates
    /// a replayed value against `is_valid`.
    ///
    /// All random helpers lower onto the same `SideEffectKind::Random`. A code
    /// change can swap one helper for another at a call site (e.g. `random_u64`
    /// → `random_f64`). The recorded JSON then deserializes without complaint:
    /// a `42` integer reads back as `42.0` and silently violates the new
    /// helper's documented domain. `is_valid` lets a helper reject a replayed
    /// value outside its contract (e.g. `random_f64`'s `[0, 1)`). The helper
    /// then records a deferred non-determinism error instead.
    fn capture_builtin_validated<F, V, T>(
        &self,
        kind: crate::event::SideEffectKind,
        is_valid: V,
        f: F,
    ) -> T
    where
        F: FnOnce() -> T,
        V: FnOnce(&T) -> bool,
        T: serde::Serialize + serde::de::DeserializeOwned,
    {
        let history_match = self.match_history(|m| m.match_side_effect_event(kind, None));

        match history_match {
            HistoryMatch::Matched { output } => match serde_json::from_value::<T>(output) {
                Ok(value) if is_valid(&value) => value,
                Ok(_) => {
                    self.record_deferred_nd(format!(
                        "side-effect drift mismatch: expected SideEffectRecorded({}) within its \
                         documented domain, got an out-of-domain replayed value",
                        kind.as_str()
                    ));
                    f()
                }
                Err(e) => {
                    self.record_deferred_nd(format!(
                        "side-effect drift mismatch: expected SideEffectRecorded({}), \
                         got an undeserialisable recorded value ({e})",
                        kind.as_str()
                    ));
                    f()
                }
            },
            HistoryMatch::Diverged {
                expected, actual, ..
            } => {
                self.record_deferred_nd(format!(
                    "side-effect drift mismatch: expected {expected}, got {actual}"
                ));
                f()
            }
            // `NoMatch` here is *precisely* the frontier. `match_side_effect_event`
            // returns it only when `prepare_match()` is false (the cursor is past
            // the end of recorded history). Any other event at the cursor resolves
            // to `Diverged`, handled above in every mode. So under the canary
            // frontier exception this is a fresh live capture by an in-flight
            // execution, not drift (issue #798). A completed-history strict
            // replay still rejects it.
            HistoryMatch::NoMatch => {
                if self.strict_replay_no_match_is_divergence() {
                    self.record_deferred_nd(format!(
                        "side-effect drift mismatch: expected <end of history>, \
                         got SideEffectRecorded({})",
                        kind.as_str()
                    ));
                }
                // An invalid captured value is drift, as a recorded one is.
                let result = self
                    .captured_or_drift(self.captured_scope_record(kind, None))
                    .and_then(|value| match serde_json::from_value::<T>(value) {
                        Ok(value) if is_valid(&value) => Some(value),
                        _ => {
                            self.record_deferred_nd(format!(
                                "side-effect drift mismatch: the {} value that a scope cancel \
                                 recorded is not valid now",
                                kind.as_str()
                            ));
                            None
                        }
                    })
                    .unwrap_or_else(f);
                // Built-in values (timestamps, UUIDs, u64/f64) always serialise.
                let value = serde_json::to_value(&result)
                    .expect("built-in side-effect value must serialise");
                self.push_command(WorkflowCommand::RecordSideEffect {
                    kind,
                    name: None,
                    value,
                });
                result
            }
            _ => unreachable!("match_side_effect_event only returns Matched, Diverged or NoMatch"),
        }
    }

    /// Deterministic wall-clock read, captured once and replayed verbatim.
    ///
    /// [`now`](Self::now) returns the fixed `WorkflowStarted` timestamp, the
    /// workflow-logical start clock. `system_now` instead captures the
    /// *current* wall-clock instant the first time it executes at this point.
    /// It freezes that instant into history as a
    /// [`WorkflowEvent::SideEffectRecorded`] and returns it on every replay.
    /// Use it for "is this event older than 24h *now*?" style decisions
    /// inside a long-running workflow.
    ///
    /// This is the safe, replay-deterministic alternative to calling
    /// `jiff::Timestamp::now()` directly (guardrail HVG001).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    #[must_use]
    pub fn system_now(&self) -> Timestamp {
        let millis =
            self.capture_builtin(crate::event::SideEffectKind::Now, || self.live_now_millis());
        Timestamp::from_millisecond(millis).unwrap_or(self.start_time)
    }

    /// Deterministic wall-clock read as a [`std::time::SystemTime`].
    ///
    /// Identical capture semantics to [`system_now`](Self::system_now); use this
    /// when you need a `SystemTime` rather than a `jiff` value. Each call
    /// records its own [`WorkflowEvent::SideEffectRecorded`] event.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    #[must_use]
    pub fn system_time_now(&self) -> std::time::SystemTime {
        let millis =
            self.capture_builtin(crate::event::SideEffectKind::Now, || self.live_now_millis());
        let millis_u64 = u64::try_from(millis.max(0)).unwrap_or(0);
        std::time::UNIX_EPOCH + std::time::Duration::from_millis(millis_u64)
    }

    /// Deterministic UUID (version 7), captured once and replayed verbatim.
    ///
    /// Mints a fresh time-ordered `UUIDv7` on the first live execution, records it
    /// in history, and returns the same value on every replay. This is the safe,
    /// replay-deterministic alternative to calling `Uuid::new_v4()` /
    /// `Uuid::now_v7()` directly inside a workflow (guardrail HVG002) — ideal for
    /// idempotency keys.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    #[must_use]
    pub fn new_uuid(&self) -> uuid::Uuid {
        self.capture_builtin(crate::event::SideEffectKind::Uuid, || self.live_uuid())
    }

    /// Deterministic random `u64`, captured once and replayed verbatim.
    ///
    /// The draw is **not** cryptographically secure — it is intended for
    /// sampling and idempotency-key style work. Security-grade entropy belongs in
    /// a regular activity (see issue #384 "Out of Scope").
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    #[must_use]
    pub fn random_u64(&self) -> u64 {
        self.capture_builtin(crate::event::SideEffectKind::Random, || {
            self.seeded_draw()
                .map_or_else(rand::random::<u64>, |(bits, _)| bits)
        })
    }

    /// Deterministic random `f64` in the half-open range `[0, 1)`, captured once
    /// and replayed verbatim.
    ///
    /// On replay, a recorded value outside `[0, 1)` is a deferred
    /// non-determinism error, not a silent out-of-contract return. Such a value
    /// appears when the call site changed from `random_u64()`, whose draw shares
    /// the same `SideEffectKind::Random`.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    #[must_use]
    pub fn random_f64(&self) -> f64 {
        self.capture_builtin_validated(
            crate::event::SideEffectKind::Random,
            |v: &f64| (0.0..1.0).contains(v),
            || {
                // The top 53 bits give a uniform value in [0, 1).
                #[allow(clippy::cast_precision_loss)]
                self.seeded_draw()
                    .map_or_else(rand::random::<f64>, |(bits, _)| {
                        (bits >> 11) as f64 / (1_u64 << 53) as f64
                    })
            },
        )
    }

    /// Deterministic random value drawn uniformly from `range`, captured once and
    /// replayed verbatim.
    ///
    /// Mirrors [`rand::RngExt::random_range`]; works for any range whose element type
    /// implements [`rand::distr::uniform::SampleUniform`] and round-trips
    /// through JSON (e.g. `0..100`, `1.0..2.0`).
    ///
    /// On replay, a recorded value outside the current `range` records a
    /// deferred non-determinism error. The executor converts it to a
    /// `WorkflowFailed` outcome. So a range-narrowing code change cannot
    /// silently return an out-of-bounds value.
    ///
    /// # Panics
    ///
    /// Panics if `range` is empty, or if the internal matcher/commands mutex is
    /// poisoned.
    pub fn random_range<T, R>(&self, range: R) -> T
    where
        T: serde::Serialize
            + serde::de::DeserializeOwned
            + rand::distr::uniform::SampleUniform
            + PartialOrd,
        R: rand::distr::uniform::SampleRange<T> + std::ops::RangeBounds<T>,
    {
        use crate::event::SideEffectKind;

        let history_match =
            self.match_history(|m| m.match_side_effect_event(SideEffectKind::Random, None));

        match history_match {
            HistoryMatch::Matched { output } => match serde_json::from_value::<T>(output) {
                Ok(value) => {
                    if range.contains(&value) {
                        value
                    } else {
                        self.record_deferred_nd(
                            "side-effect drift mismatch: expected SideEffectRecorded(random) \
                             within the current range, got an out-of-range replayed value"
                                .to_string(),
                        );
                        rand::RngExt::random_range(&mut rand::rng(), range)
                    }
                }
                Err(e) => {
                    self.record_deferred_nd(format!(
                        "side-effect drift mismatch: expected SideEffectRecorded(random), \
                         got an undeserialisable recorded value ({e})"
                    ));
                    rand::RngExt::random_range(&mut rand::rng(), range)
                }
            },
            HistoryMatch::Diverged {
                expected, actual, ..
            } => {
                self.record_deferred_nd(format!(
                    "side-effect drift mismatch: expected {expected}, got {actual}"
                ));
                rand::RngExt::random_range(&mut rand::rng(), range)
            }
            // Frontier read — see the identical arm in `capture_builtin_validated`.
            // `random_range` carries its own copy of the match because its generic
            // range bounds do not fit that helper's signature (issue #798).
            HistoryMatch::NoMatch => {
                if self.strict_replay_no_match_is_divergence() {
                    self.record_deferred_nd(
                        "side-effect drift mismatch: expected <end of history>, \
                         got SideEffectRecorded(random)"
                            .to_string(),
                    );
                }
                // A simulation run draws its seed first, as the live cycle did,
                // so a captured value leaves later seeded draws in step.
                let seeded = self.seeded_draw();
                // An invalid captured value is drift, as a recorded one is.
                let captured = self
                    .captured_or_drift(self.captured_scope_record(SideEffectKind::Random, None))
                    .and_then(|value| match serde_json::from_value::<T>(value) {
                        Ok(value) if range.contains(&value) => Some(value),
                        _ => {
                            self.record_deferred_nd(
                                "side-effect drift mismatch: the random value that a scope \
                                 cancel recorded is not in the current range"
                                    .to_string(),
                            );
                            None
                        }
                    });
                let result = captured.unwrap_or_else(|| match seeded {
                    Some((seed, _)) => rand::RngExt::random_range(
                        &mut <rand::rngs::StdRng as rand::SeedableRng>::seed_from_u64(seed),
                        range,
                    ),
                    None => rand::RngExt::random_range(&mut rand::rng(), range),
                });
                let value = serde_json::to_value(&result)
                    .expect("built-in side-effect value must serialise");
                self.push_command(WorkflowCommand::RecordSideEffect {
                    kind: SideEffectKind::Random,
                    name: None,
                    value,
                });
                result
            }
            _ => unreachable!("match_side_effect_event only returns Matched, Diverged or NoMatch"),
        }
    }

    /// Convenience wrapper around `side_effect` for generating a deterministic UUID.
    ///
    /// Because standard UUID generation is non-deterministic, calling `Uuid::new_v4()`
    /// directly inside a workflow will cause replay failures. This helper wraps the
    /// generation in a side effect so the UUID is frozen in history.
    ///
    /// During **live execution**, generates a new UUID.
    /// During **replay**, yields the same UUID from history.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::context::WorkflowContext;
    ///
    /// # fn example(ctx: &WorkflowContext) -> autumn_harvest::HarvestResult<()> {
    /// // Safe to use inside a workflow!
    /// let idempotency_key = ctx.random_uuid("stripe-key")?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns `HarvestError::NonDeterministic` if history diverged.
    /// Returns `HarvestError::Serialization` if the payload cannot be serialized.
    pub fn random_uuid(&self, id: &str) -> HarvestResult<uuid::Uuid> {
        self.side_effect(id, uuid::Uuid::new_v4)
    }

    // ── Version gate ──────────────────────────────────────────────────

    /// Query or record a versioned code path.
    ///
    /// For the common two-state before/after change prefer
    /// [`patched`](Self::patched) — `version()` is the escape hatch for
    /// gates with **more than two** concurrent versions.
    ///
    /// During **replay**, returns the version recorded in the marker event
    /// (or `min` if no marker exists for old workflows).
    ///
    /// During **live execution**, returns `max` and emits a `RecordMarker`
    /// command so the version is persisted in the event history.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub fn version(&self, change_id: &str, min: u32, max: u32) -> u32 {
        assert!(
            min <= max,
            "version gate '{change_id}': min version {min} must not exceed max version {max}"
        );
        let (live, version) = self.match_history(|m| {
            let live = m.version_gate_is_live();
            (live, m.match_version(change_id, min, max))
        });

        // Issue #1984: a scope cancel withdrew the gate's marker. Replay keeps
        // the version that the live cycle chose, even after a deploy moves the
        // range. `match_version` returns a recorded marker the same way.
        // A gate that matched its marker in history takes no captured record.
        if live
            && let Some(captured) = self
                .captured_or_drift(
                    self.captured_scope_marker(&crate::replay::version_marker_name(change_id)),
                )
                .and_then(|details| {
                    let version = details.as_u64().and_then(|v| u32::try_from(v).ok());
                    if version.is_none() {
                        self.record_deferred_nd(format!(
                            "version gate '{change_id}': the version that a scope cancel \
                             recorded is not a version number"
                        ));
                    }
                    version
                })
        {
            self.push_command(WorkflowCommand::RecordMarker {
                name: crate::replay::version_marker_name(change_id),
                details: Value::from(u64::from(captured)),
            });
            return captured;
        }

        // During live execution (matcher returned max_version and is past
        // history), emit a marker so future replays see this version.
        //
        // Cursor-only frontier check (issue #952). `match_version` decided it
        // was past history from the same cursor state. It latched
        // `patch_ids_recorded_this_cycle` and expects this push, so the two
        // must ask the same question. `is_replaying()` also reports `true` for
        // a sealed-failed run, which would latch without pushing.
        if self.at_history_frontier() && version == max {
            self.push_command(WorkflowCommand::RecordMarker {
                name: crate::replay::version_marker_name(change_id),
                details: Value::from(u64::from(max)),
            });
        }

        version
    }

    /// Boolean two-state code-evolution gate (issue #687) — the ergonomic
    /// default over the multi-version [`version`](Self::version) escape hatch.
    ///
    /// Returns `true` when this execution is on the patched code path and
    /// `false` when it is replaying pre-patch history. Backed by the **same**
    /// `MarkerRecorded` event `ctx.version()` uses (`patch:{patch_id}` — no
    /// new `WorkflowEvent` variant, no migration), so the append-only history
    /// contract is untouched.
    ///
    /// - During **live execution** (past the end of recorded history):
    ///   records a `patch:{patch_id}` marker and returns `true`.
    /// - During **replay** with the marker at the cursor: consumes it and
    ///   returns `true`.
    /// - During **replay** without the marker (a pre-patch run): returns
    ///   `false` without advancing the cursor, so the recorded event still
    ///   matches the old branch's next command.
    ///
    /// # Three-phase lifecycle
    ///
    /// **Deploy 1 — introduce the patch.** Fence the change:
    ///
    /// ```rust,ignore
    /// if ctx.patched("billing-v2") {
    ///     ctx.execute_activity(&compute_tax_v2_info(), input).await?;
    /// } else {
    ///     ctx.execute_activity(&compute_tax_v1_info(), input).await?;
    /// }
    /// ```
    ///
    /// Pre-patch executions keep replaying the old branch deterministically;
    /// new executions record the marker and take the new branch (with the
    /// signal-with-start exception below).
    ///
    /// **Deploy 2 — deprecate.** Wait until every *pre-patch* run has drained.
    /// See the "Patched gates" section of
    /// `docs/runbooks/version-gate-retirement.md`. The runbook's
    /// `harvest version-usage` / `version-gate-retirement --check` CLI
    /// tooling only sees `version:` markers and does **not** cover patch
    /// gates. Use that section's raw SQL drain queries instead. Then replace
    /// the branch with [`deprecate_patch`](Self::deprecate_patch) +
    /// unconditional new code:
    ///
    /// ```rust,ignore
    /// ctx.deprecate_patch("billing-v2");
    /// ctx.execute_activity(&compute_tax_v2_info(), input).await?;
    /// ```
    ///
    /// Marker-bearing (phase-1) histories replay cleanly: the deprecation
    /// makes their marker transparent wherever it sits. New executions record
    /// nothing.
    ///
    /// **Deploy 3 — remove.** Once every *marker-bearing* run has drained,
    /// delete the `deprecate_patch` call entirely.
    ///
    /// # Signal-with-start / trailing-signal caveat
    ///
    /// Take a fresh execution whose first-task history ends in **un-awaited
    /// signals** at the gate point. It takes the **old** branch: `patched()`
    /// returns `false` and records **no** marker. That holds forever,
    /// deterministically, for that execution. Canonically this is **every
    /// signal-with-start run**, whose signal is staged before first dispatch.
    /// The history at the gate is then `[WorkflowStarted, SignalReceived]`.
    /// This is deliberate, conservative parity with [`version`](Self::version).
    /// After the trailing signals drain, the history is indistinguishable from
    /// a phase-0 run parked at a first-line `wait_for_signal`. So the ambiguity
    /// resolves to the old branch. Consequence: drain verification before
    /// deploy 2 must use the "no marker" inverse query in the runbook's
    /// "Patched gates" section. A marker-presence query can never find these
    /// runs.
    ///
    /// # Per-call-site answer
    ///
    /// `patched()` answers per **call site**, not per run. Take an in-flight
    /// phase-0 execution that resumes under phase-1 code with two gated sites.
    /// It can get `false` at site 1 (recorded history) and `true` at site 2
    /// (live frontier). Do not split one logical change across multiple gates
    /// of the same id.
    ///
    /// # Interop with `version()`
    ///
    /// A history that recorded `version:{patch_id}` under the old
    /// [`version`](Self::version) API is observed as patched. Presence alone
    /// decides, whatever the recorded number, because `version()` only
    /// records a marker when it returned `max` on live execution. You
    /// can migrate a two-version `ctx.version(id, 1, 2)` gate to
    /// `ctx.patched(id)` in place. `version()` remains the explicit escape
    /// hatch for gates with **more than two** concurrent versions.
    ///
    /// **Shared namespace warning:** patch ids and version change-ids share
    /// **one namespace**. [`deprecate_patch`](Self::deprecate_patch)
    /// interop-consumes `version:{id}` markers. So never call
    /// `deprecate_patch(id)` while a `ctx.version(id, ..)` gate for the same
    /// id is still in the code. The still-live gate would then read `min`,
    /// because its marker was consumed. It takes the wrong branch and
    /// diverges as non-determinism.
    ///
    /// # Residual-`patched` footgun
    ///
    /// After `deprecate_patch(id)`, a *residual* `patched(id)` call later in
    /// the body stays deterministic. It is `true` for phase-1 histories and
    /// `false` for phase-0 histories. But it also returns `false` for **new
    /// executions** started post-deprecation, and records nothing. If you
    /// still branch on it, new runs take the *old* branch. The fix is to
    /// delete the residual call when you deprecate. One exception keeps the
    /// live cycle consistent with replay. A marker recorded **earlier in the
    /// same cycle** counts as present. Such a marker comes from a
    /// `patched(id)` or `version(id, ..)` call before the
    /// `deprecate_patch(id)`. So a
    /// `patched(id)` → `deprecate_patch(id)` → `patched(id)` sandwich yields
    /// `(true, true)` on both the live pass and every replay pass.
    ///
    /// # Panics
    ///
    /// Panics if `patch_id` is empty (a programmer error, mirroring the
    /// [`version`](Self::version) argument asserts), or if the internal
    /// matcher or commands mutex is poisoned.
    pub fn patched(&self, patch_id: &str) -> bool {
        assert!(!patch_id.is_empty(), "patch id must not be empty");
        match self.match_history(|m| m.match_patch_marker(patch_id)) {
            PatchMarkerMatch::Recorded => true,
            PatchMarkerMatch::Absent => false,
            PatchMarkerMatch::NewlyPatched => {
                // By construction, NewlyPatched only comes back when the
                // matcher is past recorded history (live frontier). So the
                // marker is recorded exactly once per call site, never during a
                // replay pass.
                // Cursor-only frontier check. A `patched()` call inside a
                // transparent terminal-failure tail (issue #952) is still
                // "past recorded history" for the matcher. `is_replaying()`
                // reports `true` for that sealed run all the same.
                debug_assert!(
                    self.at_history_frontier(),
                    "NewlyPatched must only be returned on the live frontier"
                );
                self.push_command(WorkflowCommand::RecordMarker {
                    name: crate::replay::patch_marker_name(patch_id),
                    details: Value::from(1u64),
                });
                true
            }
        }
    }

    /// Deprecate a [`patched`](Self::patched) gate (issue #687) — deploy 2 of
    /// the three-phase lifecycle documented on `patched`.
    ///
    /// Makes every recorded `patch:{patch_id}` (or interop
    /// `version:{patch_id}`) marker transparent to replay, wherever it sits
    /// in history. A phase-1 run recorded the marker at the old `patched()`
    /// call position. This call usually sits earlier in the body, so
    /// positional matching cannot apply. Without deprecation, the orphaned
    /// marker would trip the next command's match as a divergence.
    ///
    /// Emits **no** commands and appends **no** events — on a live execution
    /// this is a pure no-op. Idempotent within a replay cycle.
    ///
    /// Only call this once every pre-patch execution has drained. A phase-0
    /// history replayed against unconditional new code diverges, by design.
    /// See the "Patched gates" section of
    /// `docs/runbooks/version-gate-retirement.md`. The runbook's
    /// `version-usage` / retirement-check CLI tooling does **not** see
    /// `patch:` markers. Use that section's raw SQL drain queries.
    ///
    /// **Shared namespace warning:** patch ids and version change-ids share
    /// **one namespace**. This call also consumes `version:{patch_id}`
    /// markers (interop). Never call `deprecate_patch(id)` while a
    /// `ctx.version(id, ..)` gate for the same id is still in the code. The
    /// still-live gate would read `min` after its marker was consumed. It
    /// takes the wrong branch and diverges as non-determinism.
    ///
    /// # Panics
    ///
    /// Panics if `patch_id` is empty (a programmer error, mirroring the
    /// [`version`](Self::version) argument asserts), or if the internal
    /// matcher mutex is poisoned.
    pub fn deprecate_patch(&self, patch_id: &str) {
        assert!(!patch_id.is_empty(), "patch id must not be empty");
        self.match_history(|m| {
            m.deprecate_patch(patch_id);
        });
        // Issue #1984: a scope that replays a cancel holds the gate markers of
        // that cycle as captured records. The deprecation drops them there too.
        crate::cancellation_scope::drop_captured_gate(
            &self.live_scopes.lock().expect("live scopes lock poisoned"),
            patch_id,
        );
    }

    /// Whether this replay cycle deprecated the gate `patch_id` (issue #1984).
    pub(crate) fn patch_is_deprecated(&self, patch_id: &str) -> bool {
        self.match_history_unpumped(|m| m.patch_is_deprecated(patch_id))
    }

    // ── Saga compensation observability (issue #801) ──────────────────

    /// Allocate the next saga unwind sequence number (mirrors
    /// `next_fan_out_seq`/`next_race_seq`/`next_session_seq`). Numbers are
    /// never released once allocated.
    fn next_saga_seq(&self) -> u32 {
        let mut seq = self.saga_seq.lock().expect("saga_seq lock poisoned");
        *seq += 1;
        *seq
    }

    /// Allocate the next business-day freeze sequence number (issue #806;
    /// mirrors `next_fan_out_seq`/`next_race_seq`/`next_session_seq`). Numbers
    /// are never released once allocated.
    pub(super) fn next_business_day_seq(&self) -> u32 {
        let mut seq = self
            .business_day_seq
            .lock()
            .expect("business_day_seq lock poisoned");
        *seq += 1;
        *seq
    }

    /// `true` when this context is a [`WorkflowReplayer`](crate::testing::WorkflowReplayer)
    /// strict/canary probe rather than an engine decision cycle.
    ///
    /// The matcher alone cannot tell a genuinely-live frontier from a probe's
    /// read of an old terminal history. A pre-#801 cancelled run's history
    /// (`[..., WorkflowCancelled]`, no saga marker) is byte-identical to the
    /// history that the engine's live cancel-and-compensate cycle sees at
    /// unwind time. In the engine, `SagaMarkerMatch::LiveFrontier` there is
    /// always genuinely live. A terminal execution gets no further decision
    /// cycles. The only re-run of that shape is the at-least-once
    /// crash-recovery window, which must re-count. In a probe it is always a
    /// retroactive read. Counting there would emit metrics for years-old runs.
    /// It would also push fresh `RecordMarker` commands, which the strict
    /// replayer correctly flags as `<new commands emitted>` (PR #973).
    const fn is_replay_probe(&self) -> bool {
        self.strict_replay || self.canary_mode
    }

    /// Observe the start of a non-empty saga compensation unwind
    /// (called by [`Saga`](crate::saga::Saga)'s `run_compensations`).
    ///
    /// Allocates this unwind's deterministic sequence number and matches its
    /// `saga_compensated:{seq}` dedup marker against recorded history:
    ///
    /// - **Live frontier**, including the cancel-and-compensate frontier
    ///   behind a trailing `WorkflowCancelled`. Records the marker and emits
    ///   `harvest.saga.compensated` exactly once, labeled `workflow` +
    ///   `queue`. The marker is a plain `RecordMarker` bookkeeping command,
    ///   persisted in the same batch as the unwind's own first dispatch.
    /// - **Recorded** — emits nothing: a replayed unwind was already counted.
    /// - **Absent / drained-signal frontier** — emits nothing. A pre-#801
    ///   marker-less history is never counted retroactively. It is not
    ///   mutated either: the cursor stays put, so the recorded events still
    ///   match the compensation's own commands. An unwind entered at a
    ///   drained-signal frontier is conservatively uncounted as a whole.
    ///   Canonically that is a signal-with-start run whose unwind begins
    ///   before the staged signal is awaited. [`Self::patched`] documents
    ///   the same caveat.
    ///
    /// **Replay probes** (`WorkflowReplayer` strict/canary contexts) suppress
    /// the frontier arms entirely: uncounted, no marker command. A
    /// marker-less frontier there is a pure read of an old, never-counted
    /// history, not a live unwind. Canonically it is a pre-#801 cancelled
    /// run's trailing `WorkflowCancelled`. See [`Self::is_replay_probe`].
    ///
    /// Returns the unwind's [`SagaUnwindObservation`]: its sequence number
    /// and whether it is **counted**. The matching
    /// [`observe_saga_unwind_failed`](Self::observe_saga_unwind_failed) call
    /// follows this disposition. So the compensated/failed counter pair can
    /// never disagree about one logical unwind (invariant: `failed ≤
    /// compensated`, per unwind).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher, commands, or seq mutex is poisoned.
    pub(crate) fn observe_saga_unwind_start(&self, pending: usize) -> SagaUnwindObservation {
        let seq = self.next_saga_seq();
        let name = crate::replay::saga_compensated_marker_name(seq);
        let counted = match self.match_history(|m| m.match_saga_marker(&name)) {
            SagaMarkerMatch::LiveFrontier => {
                // A replay probe (WorkflowReplayer strict/canary) is a pure
                // read. A marker-less frontier there is an old, never-counted
                // history, NOT a live unwind. An example is a pre-#801
                // cancelled run whose terminal `WorkflowCancelled` the
                // lookahead skips. Never count it retroactively, and never
                // push a fresh marker command mid-replay (PR #973).
                // A replayed scope cancel (issue #1984) holds the marker and
                // checks it against its capture. The live cycle counted it.
                let replayed_cancel = self.replays_a_scope_cancel();
                if self.is_replay_probe() && !replayed_cancel {
                    false
                } else {
                    self.push_command(WorkflowCommand::RecordMarker {
                        name,
                        details: Value::from(pending as u64),
                    });
                    if !replayed_cancel {
                        self.metrics
                            .record_saga_compensated(&self.workflow_name, &self.queue_name);
                    }
                    true
                }
            }
            // Already counted on the cycle that first recorded the marker.
            SagaMarkerMatch::Recorded => true,
            // Conservative: pre-#801 histories and drained-signal frontiers
            // are never counted — and the failure counter follows suit.
            SagaMarkerMatch::Absent | SagaMarkerMatch::DrainedSignalFrontier => false,
        };
        SagaUnwindObservation { seq, counted }
    }

    /// Observe a saga unwind finishing with at least one compensation error —
    /// the `SagaCompensationFailed` dangling-state case (issue #801).
    ///
    /// Same dedup discipline as
    /// [`observe_saga_unwind_start`](Self::observe_saga_unwind_start), against
    /// the `saga_compensation_failed:{seq}` marker. But it is **coupled to the
    /// unwind's disposition**. The failure of a *counted* unwind is always
    /// counted, also at a drained-signal frontier. So a duplicate or extra
    /// signal ingested at the final unwind cycle's wake (e.g. a retried cancel
    /// webhook) can never permanently suppress the page-severity counter.
    /// The failure of an *uncounted* unwind stays uncounted. So there is
    /// never `failed=1` with `compensated=0`, and never an asymmetric marker
    /// set. Emits `harvest.saga.compensation_failed` exactly once per
    /// counted failed unwind. Stays silent on replay and on pre-#801
    /// histories. Emission happens in-Saga, not at the worker terminal
    /// boundary. So an author-caught failure in a workflow that goes on to
    /// COMPLETE is still counted.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher, commands, or seq mutex is poisoned.
    pub(crate) fn observe_saga_unwind_failed(
        &self,
        observation: SagaUnwindObservation,
        error_count: usize,
    ) {
        let name = crate::replay::saga_compensation_failed_marker_name(observation.seq);
        match self.match_history(|m| m.match_saga_marker(&name)) {
            // The probe gate mirrors observe_saga_unwind_start. A replay
            // probe never records into a frontier, even for a counted unwind.
            // Its `counted` came from a marker already in history.
            SagaMarkerMatch::LiveFrontier | SagaMarkerMatch::DrainedSignalFrontier
                if observation.counted
                    && (!self.is_replay_probe() || self.replays_a_scope_cancel()) =>
            {
                self.push_command(WorkflowCommand::RecordMarker {
                    name,
                    details: Value::from(error_count as u64),
                });
                // A replayed scope cancel counted the failure live (issue #1984).
                if !self.replays_a_scope_cancel() {
                    self.metrics
                        .record_saga_compensation_failed(&self.workflow_name, &self.queue_name);
                }
            }
            // Silent otherwise. Recorded was counted on the cycle that first
            // recorded the marker. An uncounted unwind's failure stays
            // uncounted (the coupling invariant). A plain Absent (pre-#801
            // history, or a non-transparent event at the cursor) is never
            // recorded into.
            SagaMarkerMatch::Recorded
            | SagaMarkerMatch::LiveFrontier
            | SagaMarkerMatch::DrainedSignalFrontier
            | SagaMarkerMatch::Absent => {}
        }
    }
}

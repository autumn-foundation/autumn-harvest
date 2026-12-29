//! Batch start: start many runs in one call.
//!
//! The rules follow the Postgres `POST /workflows/batch_start` route:
//!
//! - A batch holds at most [`DEFAULT_BATCH_START_MAX_ITEMS`] items.
//! - A pre-validation pass checks each item in memory, with the Postgres
//!   texts and in the Postgres order. A bad item of an atomic batch rejects
//!   the whole batch.
//! - Each item starts under `AllowDuplicate`. An item whose workflow id
//!   names an open run reports that run as a rejection.
//! - A best-effort item of a throttled type takes a token or waits for one.
//!   A wait reports the item `Deferred`.
//! - A fresh start of a debounced type must go through the debounce, so the
//!   batch rejects it.
//! - Each run that a batch creates records `batch` as its start source.
//!
//! An atomic batch starts its items in one transaction. A failure rolls
//! back each earlier item, so the batch starts each item or none. Postgres
//! commits the earlier items of a failed atomic batch, and reports them.

use autumn_harvest::batch_start::{
    BatchStartItem, BatchStartItemResult, BatchStartItemStatus, DEFAULT_BATCH_START_MAX_ITEMS,
};
use autumn_harvest::payload_depth::nests_past_cap;
use autumn_harvest::{ExecutionId, HarvestError, WorkflowIdReusePolicy};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::error::{SqliteError, SqliteResult};
use crate::store::RunConfig;

use super::SqliteRuntime;
use super::admission::Admission;
use super::checks::too_deep;
use super::completion::{Fire, TerminalEffects};
use super::outcome::{StartOptions, StartOutcome};
use super::run_rows::RunFields;
use super::spec::WorkflowPolicy;
use super::start::check_options;
use super::start_tx::{FreshRun, StartMatrix, start_in_tx};

/// A batch start request: the body of the Postgres route.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchStartRequest {
    /// The runs to start.
    pub items: Vec<BatchStartItem>,
    /// `true` starts each item or none. `false` reports each item.
    pub atomic: bool,
}

/// The answer to a batch start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BatchStartReport {
    /// One result for each item, in item order. Postgres answers `200`.
    Results(Vec<BatchStartItemResult>),
    /// An atomic batch that started nothing. Postgres answers `409`.
    Rejected {
        /// The Postgres message.
        message: String,
        /// The items that stopped the batch.
        rejected: Vec<BatchStartItemResult>,
        /// The `Retry-After` seconds when load shedding stopped each item.
        /// Postgres then answers `429` with `Retry-After`, not `409`.
        #[serde(default)]
        retry_after_secs: Option<u64>,
    },
}

/// What happened to one item after the pre-validation.
enum ItemOutcome {
    /// The start ran. It created a run or found an open one.
    Started(StartOutcome),
    /// A throttle holds the start until a token is free.
    Deferred,
}

/// An item that passed its checks, ready for its start transaction.
struct Prepared {
    input: Value,
    options: StartOptions,
    config: RunConfig,
    /// The start time of the run, in epoch milliseconds. The config counts
    /// its deadlines from it.
    now: i64,
}

/// A rejected item.
fn rejection(
    index: usize,
    workflow_id: Option<String>,
    error: String,
    execution_id: Option<ExecutionId>,
) -> BatchStartItemResult {
    BatchStartItemResult {
        index,
        workflow_id,
        status: BatchStartItemStatus::Rejected,
        execution_id: execution_id.map(|exec| exec.to_string()),
        error: Some(error),
    }
}

/// The result of an item that found an open run. Postgres reports it as a
/// rejection that names the run.
fn duplicate(index: usize, workflow_id: &str, exec: ExecutionId) -> BatchStartItemResult {
    rejection(
        index,
        Some(workflow_id.to_string()),
        format!("workflow_id '{workflow_id}' already has an existing execution"),
        Some(exec),
    )
}

/// The start options of `item` under `workflow_id`.
fn item_options(item: &BatchStartItem, workflow_id: &str) -> SqliteResult<StartOptions> {
    // A batch item is a caller that can act on `Retry-After`, so a throttled
    // item meets the shedder before it takes a token or waits.
    let mut options = StartOptions::new().workflow_id(workflow_id).shed_on_load();
    options.context_headers.clone_from(&item.context_headers);
    options.priority = item.priority;
    options.fairness_key.clone_from(&item.fairness_key);
    match &item.search_attributes {
        None | Some(Value::Null) => {}
        Some(Value::Object(attrs)) => options.search_attributes.clone_from(attrs),
        Some(_) => {
            return Err(SqliteError::InvalidSearchAttribute(
                "search_attributes must be a JSON object".to_string(),
            ));
        }
    }
    check_options(&options)?;
    Ok(options)
}

/// Start one prepared item inside `tx` under `AllowDuplicate`. A fresh run
/// of a debounced type is refused with the Postgres text, and the caller
/// drops `tx`.
fn start_item_in_tx(
    tx: &Connection,
    policy: Option<&WorkflowPolicy>,
    workflow_name: &str,
    workflow_id: &str,
    item: Prepared,
    effects: &TerminalEffects<'_>,
    shedder: Option<&autumn_harvest::load_shed::LoadShedder>,
) -> SqliteResult<StartOutcome> {
    let debounced = policy.is_some_and(|p| p.admission().resolves_debounce(&item.input));
    let attrs = &item.options.search_attributes;
    let outcome = start_in_tx(
        tx,
        workflow_name,
        Some(workflow_id),
        item.input,
        WorkflowIdReusePolicy::AllowDuplicate,
        StartMatrix::Plain,
        FreshRun {
            config: &item.config,
            started_at: item.now,
            fields: RunFields {
                memo: None,
                search_attrs: (!attrs.is_empty()).then_some(attrs),
                context_headers: item.options.context_headers.as_ref(),
                ..RunFields::default()
            },
            input_check: None,
            admission: policy.map(crate::runtime::WorkflowPolicy::admission),
            frozen_keys: None,
            // A batch item is a fresh admission of a caller that can act on
            // `Retry-After`, so the shedder binds, as on Postgres.
            gated: Some(effects.gates),
            shed: shedder,
            mint: effects.mint,
            superseded: Fire::All(effects),
            metrics: effects.metrics,
        },
    )?;
    if outcome.created {
        if debounced {
            let refusal = HarvestError::DebounceFreshStart {
                workflow_name: workflow_name.to_string(),
                workflow_id: workflow_id.to_string(),
            };
            return Err(SqliteError::InvalidBatch(refusal.to_string()));
        }
        crate::store::stamp_start_source(
            tx,
            outcome.exec_id,
            autumn_harvest::types::StartSource::Batch.as_str(),
            None,
        )?;
    }
    Ok(outcome)
}

impl BatchStartReport {
    /// The answer to an atomic batch of `count` items whose pre-validation
    /// rejected the items `rejected`: the batch starts nothing.
    #[must_use]
    pub fn invalid(count: usize, rejected: Vec<BatchStartItemResult>) -> Self {
        Self::Rejected {
            message: format!(
                "{} of {count} items failed validation; no executions inserted (atomic=true)",
                rejected.len()
            ),
            rejected,
            retry_after_secs: None,
        }
    }
}

impl SqliteRuntime {
    /// Start each item of `request`. See the module documentation.
    ///
    /// An item `priority` and `fairness_key` go to its run, as on Postgres.
    /// A bad key, or a key on a throttled start, rejects the item. The run of an item
    /// keeps its `context_headers`, as on Postgres. An item
    /// `idempotency_key` is not read, as on Postgres. A workflow id makes a
    /// retry idempotent.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::BatchTooLarge`] for a batch over the item cap,
    /// or a persistence error that stops the batch. The error of one item
    /// is its result.
    pub fn batch_start(&mut self, request: &BatchStartRequest) -> SqliteResult<BatchStartReport> {
        let at: Vec<usize> = (0..request.items.len()).collect();
        self.batch_start_at(request, &at)
    }

    /// The pre-validation of `request`: one rejection for each item that
    /// fails its checks, in item order. It writes nothing.
    ///
    /// A caller that splits one batch over many files runs it over the
    /// whole batch first. An atomic batch with a rejection then starts
    /// nothing in any file. See [`BatchStartReport::invalid`].
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::BatchTooLarge`] for a batch over the item cap.
    pub fn batch_start_rejections(
        &self,
        request: &BatchStartRequest,
    ) -> SqliteResult<Vec<BatchStartItemResult>> {
        check_batch_size(request.items.len())?;
        Ok(request
            .items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| {
                self.pre_validate(item, request.atomic)
                    .map(|reason| rejection(index, item.workflow_id.clone(), reason, None))
            })
            .collect())
    }

    /// Start each item of `request`, as [`batch_start`](Self::batch_start)
    /// does. Item `i` is item `at[i]` of a larger batch, so each result and
    /// each message names `at[i]`.
    ///
    /// # Errors
    ///
    /// See [`batch_start`](Self::batch_start).
    ///
    /// # Panics
    ///
    /// Panics when `at` does not hold one index for each item.
    pub fn batch_start_at(
        &mut self,
        request: &BatchStartRequest,
        at: &[usize],
    ) -> SqliteResult<BatchStartReport> {
        self.refresh_own_run_defaults();
        assert_eq!(at.len(), request.items.len(), "one index for each item");
        let count = request.items.len();
        check_batch_size(count)?;
        let mut results = Vec::with_capacity(count);
        let mut planned = Vec::with_capacity(count);
        for (local, item) in request.items.iter().enumerate() {
            match self.pre_validate(item, request.atomic) {
                Some(reason) => {
                    results.push(rejection(at[local], item.workflow_id.clone(), reason, None));
                }
                // An item with no workflow id takes a planned id in a
                // claimed file, as the Postgres batch does. A failed mint
                // rejects the item only.
                None => match item.workflow_id.clone().map_or_else(
                    || {
                        self.id_mint()
                            .planned_workflow_id(&item.workflow_name)
                            .map(|id| id.unwrap_or_else(|| Uuid::new_v4().to_string()))
                    },
                    Ok,
                ) {
                    Ok(workflow_id) => planned.push((local, workflow_id)),
                    Err(error) => {
                        results.push(rejection(at[local], None, error.to_string(), None));
                    }
                },
            }
        }
        if request.atomic && !results.is_empty() {
            return Ok(BatchStartReport::invalid(count, results));
        }
        if request.atomic {
            return self.start_atomic(&request.items, planned, at);
        }
        for (local, workflow_id) in planned {
            let item = &request.items[local];
            let index = at[local];
            let result = match self.start_best_effort(item, &workflow_id) {
                Ok(ItemOutcome::Started(outcome)) if outcome.created => BatchStartItemResult {
                    index,
                    workflow_id: Some(workflow_id),
                    status: BatchStartItemStatus::Started,
                    execution_id: Some(outcome.exec_id.to_string()),
                    error: None,
                },
                Ok(ItemOutcome::Started(outcome)) => {
                    duplicate(index, &workflow_id, outcome.exec_id)
                }
                Ok(ItemOutcome::Deferred) => BatchStartItemResult {
                    index,
                    workflow_id: Some(workflow_id),
                    status: BatchStartItemStatus::Deferred,
                    execution_id: None,
                    error: None,
                },
                Err(error) => rejection(index, Some(workflow_id), error.to_string(), None),
            };
            results.push(result);
        }
        results.sort_by_key(|result| result.index);
        Ok(BatchStartReport::Results(results))
    }

    /// The Postgres pre-validation of one item, in memory. Returns the
    /// reason of a rejection.
    fn pre_validate(&self, item: &BatchStartItem, atomic: bool) -> Option<String> {
        // The start clones and checks each payload by recursion. So a payload
        // past the depth cap is refused before any other check.
        let deep = [
            ("workflow_input", item.input.as_ref()),
            ("search_attribute", item.search_attributes.as_ref()),
        ]
        .into_iter()
        .find(|(_, payload)| payload.is_some_and(nests_past_cap));
        if let Some((kind, _)) = deep {
            return Some(too_deep(kind).to_string());
        }
        let name = &item.workflow_name;
        let input = item.input.as_ref().unwrap_or(&Value::Null);
        let policy = self.workflow_policies.get(name);
        let admission = policy.as_ref().map(super::WorkflowPolicy::admission);
        if !self.workflows.contains_key(name) {
            return Some(format!("workflow '{name}' is not registered"));
        }
        if self.dag(name).is_some() {
            return Some(format!(
                "workflow '{name}' is a registered DAG; use POST /dags/{{name}}/trigger"
            ));
        }
        if item.workflow_id.as_deref() == Some("") {
            return Some("workflow_id must not be empty".to_string());
        }
        // A generated id cannot attach to a run, so the start is fresh.
        if item.workflow_id.is_none() && admission.is_some_and(|p| p.resolves_debounce(input)) {
            return Some(format!(
                "workflow '{name}' has a debounce policy and no workflow_id; a fresh \
                 debounced start must use POST /workflows/{name}/start"
            ));
        }
        // A throttle can defer, and an atomic batch cannot report a deferral.
        if atomic && admission.is_some_and(|p| p.resolves_throttle(input)) {
            return Some(format!(
                "workflow '{name}' has a start-throttle policy; a throttled start \
                 cannot be expressed atomically (it may durably defer rather than \
                 start or fail) — use POST /workflows/{name}/start or a non-atomic \
                 batch (atomic=false) instead"
            ));
        }
        // Check the key before any item starts, so an atomic batch with a
        // bad key inserts nothing, as on Postgres.
        if let Some(Err(error)) = item
            .fairness_key
            .as_deref()
            .map(autumn_harvest::queue_fairness::validate_fairness_key)
        {
            return Some(error.to_string());
        }
        // A throttled start can defer. Postgres refuses the explicit key
        // there, and this backend gives the same answer.
        if item.fairness_key.is_some() && admission.is_some_and(|p| p.resolves_throttle(input)) {
            return Some("fairness_key cannot be combined with a throttled start".to_string());
        }
        None
    }

    /// Start one item of a best-effort batch in its own transaction.
    fn start_best_effort(
        &mut self,
        item: &BatchStartItem,
        workflow_id: &str,
    ) -> SqliteResult<ItemOutcome> {
        let name = item.workflow_name.as_str();
        let input = item.input.as_ref().unwrap_or(&Value::Null);
        let policy = self.workflow_policies.get(name);
        let admission = policy.as_ref().map(super::WorkflowPolicy::admission);
        if admission.is_some_and(|p| p.resolves_throttle(input)) {
            if admission.is_some_and(|p| p.resolves_debounce(input)) {
                return Err(SqliteError::InvalidBatch(
                    "start throttle is mutually exclusive with debounce".to_string(),
                ));
            }
            let options = item_options(item, workflow_id)?;
            return match self.admit_batch_start(name, input.clone(), options)? {
                Admission::Started(outcome) => {
                    if outcome.created {
                        crate::store::stamp_start_source(
                            &self.conn,
                            outcome.exec_id,
                            autumn_harvest::types::StartSource::Batch.as_str(),
                            None,
                        )?;
                    }
                    Ok(ItemOutcome::Started(outcome))
                }
                Admission::Debounced(_) | Admission::Batched(_) | Admission::Throttled(_) => {
                    Ok(ItemOutcome::Deferred)
                }
            };
        }
        let prepared = self.prepare_batch_item(item, workflow_id)?;
        let tx = self.conn.transaction()?;
        let outcome = start_item_in_tx(
            &tx,
            self.workflow_policies.get(name).as_ref(),
            name,
            workflow_id,
            prepared,
            &super::completion::terminal_effects!(self),
            self.load_shedder.as_deref(),
        )?;
        tx.commit()?;
        // A start can seal an overdue prior, and its cascade can seal
        // descendants.
        self.forget_sealed_strikes()?;
        Ok(ItemOutcome::Started(outcome))
    }

    /// The checks of one item before its transaction: the options, the
    /// input cap and the seal of an overdue prior.
    fn prepare_batch_item(
        &mut self,
        item: &BatchStartItem,
        workflow_id: &str,
    ) -> SqliteResult<Prepared> {
        let name = item.workflow_name.as_str();
        let input = item.input.clone().unwrap_or(Value::Null);
        let options = item_options(item, workflow_id)?;
        self.check_start(name, &input)?;
        if !workflow_id.trim().is_empty() {
            self.seal_key_if_overdue(name, workflow_id)?;
        }
        let now = (self.now_fn)().as_millisecond();
        let config = self.start_config(name, now)?.with_claim_order(
            options.priority.unwrap_or_default().as_i32(),
            options.fairness_key.as_deref(),
        );
        Ok(Prepared {
            input,
            options,
            config,
            now,
        })
    }

    /// Start each planned item of an atomic batch in one transaction.
    ///
    /// Item `i` of `items` reports the index `at[i]`.
    fn start_atomic(
        &mut self,
        items: &[BatchStartItem],
        planned: Vec<(usize, String)>,
        at: &[usize],
    ) -> SqliteResult<BatchStartReport> {
        let aborted =
            |index: usize, workflow_id: &str, error: &SqliteError| BatchStartReport::Rejected {
                message: format!("atomic batch aborted: item {index} failed: {error}"),
                rejected: vec![rejection(
                    index,
                    Some(workflow_id.to_string()),
                    error.to_string(),
                    None,
                )],
                retry_after_secs: match error {
                    SqliteError::LoadShed {
                        retry_after_secs, ..
                    } => Some(*retry_after_secs),
                    _ => None,
                },
            };
        let mut prepared = Vec::with_capacity(planned.len());
        for (local, workflow_id) in planned {
            match self.prepare_batch_item(&items[local], &workflow_id) {
                Ok(item) => prepared.push((local, workflow_id, item)),
                Err(error) => return Ok(aborted(at[local], &workflow_id, &error)),
            }
        }
        if let Some(report) = self.shed_atomic(items.len(), items, &prepared, at)? {
            return Ok(report);
        }
        let mut results = Vec::with_capacity(prepared.len());
        let tx = self.conn.transaction()?;
        for (local, workflow_id, item) in prepared {
            let name = items[local].workflow_name.as_str();
            let index = at[local];
            let started = start_item_in_tx(
                &tx,
                self.workflow_policies.get(name).as_ref(),
                name,
                &workflow_id,
                item,
                &super::completion::terminal_effects!(self),
                self.load_shedder.as_deref(),
            );
            // Each return before the commit drops `tx`, so it rolls back
            // each earlier item.
            match started {
                Ok(outcome) if outcome.created => results.push(BatchStartItemResult {
                    index,
                    workflow_id: Some(workflow_id),
                    status: BatchStartItemStatus::Started,
                    execution_id: Some(outcome.exec_id.to_string()),
                    error: None,
                }),
                Ok(outcome) => {
                    return Ok(BatchStartReport::Rejected {
                        message: format!(
                            "atomic batch aborted: item {index} has an existing execution \
                             for workflow_id '{workflow_id}'"
                        ),
                        rejected: vec![duplicate(index, &workflow_id, outcome.exec_id)],
                        retry_after_secs: None,
                    });
                }
                Err(error) => return Ok(aborted(index, &workflow_id, &error)),
            }
        }
        tx.commit()?;
        self.forget_sealed_strikes()?;
        results.sort_by_key(|result| result.index);
        Ok(BatchStartReport::Results(results))
    }
}

impl SqliteRuntime {
    /// The answer of an atomic batch when load shedding refuses one or more
    /// of its `prepared` items, as on Postgres. `None` when no item sheds.
    ///
    /// An item whose key has a live run is left out: it creates no run.
    /// Each other item meets the admission gates first, so an item that a gate
    /// and the shedder both refuse gets the gate error. The answer is `429`
    /// with `Retry-After` only when each refused item sheds. A gate block
    /// keeps the conflict answer, so a caller does not retry an operator
    /// block.
    ///
    /// Each item is checked before the transaction, so the answer names
    /// every refused item. The checks in the transaction still decide: a
    /// queue that trips after this check aborts the batch there.
    fn shed_atomic(
        &self,
        count: usize,
        items: &[BatchStartItem],
        prepared: &[(usize, String, Prepared)],
        at: &[usize],
    ) -> SqliteResult<Option<BatchStartReport>> {
        let Some(shedder) = self.load_shedder.as_deref() else {
            return Ok(None);
        };
        let mut rejected = Vec::new();
        let mut blocked = Vec::new();
        let mut last = None;
        for (local, workflow_id, item) in prepared {
            let name = items[*local].workflow_name.as_str();
            // An item whose key has a live run admits no run. The gates and
            // the shedder do not bind it, as on Postgres. The transaction
            // reports it as an existing execution.
            if !workflow_id.trim().is_empty()
                && crate::store::find_active_execution_by_key(&self.conn, name, workflow_id)?
                    .is_some()
            {
                continue;
            }
            let queue = item.config.queue();
            let run = super::admission::gate::NewRun {
                workflow_name: name,
                queue,
                owner: self.gate_owner(name),
            };
            let gate = super::admission::gate::blocking_gate(
                &self.conn,
                super::admission::gate::gate_source!(self),
                run,
                super::admission::gate::OnUnread::Refuse,
            )?;
            if let Some(gate) = gate {
                let error = SqliteError::AdmissionBlocked {
                    gate_id: gate.id.0,
                    reason: gate.reason.clone(),
                };
                blocked.push((at[*local], workflow_id.clone(), error, gate));
                continue;
            }
            let checked = super::admission::gate::shed(Some(shedder), &*self.metrics, queue);
            if let Err(error @ SqliteError::LoadShed { .. }) = checked {
                rejected.push(rejection(
                    at[*local],
                    Some(workflow_id.clone()),
                    error.to_string(),
                    None,
                ));
                last = Some(error);
            }
        }
        let Some(SqliteError::LoadShed {
            queue,
            retry_after_secs,
            ..
        }) = last
        else {
            // No item sheds. The transaction reports a gate block, as
            // before, and counts it there.
            return Ok(None);
        };
        if blocked.is_empty() {
            return Ok(Some(BatchStartReport::Rejected {
                message: format!(
                    "{} of {count} items shed on queue '{queue}'; no executions inserted \
                     (atomic=true)",
                    rejected.len()
                ),
                rejected,
                retry_after_secs: Some(retry_after_secs),
            }));
        }
        // A gate blocks at least one item. The batch gets the conflict
        // answer, and each refused item is named, as on Postgres.
        for (index, workflow_id, error, gate) in blocked {
            super::admission::gate::count_block(&*self.metrics, &gate);
            rejected.push(rejection(index, Some(workflow_id), error.to_string(), None));
        }
        rejected.sort_by_key(|item| item.index);
        Ok(Some(BatchStartReport::Rejected {
            message: format!(
                "{} of {count} items blocked by admission gate; no executions inserted \
                 (atomic=true)",
                rejected.len()
            ),
            rejected,
            retry_after_secs: None,
        }))
    }
}

/// Refuse a batch of `count` items over the item cap.
fn check_batch_size(count: usize) -> SqliteResult<()> {
    if count > DEFAULT_BATCH_START_MAX_ITEMS {
        return Err(SqliteError::BatchTooLarge(format!(
            "batch contains {count} items; max_items_per_batch is \
             {DEFAULT_BATCH_START_MAX_ITEMS}"
        )));
    }
    Ok(())
}

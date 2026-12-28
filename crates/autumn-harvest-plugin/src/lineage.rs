//! Recursive cross-shard execution lineage tree (issue #621).
//!
//! A saga or fan-out workflow can spawn children that spawn grandchildren.
//! A DLQ/stuck alert then lands with a single execution id and no map of the
//! family. Before this module, the only relationship primitive was
//! [`store::load_workflow_children`](autumn_harvest::store::load_workflow_children).
//! It returns **direct** children from a **single shard**. That is doubly
//! insufficient for triage: a spawned child gets a fresh rendezvous-hashed
//! [`ExecutionId`] and can land on a *different* shard than its parent.
//!
//! This module owns the **pure** half of the answer: a bounded, cycle-safe
//! frontier walk ([`LineageWalk`]) plus the nesting/summarisation of its result.
//! The async cross-shard fan-out that feeds it lives in
//! [`crate::api::build_lineage_report`]. It drives the walk level by level
//! over [`iter_shards`](crate::state::HarvestDbPool::iter_shards).
//!
//! ## Why the walk is a state machine rather than a recursive `async fn`
//!
//! Splitting "decide what to admit" from "go fetch it" keeps every bound
//! unit-testable without a database. The bounds are node budget, depth cap,
//! cycle rejection and deterministic truncation order. The split also keeps
//! the DB layer to two batched queries per level (`parent_id = ANY($1)` plus
//! one existence probe), not one query per parent per shard.
//!
//! ## Bounds
//!
//! - `max_depth` (default [`DEFAULT_LINEAGE_MAX_DEPTH`]) caps recursion depth.
//! - `max_nodes` (default [`DEFAULT_LINEAGE_MAX_NODES`]) caps total nodes,
//!   **including the root**.
//!
//! Hitting either sets `truncated: true` with a machine-readable
//! [`TruncationReason`], never a silent cap. The report names the parents
//! whose subtrees were dropped, so an operator can re-root the call there.
//!
//! ## Consistency
//!
//! Shards are read independently, so a tree may be marginally time-skewed
//! across shards. A child on shard B may be observed a few milliseconds after
//! its parent on shard A. That is acceptable for incident triage and is
//! documented on the endpoint. There is no cross-shard transaction.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::store::{AwaitMode, LineageChildRow, WorkflowChildRow};
use autumn_harvest::types::{ExecutionId, ParentClosePolicy};
use jiff::Timestamp;
use serde::Serialize;

use crate::api::KNOWN_WORKFLOW_STATES;
use crate::shard_fanout::{FanoutStatus, UnavailableShard};

/// Default recursion depth cap (issue #621 AC).
pub const DEFAULT_LINEAGE_MAX_DEPTH: u8 = 20;
/// Default total-node cap, including the root (issue #621 AC).
pub const DEFAULT_LINEAGE_MAX_NODES: usize = 1000;
/// Hard ceiling on the caller-supplied `max_depth`.
///
/// A bound is what stops one triage call from turning into an unbounded scan,
/// so the *caller-supplied* bound is itself bounded.
pub const LINEAGE_MAX_DEPTH_CEILING: u8 = 50;
/// Hard ceiling on the caller-supplied `max_nodes`.
pub const LINEAGE_MAX_NODES_CEILING: usize = 10_000;
/// Cap on how many dropped-subtree parent ids are echoed in a truncated response.
///
/// A pathologically wide truncation must not itself produce an unbounded
/// response body. Overflow is reported by `truncated_parents_capped`.
pub const TRUNCATED_PARENTS_CAP: usize = 100;

/// Why a lineage walk stopped early.
///
/// Additive-only: new variants may be appended, but these two must never be
/// removed or renamed — a CI/alerting consumer keys on the wire string.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TruncationReason {
    /// The walk reached `max_depth` and at least one leaf provably has
    /// children that were not fetched.
    MaxDepth,
    /// The walk exhausted the `max_nodes` budget.
    MaxNodes,
}

/// Caller-supplied (or defaulted) bounds for one lineage walk.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize)]
pub struct LineageLimits {
    /// Maximum recursion depth below the requested root.
    pub max_depth: u8,
    /// Maximum total nodes in the returned tree, **including** the root.
    pub max_nodes: usize,
}

impl Default for LineageLimits {
    fn default() -> Self {
        Self {
            max_depth: DEFAULT_LINEAGE_MAX_DEPTH,
            max_nodes: DEFAULT_LINEAGE_MAX_NODES,
        }
    }
}

impl LineageLimits {
    /// Validate caller-supplied bounds, falling back to the documented
    /// defaults when absent.
    ///
    /// Out-of-range values are **rejected**, not clamped. The response echoes
    /// the `limits` it applied, and a silent clamp would make that echo lie
    /// about what the operator asked for.
    ///
    /// # Errors
    ///
    /// Returns a human-readable message naming the offending bound, which the
    /// HTTP layer surfaces as `400 Bad Request`.
    pub fn parse(max_depth: Option<u32>, max_nodes: Option<u32>) -> Result<Self, String> {
        let max_depth = match max_depth {
            None => DEFAULT_LINEAGE_MAX_DEPTH,
            Some(d) => {
                let ceiling = u32::from(LINEAGE_MAX_DEPTH_CEILING);
                if d == 0 || d > ceiling {
                    return Err(format!("max_depth must be between 1 and {ceiling}"));
                }
                u8::try_from(d).unwrap_or(LINEAGE_MAX_DEPTH_CEILING)
            }
        };
        let max_nodes = match max_nodes {
            None => DEFAULT_LINEAGE_MAX_NODES,
            Some(n) => {
                let ceiling = u32::try_from(LINEAGE_MAX_NODES_CEILING).unwrap_or(u32::MAX);
                if n == 0 || n > ceiling {
                    return Err(format!("max_nodes must be between 1 and {ceiling}"));
                }
                usize::try_from(n).unwrap_or(LINEAGE_MAX_NODES_CEILING)
            }
        };
        Ok(Self {
            max_depth,
            max_nodes,
        })
    }
}

/// One execution in the returned lineage tree.
#[derive(Debug, Clone, Serialize)]
pub struct LineageNode {
    /// This execution's id — the handle every other management route takes.
    pub execution_id: String,
    /// Registered workflow type name.
    pub workflow_name: String,
    /// Caller-supplied business workflow id.
    pub workflow_id: String,
    /// Raw persisted state (`RUNNING`, `FAILED`, …), matching the `state=`
    /// filter vocabulary of `GET /workflows`.
    pub state: String,
    /// When this execution started.
    pub started_at: Timestamp,
    /// When this execution reached a terminal state; `null` while it is live.
    pub closed_at: Option<Timestamp>,
    /// The parent that spawned this execution. `null` for a top-level run; a
    /// non-null value on the tree's own root means the operator re-rooted at a
    /// mid-tree node.
    pub parent_id: Option<String>,
    /// Distance below the tree's root. The root is always `0`, even when it is
    /// itself somebody's child.
    pub depth: u8,
    /// Shard this row was read from.
    pub shard_id: i32,
    /// Spawn relationship: `awaited` (the parent suspended on this child) or
    /// `detached` (the parent did not suspend).
    pub await_mode: AwaitMode,
    /// For a detached child, the policy applied when the parent closes.
    /// `null` for awaited children.
    pub parent_close_policy: Option<String>,
    /// Direct children, oldest-first. Empty for a leaf — never `null`.
    pub children: Vec<Self>,
}

/// Compact root identity echoed by the `?summary=true` response.
///
/// A summary caller still knows *whose* roll-up this is. It also gets the
/// root's own state, which the descendant counts exclude.
#[derive(Debug, Clone, Serialize)]
pub struct LineageRootRef {
    /// The root execution's id.
    pub execution_id: String,
    /// The root's registered workflow type name.
    pub workflow_name: String,
    /// The root's business workflow id.
    pub workflow_id: String,
    /// The root's own state — **not** included in `counts`.
    pub state: String,
}

/// Full nested lineage tree (the default response body).
#[derive(Debug, Clone, Serialize)]
pub struct LineageTreeReport {
    /// The requested execution, with its descendants nested beneath it.
    pub root: LineageNode,
    /// Total nodes in the tree, including the root.
    pub node_count: usize,
    /// Deepest level actually returned (`0` for a leaf root).
    pub max_depth_reached: u8,
    /// `true` when a bound stopped the walk before the tree was complete.
    pub truncated: bool,
    /// Which bound stopped the walk; `null` when `truncated` is false.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub truncation_reason: Option<TruncationReason>,
    /// Execution ids of nodes in the returned tree whose child subtrees were
    /// dropped. Re-root the call at one of these to continue the walk.
    ///
    /// Every id listed **provably** has children: observed and dropped for
    /// budget, or confirmed by the existence probe. A childless leaf is never
    /// named, so an operator never chases a subtree that does not exist.
    /// On a `max_nodes` truncation the list may be *incomplete*: a
    /// parent whose children all fell beyond the per-shard fetch window is not
    /// observed. `truncated` is the authoritative "this tree is incomplete"
    /// signal; this list is the actionable, bounded subset.
    pub truncated_parent_ids: Vec<String>,
    /// `true` when more than [`TRUNCATED_PARENTS_CAP`] parents were dropped and
    /// the list above was capped.
    pub truncated_parents_capped: bool,
    /// The bounds actually applied to this walk.
    pub limits: LineageLimits,
    /// Cross-shard completeness of the read (issue #756). A `partial` tree is
    /// missing whatever lives on the unavailable shards.
    pub status: FanoutStatus,
    /// Shards that could not be read, named with a reason. Empty when
    /// `status == complete`.
    pub unavailable_shards: Vec<UnavailableShard>,
    /// Execution ids of tree nodes with a child **demoted into a retention
    /// summary** (issue #752).
    ///
    /// The tree omits that child and anything beneath it.
    ///
    /// Empty on the default configuration: tiered summary retention is opt-in,
    /// and with it off there are no summary rows to omit. When it is on, a
    /// terminal child can be collected independently of its still-live parent.
    /// So `truncated == false` and `status == complete` alone do NOT mean every
    /// descendant is present. Check this list too. The demoted rows remain
    /// readable via `GET /workflows/summaries`.
    ///
    /// Only the *nearest live ancestor* of omitted lineage is named; a summary
    /// child's own children are not enumerated.
    pub retained_summary_parent_ids: Vec<String>,
}

/// Per-state descendant roll-up (the `?summary=true` response body).
#[derive(Debug, Clone, Serialize)]
pub struct LineageSummaryReport {
    /// Identity (and own state) of the subtree's root.
    pub root: LineageRootRef,
    /// Per-state **descendant** counts, keyed by the lowercased state name.
    /// Every state in the management API's known-state vocabulary is always
    /// present (at `0` when absent), so a client can index without a presence
    /// check. The root itself is not counted.
    pub counts: BTreeMap<String, i64>,
    /// Total descendants (== the sum of `counts`), excluding the root.
    pub total_descendants: usize,
    /// Deepest level reached, as in the tree response.
    pub max_depth_reached: u8,
    /// `true` when a bound stopped the walk before the subtree was complete —
    /// so the counts below are a lower bound.
    pub truncated: bool,
    /// Which bound stopped the walk; `null` when `truncated` is false.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub truncation_reason: Option<TruncationReason>,
    /// Dropped-subtree parents, as in the tree response.
    pub truncated_parent_ids: Vec<String>,
    /// `true` when the list above was capped.
    pub truncated_parents_capped: bool,
    /// The bounds actually applied.
    pub limits: LineageLimits,
    /// Cross-shard completeness of the read (issue #756).
    pub status: FanoutStatus,
    /// Shards that could not be read.
    pub unavailable_shards: Vec<UnavailableShard>,
    /// Execution ids of tree nodes with a child **demoted into a retention
    /// summary** (issue #752).
    ///
    /// The tree omits that child and anything beneath it.
    ///
    /// Empty on the default configuration: tiered summary retention is opt-in,
    /// and with it off there are no summary rows to omit. When it is on, a
    /// terminal child can be collected independently of its still-live parent.
    /// So `truncated == false` and `status == complete` alone do NOT mean every
    /// descendant is present. Check this list too. The demoted rows remain
    /// readable via `GET /workflows/summaries`.
    ///
    /// Only the *nearest live ancestor* of omitted lineage is named; a summary
    /// child's own children are not enumerated.
    pub retained_summary_parent_ids: Vec<String>,
}

/// Project a lineage row into the tree's **root** node.
///
/// The node has depth `0` and no children yet. It keeps its own `parent_id`,
/// so a mid-tree re-root is visible as such.
#[must_use]
pub fn lineage_root_node(row: &LineageChildRow) -> LineageNode {
    LineageNode {
        execution_id: row.exec_id.to_string(),
        workflow_name: row.workflow_name.clone(),
        workflow_id: row.workflow_id.clone(),
        state: row.state.clone(),
        started_at: row.started_at,
        closed_at: row.completed_at,
        parent_id: row.parent_id.map(|p| p.to_string()),
        depth: 0,
        shard_id: row.shard_id,
        await_mode: row.await_mode,
        parent_close_policy: row.parent_close_policy.map(|p| p.as_str().to_string()),
        children: Vec::new(),
    }
}

/// Project the requested root's full execution row into the lineage row shape,
/// so the root and its descendants are built by exactly one code path.
#[must_use]
pub fn root_row_from_execution(execution: &WorkflowExecution) -> LineageChildRow {
    let parent_close_policy = execution
        .parent_close_policy
        .as_deref()
        .and_then(|s| s.parse().ok());
    LineageChildRow {
        exec_id: ExecutionId::from_uuid(execution.id),
        parent_id: execution.parent_id.map(ExecutionId::from_uuid),
        workflow_name: execution.workflow_name.clone(),
        workflow_id: execution.workflow_id.clone(),
        state: execution.state.clone(),
        started_at: execution.started_at,
        completed_at: execution.completed_at,
        shard_id: execution.shard_id,
        // Same derivation as the batch loader: a detached child is exactly one
        // carrying a parent-close policy.
        await_mode: if parent_close_policy.is_some() {
            AwaitMode::Detached
        } else {
            AwaitMode::Awaited
        },
        parent_close_policy,
    }
}

/// The most rows that one level of a walk reads from one shard, for each
/// kind of child row.
///
/// The window is one row past the remaining budget. So an overflow row
/// reaches [`LineageWalk::admit_level`], which names its parent. Each backend
/// passes the window as the SQL `LIMIT` of the child runs and of the relay
/// rows that wait for their start. A full window may hide cut rows, so the
/// caller then calls [`LineageWalk::note_saturated_fetch_window`].
///
/// Without the window, one parent with a large relay backlog makes a small
/// tree read load and sort that whole backlog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchWindow(usize);

impl FetchWindow {
    /// The most rows of one kind that one shard gives at one level.
    #[must_use]
    pub const fn rows(self) -> usize {
        self.0
    }

    /// The window as a Postgres `LIMIT` bind.
    #[must_use]
    pub fn sql_limit(self) -> i64 {
        i64::try_from(self.0).unwrap_or(i64::MAX)
    }

    /// The window as a SQLite `LIMIT` bind.
    #[must_use]
    pub fn sqlite_limit(self) -> u32 {
        u32::try_from(self.0).unwrap_or(u32::MAX)
    }

    /// Whether `read` rows fill the window. The SQL `LIMIT` may then have
    /// cut rows that the walk never saw.
    #[must_use]
    pub const fn is_full(self, read: usize) -> bool {
        read >= self.0
    }

    /// The window of a children page of `limit` rows: one row past the
    /// page. The extra row tells the page that a next page exists.
    #[must_use]
    pub const fn for_page(limit: usize) -> Self {
        Self(limit.saturating_add(1))
    }
}

/// Bounded, cycle-safe frontier walk over `parent_id` edges.
///
/// The caller drives it level by level. Fetch the current frontier's children
/// across shards and hand them to [`admit_level`](Self::admit_level). Repeat
/// with the returned next frontier until it is empty or the depth cap is
/// reached. Also stop when [`is_exhausted`](Self::is_exhausted) reports that
/// the node budget is spent.
/// Then probe that final, unexpanded frontier for surviving children, feed the
/// answer to [`record_probe_result`](Self::record_probe_result), and
/// [`finish`](Self::finish).
#[derive(Debug)]
pub struct LineageWalk {
    limits: LineageLimits,
    /// The chosen root. Held so [`admitted_ids`](Self::admitted_ids) can
    /// reconstruct exactly the id set the response carries without consulting
    /// `visited`, which also holds budget-rejected ids.
    root_id: uuid::Uuid,
    /// Every id ever *seen* (root included). This is the cycle/duplicate
    /// guard: an id is considered at most once, so a malformed `parent_id`
    /// loop terminates instead of recursing forever. It is a superset of the
    /// returned tree, because a budget-rejected row stays marked here. Do not
    /// use it to enumerate the response's nodes.
    visited: HashSet<uuid::Uuid>,
    /// Admitted descendant rows, in admission order.
    nodes: Vec<LineageChildRow>,
    /// Ids admitted at the most recent level — the leaves the walk never
    /// expanded, and therefore the existence probe's input.
    /// Parents whose children were observed and dropped for budget, plus any
    /// the probe confirmed. Sorted/deduped by the `BTreeSet`.
    dropped_parents: BTreeSet<uuid::Uuid>,
    /// Nodes confirmed to have a retention-summarised child omitted from the
    /// tree (issue #752). Sorted/deduped by the `BTreeSet`.
    retained_summary_parents: BTreeSet<uuid::Uuid>,
    reason: Option<TruncationReason>,
    max_depth_reached: u8,
}

impl LineageWalk {
    /// Start a walk rooted at `root_id`.
    ///
    /// `visited` and `nodes` start unsized. `limits.max_nodes` is the
    /// walk's hard *ceiling* -- an operator-accepted request can set it as
    /// high as `LINEAGE_MAX_NODES_CEILING`. It is not a prediction of this
    /// walk's actual size, and most triage calls target a small or leaf
    /// family. A reservation of the whole ceiling up front here would make
    /// every sparse walk pay for the rare wide one. Both collections
    /// instead grow incrementally, right-sized per level, in
    /// [`admit_level`](Self::admit_level).
    #[must_use]
    pub fn new(root_id: ExecutionId, limits: LineageLimits) -> Self {
        let mut visited = HashSet::new();
        visited.insert(root_id.as_uuid());
        Self {
            limits,
            root_id: root_id.as_uuid(),
            visited,
            nodes: Vec::new(),
            dropped_parents: BTreeSet::new(),
            retained_summary_parents: BTreeSet::new(),
            reason: None,
            max_depth_reached: 0,
        }
    }

    /// Total nodes admitted so far, including the root.
    #[must_use]
    pub const fn node_count(&self) -> usize {
        self.nodes.len() + 1
    }

    /// How many more nodes may be admitted before the budget is spent.
    #[must_use]
    pub const fn remaining_budget(&self) -> usize {
        self.limits.max_nodes.saturating_sub(self.node_count())
    }

    /// The read window of the next level. See [`FetchWindow`].
    #[must_use]
    pub const fn fetch_window(&self) -> FetchWindow {
        FetchWindow(self.remaining_budget().saturating_add(1))
    }

    /// `true` when no further node may be admitted.
    #[must_use]
    pub const fn is_exhausted(&self) -> bool {
        self.remaining_budget() == 0
    }

    /// `true` when a bound has stopped the walk short of a complete tree.
    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.reason.is_some()
    }

    /// Which bound stopped the walk, if any.
    #[must_use]
    pub const fn truncation_reason(&self) -> Option<TruncationReason> {
        self.reason
    }

    /// Parents whose subtrees were dropped, as raw uuids.
    #[must_use]
    pub fn dropped_parent_ids(&self) -> Vec<uuid::Uuid> {
        self.dropped_parents.iter().copied().collect()
    }

    /// Admit one level's discovered rows and return the next frontier.
    ///
    /// Rows arrive per-shard, so they are re-sorted `(started_at, exec_id)`
    /// before any budget cut. Otherwise the rows that survive a truncation
    /// depend on shard iteration order, and identical calls return different
    /// trees.
    pub fn admit_level(&mut self, depth: u8, mut rows: Vec<LineageChildRow>) -> Vec<uuid::Uuid> {
        rows.sort_by(|a, b| {
            a.started_at
                .cmp(&b.started_at)
                .then_with(|| a.exec_id.as_uuid().cmp(&b.exec_id.as_uuid()))
        });

        // Every row is at least attempted against `visited` -- even a
        // duplicate or a budget-rejected one is inserted there. So
        // `rows.len()` bounds how much `visited` can grow this call. Sizing
        // from this level's own batch is deliberate, not from
        // `limits.max_nodes`. A reservation of the walk's whole ceiling up
        // front would make a sparse walk pay for the rare wide one.
        self.visited.reserve(rows.len());

        // `next` only grows for rows actually admitted, which can never
        // exceed the live budget. So it is capped by `remaining_budget()`,
        // not by `rows.len()` alone. A multi-shard caller can merge
        // `remaining_budget + 1` rows per shard into one `rows` batch. The
        // fetch-window sentinel `note_saturated_fetch_window` documents
        // this. So `rows.len()` alone can run well past what this call
        // could ever admit. `next` is fresh every call,
        // never reused across levels. So a single `with_capacity` here
        // costs one allocation for its whole lifetime, no regrowth.
        //
        // `self.nodes`, in contrast, is NOT sized here despite growing for
        // exactly the same rows `next` does. `self.nodes` persists across
        // every `admit_level` call for the whole walk. A `reserve` on it
        // here interacts badly with `Vec`'s amortized doubling. Each level
        // that must grow jumps to double *whatever `self.nodes`' capacity
        // already was*, not to this level's own small top-up. Those jumps
        // do not line up with the walk's real total. The dhat artifacts of
        // this page measure it. On this harness's 9-level, 999-row shape, reserving
        // `self.nodes` per level left it at capacity 1776 for 999 rows
        // (23,398,800 bytes at this allocation site). Plain `push`-driven
        // growth's capacity 1024 (13,899,200 bytes) does better. That is a
        // regression, not a saving, at the exact site this fix's first
        // cut claimed as a win. `self.nodes` is left growing from `push`
        // alone, same as `by_parent` above and for the same reason: no
        // reservation beats guessing wrong.
        let admittable = rows.len().min(self.remaining_budget());
        let mut next = Vec::with_capacity(admittable);
        for row in rows {
            let uuid = row.exec_id.as_uuid();
            // Cycle/duplicate guard. Also rejects a self-parent row (the root
            // is pre-seeded) and the same row surfacing from two shards.
            if !self.visited.insert(uuid) {
                continue;
            }
            if self.is_exhausted() {
                // Over budget: keep scanning (rather than breaking) so every
                // observed dropped parent is named, not just the first.
                //
                // The id stays in `visited`. Exhaustion is monotone: once
                // `is_exhausted()` is true, it never becomes false again.
                // So no admission can follow a rejection. The marked id still
                // keeps a duplicate of a rejected row out if that invariant
                // is ever relaxed.
                self.reason.get_or_insert(TruncationReason::MaxNodes);
                if let Some(parent) = row.parent_id {
                    self.dropped_parents.insert(parent.as_uuid());
                }
                continue;
            }
            next.push(uuid);
            self.nodes.push(row);
        }

        if !next.is_empty() {
            self.max_depth_reached = self.max_depth_reached.max(depth);
        }
        next
    }

    /// Record which unexpanded leaves provably have children.
    ///
    /// Only ids returned by the probe are named as dropped subtrees, so a
    /// childless leaf is never reported as truncated. An empty result is the
    /// signal that the walk genuinely finished — it must not truncate.
    ///
    /// The live budget decides which bound to blame; it is not assumed to be
    /// the depth cap. A level can spend the budget *exactly* and still be what
    /// stopped the walk. No row is rejected then, so `admit_level` sets no
    /// reason. Blaming `max_depth` there would send an operator to raise a
    /// bound that was nowhere near its limit.
    pub fn record_probe_result(&mut self, parents_with_children: &[uuid::Uuid]) {
        if parents_with_children.is_empty() {
            return;
        }
        let bound = if self.is_exhausted() {
            TruncationReason::MaxNodes
        } else {
            TruncationReason::MaxDepth
        };
        // `get_or_insert` preserves a verdict already set by a budget-rejected
        // row: that bound terminated the walk first, so it stays reported.
        self.reason.get_or_insert(bound);
        self.dropped_parents
            .extend(parents_with_children.iter().copied());
    }

    /// Record nodes whose children were demoted into retention summaries
    /// (issue #752) and are therefore absent from the tree.
    ///
    /// Deliberately **not** a truncation: no bound was hit. Re-rooting the walk
    /// at one of these ids would not surface the omitted rows, because they
    /// are not in `harvest_workflow_executions` at all. It is a separate, additive
    /// incompleteness signal so the response cannot imply a completeness it
    /// does not have.
    pub fn record_retained_summary_parents(&mut self, parents: &[uuid::Uuid]) {
        self.retained_summary_parents
            .extend(parents.iter().copied());
    }

    /// Ids present in the returned tree, root included.
    ///
    /// They are the probe input for retained summary children, which can hang
    /// off *any* node in the tree, not just an unexpanded leaf.
    ///
    /// Derived from `root_id` + [`nodes`](Self::nodes), i.e. exactly what
    /// [`finish`](Self::finish) assembles into the response, and deliberately
    /// **not** from `visited`. `visited` is the cycle/duplicate guard and is a
    /// strict superset. `admit_level` inserts an id there *before* the budget
    /// check, and it leaves a budget-rejected id in place on purpose. Probing that
    /// superset would let `retained_summary_parent_ids` name a node the caller
    /// cannot find in the tree it was handed, breaking the field's contract.
    #[must_use]
    pub fn admitted_ids(&self) -> Vec<uuid::Uuid> {
        let mut ids = Vec::with_capacity(self.nodes.len() + 1);
        ids.push(self.root_id);
        ids.extend(self.nodes.iter().map(|n| n.exec_id.as_uuid()));
        ids
    }

    /// Note that a shard's fetch window came back full.
    ///
    /// `fetch_limit` is `remaining_budget + 1` precisely so an overflow row is
    /// *observed* and its parent named. The cycle/duplicate guard defeats that
    /// sentinel when it drops a row in the window. That row consumes a slot
    /// without consuming budget, so the SQL `LIMIT` may have cut real rows that
    /// were never seen. So a saturated window with no budget rejection is a
    /// `MaxNodes` truncation. Over-reporting sends an operator to re-root
    /// needlessly. Under-reporting is the silent cap the bounds exist to prevent.
    pub fn note_saturated_fetch_window(&mut self) {
        self.reason.get_or_insert(TruncationReason::MaxNodes);
    }

    /// Nest the admitted rows beneath `root` and produce the report.
    ///
    /// `status`/`unavailable_shards` default to a complete read; the async
    /// driver overwrites them via [`LineageTreeReport`]'s public fields.
    #[must_use]
    pub fn finish(self, root: LineageNode) -> LineageTreeReport {
        let node_count = self.node_count();
        let max_depth_reached = self.max_depth_reached;
        let truncated = self.truncated();
        let truncation_reason = self.reason;

        let all_dropped: Vec<uuid::Uuid> = self.dropped_parents.iter().copied().collect();
        let truncated_parents_capped = all_dropped.len() > TRUNCATED_PARENTS_CAP;
        let truncated_parent_ids: Vec<String> = all_dropped
            .into_iter()
            .take(TRUNCATED_PARENTS_CAP)
            .map(|u| ExecutionId::from_uuid(u).to_string())
            .collect();

        // Group by parent, then walk down from the root. Recursion depth is
        // bounded by `max_depth` (≤ LINEAGE_MAX_DEPTH_CEILING), so this cannot
        // overflow the stack.
        //
        // Left growing from empty, deliberately. `self.nodes.len()` bounds
        // the number of distinct parents -- every row has at most one.
        // That bound can be extremely loose, though. A broad, shallow tree
        // has many children directly under one parent -- exactly the wide
        // fan-out shape this endpoint exists for. Such a tree has
        // `self.nodes.len()` rows and as few as one distinct parent. A
        // reservation of `self.nodes.len()` here trades a growth-step cost
        // that the dominant shape rarely pays for a worst-case
        // over-allocation that it always pays. Unlike `nodes`, `next` and
        // `node.children` below, there is no cheap tight bound on the real
        // distinct-parent count without a second pass over `self.nodes`. That
        // pass would itself hash every row's parent id, undoing the saving it
        // exists to buy.
        let mut by_parent: HashMap<uuid::Uuid, Vec<LineageChildRow>> = HashMap::new();
        for row in self.nodes {
            if let Some(parent) = row.parent_id {
                by_parent.entry(parent.as_uuid()).or_default().push(row);
            }
        }
        for children in by_parent.values_mut() {
            children.sort_by(|a, b| {
                a.started_at
                    .cmp(&b.started_at)
                    .then_with(|| a.exec_id.as_uuid().cmp(&b.exec_id.as_uuid()))
            });
        }

        let retained_summary_parent_ids: Vec<String> = self
            .retained_summary_parents
            .iter()
            .map(|u| ExecutionId::from_uuid(*u).to_string())
            .collect();

        let mut root = root;
        attach_children(&mut root, &mut by_parent, 1);

        LineageTreeReport {
            root,
            node_count,
            max_depth_reached,
            truncated,
            truncation_reason,
            truncated_parent_ids,
            truncated_parents_capped,
            limits: self.limits,
            status: FanoutStatus::Complete,
            unavailable_shards: Vec::new(),
            retained_summary_parent_ids,
        }
    }
}

/// Recursively attach `by_parent` rows beneath `node`, stamping each level's
/// depth. Rows are *removed* from the map as they are attached, so a malformed
/// duplicate edge cannot cause the same subtree to be materialised twice.
fn attach_children(
    node: &mut LineageNode,
    by_parent: &mut HashMap<uuid::Uuid, Vec<LineageChildRow>>,
    depth: u8,
) {
    let Ok(parent_uuid) = node.execution_id.parse::<uuid::Uuid>() else {
        return;
    };
    let Some(rows) = by_parent.remove(&parent_uuid) else {
        return;
    };
    // `rows.len()` is `node`'s exact, already-known child count. Reserving
    // it up front means the loop below never grows `node.children` one
    // `push` at a time. It starts at `Vec::new()`, per `LineageNode`'s own
    // construction.
    node.children.reserve_exact(rows.len());
    for row in rows {
        let mut child = LineageNode {
            execution_id: row.exec_id.to_string(),
            workflow_name: row.workflow_name,
            workflow_id: row.workflow_id,
            state: row.state,
            started_at: row.started_at,
            closed_at: row.completed_at,
            parent_id: row.parent_id.map(|p| p.to_string()),
            depth,
            shard_id: row.shard_id,
            await_mode: row.await_mode,
            parent_close_policy: row.parent_close_policy.map(|p| p.as_str().to_string()),
            children: Vec::new(),
        };
        attach_children(&mut child, by_parent, depth.saturating_add(1));
        node.children.push(child);
    }
}

impl LineageTreeReport {
    /// Collapse the tree into a per-state descendant roll-up.
    ///
    /// The root is deliberately excluded from `counts`, which are *descendant*
    /// counts. It is echoed separately on `root`. So a caller can answer "does
    /// anything under here look bad?" without asking whether the known node
    /// is included.
    #[must_use]
    pub fn into_summary(self) -> LineageSummaryReport {
        let mut counts: BTreeMap<String, i64> = KNOWN_WORKFLOW_STATES
            .iter()
            .map(|s| (s.to_ascii_lowercase(), 0))
            .collect();
        let mut total_descendants = 0usize;
        collect_states(&self.root, &mut counts, &mut total_descendants, true);

        LineageSummaryReport {
            root: LineageRootRef {
                execution_id: self.root.execution_id,
                workflow_name: self.root.workflow_name,
                workflow_id: self.root.workflow_id,
                state: self.root.state,
            },
            counts,
            total_descendants,
            max_depth_reached: self.max_depth_reached,
            truncated: self.truncated,
            truncation_reason: self.truncation_reason,
            truncated_parent_ids: self.truncated_parent_ids,
            truncated_parents_capped: self.truncated_parents_capped,
            limits: self.limits,
            status: self.status,
            unavailable_shards: self.unavailable_shards,
            retained_summary_parent_ids: self.retained_summary_parent_ids,
        }
    }
}

/// Depth-first state tally. `is_root` skips the root's own state so `counts`
/// stays a pure descendant roll-up. An unrecognised state is still counted
/// under its own key rather than silently dropped.
fn collect_states(
    node: &LineageNode,
    counts: &mut BTreeMap<String, i64>,
    total: &mut usize,
    is_root: bool,
) {
    if !is_root {
        *counts.entry(node.state.to_ascii_lowercase()).or_insert(0) += 1;
        *total += 1;
    }
    for child in &node.children {
        collect_states(child, counts, total, false);
    }
}

// ── Pending cross-shard starts ──────────────────────────────────────────────

/// The state of a child whose start is still only a relay row on the shard
/// of its parent. It is the status of that row.
pub const PENDING_START: &str = "PENDING_START";

/// A child on another shard whose start the relay has not run yet.
///
/// The parent records the child and its relay row in one transaction. The
/// relay creates the child on its target shard later. Until then, no shard
/// holds a row of the child. A lineage read shows the relay row instead, on
/// the target shard, with the state [`PENDING_START`]. So a read never hides
/// a child that the parent already recorded. Both backends read the same
/// rows into this form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingStart {
    /// The id of the child. A child keeps it once the relay starts it.
    pub child: ExecutionId,
    /// The parent that recorded the child.
    pub parent: ExecutionId,
    /// The workflow type of the child.
    pub workflow_name: String,
    /// The shard that the relay creates the child on.
    pub target_shard: i32,
    /// The close policy of a detached child. `None` for an awaited child.
    pub parent_close_policy: Option<ParentClosePolicy>,
    /// When the parent recorded the child.
    pub recorded_at: Timestamp,
}

impl PendingStart {
    /// The mode of the child: a detached child has a close policy.
    const fn await_mode(&self) -> AwaitMode {
        if self.parent_close_policy.is_some() {
            AwaitMode::Detached
        } else {
            AwaitMode::Awaited
        }
    }

    /// The row of a children read at `depth`. The record time stands in
    /// for the start time, which the child does not have yet.
    #[must_use]
    pub fn child_row(self, depth: u8) -> WorkflowChildRow {
        WorkflowChildRow {
            await_mode: self.await_mode(),
            exec_id: self.child,
            workflow_name: self.workflow_name,
            status: PENDING_START.to_owned(),
            started_at: self.recorded_at,
            completed_at: None,
            error_summary: None,
            shard_id: self.target_shard,
            depth,
            parent_close_policy: self.parent_close_policy,
        }
    }

    /// The row of a tree read. The business id of a child is its own
    /// execution id on both backends.
    #[must_use]
    pub fn lineage_row(self) -> LineageChildRow {
        LineageChildRow {
            await_mode: self.await_mode(),
            exec_id: self.child,
            parent_id: Some(self.parent),
            workflow_name: self.workflow_name,
            workflow_id: self.child.to_string(),
            state: PENDING_START.to_owned(),
            started_at: self.recorded_at,
            completed_at: None,
            shard_id: self.target_shard,
            parent_close_policy: self.parent_close_policy,
        }
    }
}

/// The relay read of one children page from one shard or slot file.
///
/// A children page lists its rows newest start first, then by id. A relay
/// row stands in with its record time and the id of its child. So each
/// backend reads the relay rows in that order, past the cursor of the page.
/// The read applies the name filter and reads one [`FetchWindow`] of the
/// page size plus one.
/// A status filter without [`PENDING_START`] reads no relay row.
///
/// A read drops each relay row whose child its target shard holds
/// already. A full window with a dropped row can leave the page short of
/// its window. Only then does the read take the next window, past the last
/// row that it read. So the page keeps the order, the next cursor and the
/// filter results of a read of every relay row. A page with no dropped row
/// reads one window. A run that shows in place of a relay row counts as a
/// row of the page. A page reads at most [`MAX_PENDING_WINDOWS`] windows.
/// See [`PendingPageRows`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingPage {
    window: FetchWindow,
    workflow_name: Option<String>,
    before: Option<(Timestamp, uuid::Uuid)>,
}

impl PendingPage {
    /// The relay read of the page that `filters` asks for. `None` is a
    /// status filter that selects no relay row, so the page reads none.
    #[must_use]
    pub fn of(filters: &crate::api::WorkflowChildrenFilters) -> Option<Self> {
        if !filters.statuses.is_empty()
            && !filters
                .statuses
                .iter()
                .any(|status| status == PENDING_START)
        {
            return None;
        }
        Some(Self {
            window: FetchWindow::for_page(filters.limit),
            workflow_name: filters.workflow_name.clone(),
            before: filters
                .cursor
                .as_ref()
                .map(|cursor| (cursor.started_at, cursor.exec_id)),
        })
    }

    /// The window of each read. It is the SQL `LIMIT`.
    #[must_use]
    pub const fn window(&self) -> FetchWindow {
        self.window
    }

    /// The workflow type that each relay row of the page has, if the page
    /// filters by type.
    #[must_use]
    pub fn workflow_name(&self) -> Option<&str> {
        self.workflow_name.as_deref()
    }

    /// The key that each relay row of the page comes before: a record time
    /// and a child id. A row with an earlier time, or with the same time
    /// and a lower id, is past the key.
    #[must_use]
    pub const fn before(&self) -> Option<(Timestamp, uuid::Uuid)> {
        self.before
    }

    /// The window to read after `read`, the rows of one window of this
    /// page. `kept` is the count of rows that the page kept over all its
    /// windows and that sort at or before the last row of `read`. `None`
    /// means that the read is whole: the window was not full, or the kept
    /// rows fill the window.
    #[must_use]
    pub fn next(&self, read: &[PendingStart], kept: usize) -> Option<Self> {
        if !self.window.is_full(read.len()) || kept >= self.window.rows() {
            return None;
        }
        let last = read.last()?;
        Some(Self {
            before: Some((last.recorded_at, last.child.as_uuid())),
            ..self.clone()
        })
    }
}

/// The starts of `pending` whose child no shard gave yet.
///
/// The relay creates a child before it marks its relay row. In that window
/// both rows exist, and `found` names the child. The read then keeps the
/// row of the child only, so no child shows twice.
///
/// A bounded read can leave such a child out of `found`, past its window.
/// So a read asks the target shard of each row that is left, with
/// [`children_by_target`]. A tree level asks only for the rows of
/// [`cut_by_window`], and drops each row whose child the shard holds. A
/// children page shows the run of that child in place of the row, with
/// [`split_held`]. Each read takes its relay rows first. See
/// [`relay_rows_first`].
pub fn unstarted(
    pending: Vec<PendingStart>,
    found: impl Fn(ExecutionId) -> bool,
) -> Vec<PendingStart> {
    pending
        .into_iter()
        .filter(|start| !found(start.child))
        .collect()
}

/// The children of `pending`, by the shard that the relay creates each
/// child on.
///
/// A read asks each target shard once for the children of the relay rows
/// that it did not list, in one bounded batch. The batch holds at most the
/// relay rows of one window from each shard. A shard that holds a child shows
/// that the relay started it, so its relay row drops. A shard that cannot
/// answer keeps the row and makes the read partial. The tree read and the
/// children page of each backend use this rule.
#[must_use]
pub fn children_by_target(pending: &[PendingStart]) -> BTreeMap<i32, Vec<ExecutionId>> {
    let mut by_target: BTreeMap<i32, Vec<ExecutionId>> = BTreeMap::new();
    for start in pending {
        by_target
            .entry(start.target_shard)
            .or_default()
            .push(start.child);
    }
    by_target
}

/// The starts of `unlisted` whose target shard gave a full window of
/// child runs at this tree level.
///
/// Only a full window can cut a child that the relay created already. So
/// only such a row asks its target shard, with [`children_by_target`]. A
/// level reads its relay rows before its child runs, with
/// [`relay_rows_first`]. So a child that the relay created before the
/// child read is in that read, unless a full window cut it. A target whose
/// window is not full cut no child. Its row stays only when the relay
/// created the child after the child read, so the row shows the state at
/// that read. A full window marks the level truncated, so a child that a
/// drop hides there still counts as cut.
#[must_use]
pub fn cut_by_window(unlisted: &[PendingStart], full: &BTreeSet<i32>) -> Vec<PendingStart> {
    unlisted
        .iter()
        .filter(|start| full.contains(&start.target_shard))
        .cloned()
        .collect()
}

/// Run the two reads of one lineage level in their safe order: the relay
/// rows first, then the child runs. Returns both results.
///
/// The relay creates a child, then marks its relay row done in another
/// transaction. A level that read the child runs first could miss the
/// child, and then miss its relay row too, when the relay did both steps
/// between the two reads. In this order, a relay row that the read missed
/// was done before the relay read began. Its child existed then, so the
/// child read finds it, unless a filter, the cursor or a full window
/// leaves it out. A relay row that the read got either names a child that
/// the child read finds, or shows as [`PENDING_START`]. So no child goes
/// missing. Each backend reads each level of a children page, a children
/// read with `?depth` and a tree with this rule.
///
/// `ctx` is the state that both reads change, such as the tally of the
/// shards that failed.
pub async fn relay_rows_first<C, R, K>(
    ctx: &mut C,
    relay_rows: impl AsyncFnOnce(&mut C) -> R,
    child_runs: impl AsyncFnOnce(&mut C) -> K,
) -> (R, K) {
    let relay = relay_rows(ctx).await;
    let children = child_runs(ctx).await;
    (relay, children)
}

/// What a children page shows for the relay rows of one window. See
/// [`split_held`].
#[derive(Debug, Clone, Default)]
pub struct HeldSplit {
    /// The relay rows whose child no target shard holds yet. Each shows as
    /// [`PENDING_START`] and counts toward the window of the page.
    pub pending: Vec<PendingStart>,
    /// The runs that show in place of a relay row. Each one counts toward
    /// the window of the page too. See [`PendingPageRows`].
    pub started: Vec<WorkflowChildRow>,
}

/// The most relay windows that one children page reads from one shard or
/// slot file.
///
/// A run that the cursor or a status filter leaves out is not a row of the
/// page, so it does not count toward the window. A waiting row past such a
/// run can still be a row of the page. So without a cap, a page with a
/// cursor, or with `?status=PendingStart`, can read each window of a
/// backlog of relay rows whose runs exist already. Each window costs one
/// relay query and one target query. The cap bounds that cost. A page that
/// reaches it marks its shard unavailable, with [`capped_reason`], so the
/// page is `partial`. The cap is a constant here, so a later change of it,
/// or a change on the relay side, changes no wire shape.
pub const MAX_PENDING_WINDOWS: usize = 8;

/// The reason of a shard whose relay rows reached [`MAX_PENDING_WINDOWS`]
/// on one children page.
#[must_use]
pub fn capped_reason() -> String {
    format!(
        "the relay backlog of this shard passed {MAX_PENDING_WINDOWS} windows of \
         the page; the page may leave out a child that waits for its start"
    )
}

/// What one shard or slot file gives of the relay rows of one children
/// page, over all its windows. See [`PendingPage`].
///
/// A run that shows in place of a relay row is a row of the page, as a
/// waiting row is. So it counts toward the window when it sorts at or
/// before the last row read. Each relay row of a later window sorts after
/// that row. The run of such a row can sort earlier only when a filter or
/// the cursor leaves the run out, or when a full child window puts it past
/// the page.
///
/// Without that count, a backlog of relay rows whose runs exist already
/// makes a page of one child read each window of the backlog.
///
/// The count does not bound every page. A run that the cursor or a status
/// filter leaves out is not a row of the page, so it does not count. So a
/// page reads at most [`MAX_PENDING_WINDOWS`] windows, and then sets
/// `capped`. The memory bound below holds for each page.
///
/// The page keeps at most one window of runs, in page order. Each run past
/// that cut has a full window of runs before it. So it sorts past the page
/// and its next cursor, and the cut changes neither.
#[derive(Debug, Clone, Default)]
pub struct PendingPageRows {
    /// The relay rows that show as [`PENDING_START`].
    pub pending: Vec<PendingStart>,
    /// The runs that show in place of a relay row, in page order.
    pub started: Vec<WorkflowChildRow>,
    /// The windows that the page read.
    pub windows: usize,
    /// Whether the page stopped at [`MAX_PENDING_WINDOWS`] with more relay
    /// rows to read. The caller then marks the shard unavailable.
    pub capped: bool,
}

impl PendingPageRows {
    /// Add `split`, the split of `read`, which is one window of `page`.
    /// Returns the window to read next, or `None` when the read is whole or
    /// reached [`MAX_PENDING_WINDOWS`].
    pub fn absorb(
        &mut self,
        page: &PendingPage,
        read: &[PendingStart],
        split: HeldSplit,
    ) -> Option<PendingPage> {
        self.windows = self.windows.saturating_add(1);
        self.pending.extend(split.pending);
        self.started.extend(split.started);
        crate::api::sort_workflow_child_rows(&mut self.started);
        self.started.truncate(page.window().rows());
        let last = read.last()?;
        let key = (last.recorded_at, last.child.as_uuid());
        let held = self
            .started
            .iter()
            .filter(|run| (run.started_at, run.exec_id.as_uuid()) >= key)
            .count();
        let next = page.next(read, self.pending.len().saturating_add(held))?;
        if self.windows >= MAX_PENDING_WINDOWS {
            self.capped = true;
            return None;
        }
        Some(next)
    }
}

/// Split `unlisted` by `held`. `unlisted` holds the relay rows of one
/// window of a children page. `held` holds the runs of those children that
/// their target shards hold.
///
/// A page reads its relay rows before its child runs, with
/// [`relay_rows_first`]. So it reads the run of each relay row from its
/// target shard, with [`children_by_target`], before any child read. The
/// relay can create a child after the relay read, while its relay row still
/// waits. A filter, the cursor or the window of a child read can also leave
/// out a child that the relay created earlier. The target read finds the
/// run in each case. The child read can list a run that the target read
/// gave too. The page then keeps that run once.
///
/// A relay row with a held run drops. The run joins the page when it
/// passes the filters and the cursor of the page. The sort of the page
/// puts it in its place. A run that a filter or the cursor left out stays
/// out. A run that a full window left out sorts after each row of that
/// window, so the page and its next cursor stay the same. So no child goes
/// missing, and no child shows twice. A relay row with no held run stays
/// as [`PENDING_START`]. The page mode of each backend uses this rule.
#[must_use]
pub fn split_held(
    unlisted: Vec<PendingStart>,
    held: Vec<WorkflowChildRow>,
    filters: &crate::api::WorkflowChildrenFilters,
) -> HeldSplit {
    let mut held: HashMap<ExecutionId, WorkflowChildRow> =
        held.into_iter().map(|run| (run.exec_id, run)).collect();
    let mut split = HeldSplit::default();
    for start in unlisted {
        let Some(run) = held.remove(&start.child) else {
            split.pending.push(start);
            continue;
        };
        if crate::api::workflow_child_matches_filters(&run, filters)
            && crate::api::workflow_child_is_after_cursor(&run, filters.cursor.as_ref())
        {
            split.started.push(run);
        }
    }
    split
}

#[cfg(test)]
mod tests {
    use super::*;
    use autumn_harvest::types::{ParentClosePolicy, ShardId};
    use jiff::{SignedDuration, Timestamp};

    fn t(offset: i64) -> jiff::Timestamp {
        Timestamp::new(1_700_000_000, 0).unwrap() + SignedDuration::from_secs(offset)
    }

    fn id(n: u128) -> ExecutionId {
        ExecutionId::from_uuid(uuid::Uuid::from_u128(n))
    }

    fn row(exec: ExecutionId, parent: ExecutionId, state: &str, offset: i64) -> LineageChildRow {
        LineageChildRow {
            exec_id: exec,
            parent_id: Some(parent),
            workflow_name: "child_wf".to_string(),
            workflow_id: format!("wf-{}", exec.as_uuid().as_u128()),
            state: state.to_string(),
            started_at: t(offset),
            completed_at: None,
            shard_id: 0,
            await_mode: AwaitMode::Awaited,
            parent_close_policy: None,
        }
    }

    fn root_node(exec: ExecutionId) -> LineageNode {
        LineageNode {
            execution_id: exec.to_string(),
            workflow_name: "root_wf".to_string(),
            workflow_id: "wf-root".to_string(),
            state: "RUNNING".to_string(),
            started_at: t(0),
            closed_at: None,
            parent_id: None,
            depth: 0,
            shard_id: 0,
            await_mode: AwaitMode::Awaited,
            parent_close_policy: None,
            children: Vec::new(),
        }
    }

    fn generous() -> LineageLimits {
        LineageLimits {
            max_depth: DEFAULT_LINEAGE_MAX_DEPTH,
            max_nodes: DEFAULT_LINEAGE_MAX_NODES,
        }
    }

    // ── Limits parsing / validation ──────────────────────────────────────

    /// The node ceiling as the `u32` the HTTP query layer hands us.
    fn nodes_ceiling_u32() -> u32 {
        u32::try_from(LINEAGE_MAX_NODES_CEILING).expect("node ceiling fits in u32")
    }

    #[test]
    fn limits_default_to_the_documented_values() {
        let limits = LineageLimits::parse(None, None).expect("defaults are valid");
        assert_eq!(limits.max_depth, 20, "AC: max_depth defaults to 20");
        assert_eq!(limits.max_nodes, 1000, "AC: max_nodes defaults to 1000");
    }

    #[test]
    fn limits_reject_out_of_range_values_rather_than_silently_clamping() {
        // A silently-clamped bound would make the response's `limits` echo lie
        // about what was actually applied.
        assert!(LineageLimits::parse(Some(0), None).is_err(), "depth 0");
        assert!(LineageLimits::parse(None, Some(0)).is_err(), "nodes 0");
        assert!(
            LineageLimits::parse(Some(u32::from(LINEAGE_MAX_DEPTH_CEILING) + 1), None).is_err(),
            "depth above ceiling"
        );
        assert!(
            LineageLimits::parse(None, Some(nodes_ceiling_u32() + 1)).is_err(),
            "nodes above ceiling"
        );
    }

    #[test]
    fn limits_accept_values_at_the_ceiling() {
        let limits = LineageLimits::parse(
            Some(u32::from(LINEAGE_MAX_DEPTH_CEILING)),
            Some(nodes_ceiling_u32()),
        )
        .expect("ceiling is inclusive");
        assert_eq!(limits.max_depth, LINEAGE_MAX_DEPTH_CEILING);
        assert_eq!(limits.max_nodes, LINEAGE_MAX_NODES_CEILING);
    }

    // ── Frontier admission ───────────────────────────────────────────────

    #[test]
    fn admit_level_returns_the_next_frontier() {
        let root = id(1);
        let mut walk = LineageWalk::new(root, generous());
        let next = walk.admit_level(
            1,
            vec![
                row(id(2), root, "RUNNING", 1),
                row(id(3), root, "RUNNING", 2),
            ],
        );
        assert_eq!(next.len(), 2, "both children become the next frontier");
        assert!(next.contains(&id(2).as_uuid()));
        assert!(next.contains(&id(3).as_uuid()));
    }

    #[test]
    fn a_saturated_fetch_window_is_reported_as_a_budget_truncation() {
        // The `remaining + 1` fetch sentinel assumes the overflow row reaches
        // the budget check. A row dropped by the cycle/duplicate guard
        // consumes a window slot WITHOUT consuming budget. So the SQL LIMIT
        // may have cut real rows that were never observed. Over-reporting is
        // the safe direction; a silent cap is the one the bounds forbid.
        let root = id(1);
        let mut walk = LineageWalk::new(
            root,
            LineageLimits {
                max_depth: 20,
                max_nodes: 3,
            },
        );
        // Window is [duplicate-of-root, c1]: the first is deduped (no budget
        // spent), the second fits — so nothing is ever budget-rejected.
        walk.admit_level(
            1,
            vec![
                row(root, root, "RUNNING", 0),
                row(id(2), root, "RUNNING", 1),
            ],
        );
        assert!(
            !walk.truncated(),
            "nothing has signalled a cut yet at this point"
        );

        walk.note_saturated_fetch_window();
        assert!(
            walk.truncated(),
            "a full window means rows may have been cut"
        );
        assert_eq!(walk.truncation_reason(), Some(TruncationReason::MaxNodes));
    }

    /// The window is one row past the remaining budget, for each backend.
    /// A window of relay rows uses the same rule as a window of child runs.
    #[test]
    fn the_fetch_window_is_one_row_past_the_remaining_budget() {
        let root = id(1);
        let mut walk = LineageWalk::new(
            root,
            LineageLimits {
                max_depth: 20,
                max_nodes: 4,
            },
        );
        let window = walk.fetch_window();
        assert_eq!(window.rows(), 4, "three nodes remain past the root");
        assert_eq!(window.sql_limit(), 4);
        assert_eq!(window.sqlite_limit(), 4);
        assert!(!window.is_full(3));
        assert!(window.is_full(4));
        walk.admit_level(1, vec![row(id(2), root, "RUNNING", 1)]);
        assert_eq!(walk.fetch_window().rows(), 3);
    }

    /// A backlog of relay rows larger than the budget comes back as one
    /// full window. The walk admits the budget and reports the cut.
    #[test]
    fn a_full_window_of_pending_starts_truncates_within_the_budget() {
        let root = id(1);
        let mut walk = LineageWalk::new(
            root,
            LineageLimits {
                max_depth: 20,
                max_nodes: 3,
            },
        );
        let window = walk.fetch_window();
        let backlog: Vec<LineageChildRow> = (0..window.rows())
            .map(|n| {
                let child = id(10 + u128::try_from(n).unwrap());
                PendingStart {
                    child,
                    parent: root,
                    workflow_name: "child".to_owned(),
                    target_shard: 1,
                    parent_close_policy: None,
                    recorded_at: t(i64::try_from(n).unwrap()),
                }
                .lineage_row()
            })
            .collect();
        assert!(window.is_full(backlog.len()));
        walk.admit_level(1, backlog);
        walk.note_saturated_fetch_window();
        assert_eq!(walk.node_count(), 3, "the root and two pending starts");
        assert_eq!(walk.truncation_reason(), Some(TruncationReason::MaxNodes));
        assert_eq!(walk.dropped_parent_ids(), [root.as_uuid()]);
    }

    /// A relay row of `parent` for `child`, recorded at `offset`.
    fn start(child: ExecutionId, parent: ExecutionId, offset: i64) -> PendingStart {
        PendingStart {
            child,
            parent,
            workflow_name: "child".to_owned(),
            target_shard: 1,
            parent_close_policy: None,
            recorded_at: t(offset),
        }
    }

    /// The existence check of a level asks each target shard once, for
    /// each of its children in the order of the relay rows.
    #[test]
    fn the_unlisted_children_group_by_their_target_shard() {
        let root = id(1);
        let mut away = start(id(4), root, 1);
        away.target_shard = 2;
        let pending = [start(id(3), root, 0), away, start(id(5), root, 2)];
        let by_target = children_by_target(&pending);
        assert_eq!(
            by_target.into_iter().collect::<Vec<_>>(),
            [(1, vec![id(3), id(5)]), (2, vec![id(4)])]
        );
        assert!(children_by_target(&[]).is_empty());
    }

    /// A tree level asks a target shard only when the window of that shard
    /// came back full. A row whose target window is not full stays.
    #[test]
    fn only_a_full_target_window_checks_its_relay_rows() {
        let root = id(1);
        let mut away = start(id(4), root, 1);
        away.target_shard = 2;
        let unlisted = [start(id(3), root, 0), away, start(id(5), root, 2)];
        let cut = cut_by_window(&unlisted, &BTreeSet::from([2]));
        assert_eq!(
            cut.iter().map(|start| start.child).collect::<Vec<_>>(),
            [id(4)]
        );
        let cut = cut_by_window(&unlisted, &BTreeSet::from([1, 2]));
        assert_eq!(
            cut.iter().map(|start| start.child).collect::<Vec<_>>(),
            [id(3), id(4), id(5)]
        );
        let cut = cut_by_window(&unlisted, &BTreeSet::new());
        assert_eq!(
            cut.iter().map(|start| start.child).collect::<Vec<_>>(),
            [] as [ExecutionId; 0]
        );
    }

    /// A held run takes the place of its relay row, past the filters and
    /// the cursor of the page. A row with no held run stays.
    #[test]
    fn a_held_run_takes_the_place_of_its_relay_row() {
        let root = id(1);
        let run = |child: ExecutionId, status: &str, offset: i64| {
            let mut run = start(child, root, 0).child_row(0);
            run.status = status.to_owned();
            run.started_at = t(offset);
            run
        };
        let mut filters = page_filters(10);
        filters.statuses = vec!["RUNNING".to_owned(), PENDING_START.to_owned()];
        filters.cursor = Some(crate::api::WorkflowChildrenCursor {
            started_at: t(10),
            exec_id: id(9).as_uuid(),
        });
        let unlisted = vec![
            start(id(2), root, 1),
            start(id(3), root, 2),
            start(id(4), root, 3),
            start(id(5), root, 4),
        ];
        let held = vec![
            run(id(2), "RUNNING", 5),
            run(id(3), "COMPLETED", 5),
            run(id(4), "RUNNING", 20),
            run(id(6), "RUNNING", 5),
        ];
        let split = split_held(unlisted, held, &filters);
        assert_eq!(
            split
                .started
                .iter()
                .map(|run| run.exec_id)
                .collect::<Vec<_>>(),
            [id(2)],
            "the status filter and the cursor apply to each held run"
        );
        assert_eq!(
            split
                .pending
                .iter()
                .map(|start| start.child)
                .collect::<Vec<_>>(),
            [id(5)],
            "only a row with no held run stays"
        );
        let split = split_held(vec![start(id(7), root, 1)], Vec::new(), &filters);
        assert_eq!(
            split
                .pending
                .iter()
                .map(|start| start.child)
                .collect::<Vec<_>>(),
            [id(7)]
        );
        assert_eq!(
            split
                .started
                .iter()
                .map(|run| run.exec_id)
                .collect::<Vec<_>>(),
            [] as [ExecutionId; 0]
        );
    }

    /// Children page filters of `limit` rows.
    fn page_filters(limit: usize) -> crate::api::WorkflowChildrenFilters {
        crate::api::WorkflowChildrenFilters {
            limit,
            ..crate::api::WorkflowChildrenFilters::default()
        }
    }

    /// A status filter without `PendingStart` reads no relay row. A page
    /// reads one row past its size, past its cursor, with its name filter.
    #[test]
    fn a_children_page_pushes_its_filters_into_the_relay_read() {
        let mut filters = page_filters(1);
        filters.statuses = vec!["RUNNING".to_owned()];
        assert_eq!(PendingPage::of(&filters), None);
        filters.statuses.push(PENDING_START.to_owned());
        filters.workflow_name = Some("child".to_owned());
        filters.cursor = Some(crate::api::WorkflowChildrenCursor {
            started_at: t(5),
            exec_id: id(7).as_uuid(),
        });
        let page = PendingPage::of(&filters).expect("a pending start can match");
        assert_eq!(page.window().rows(), 2, "one row past the page");
        assert_eq!(page.window().sql_limit(), 2);
        assert_eq!(page.window().sqlite_limit(), 2);
        assert_eq!(page.workflow_name(), Some("child"));
        assert_eq!(page.before(), Some((t(5), id(7).as_uuid())));
        assert!(PendingPage::of(&page_filters(1)).is_some());
    }

    /// The read takes a next window only after a full window that left the
    /// page short. The next window starts past the last row read.
    #[test]
    fn a_children_page_reads_the_next_window_only_after_a_dropped_row() {
        let root = id(1);
        let page = PendingPage::of(&page_filters(1)).unwrap();
        let full = [start(id(3), root, 3), start(id(2), root, 2)];
        assert_eq!(page.next(&full, 2), None, "the window fills the page");
        assert_eq!(page.next(&full[..1], 0), None, "the window was not full");
        let next = page
            .next(&full, 1)
            .expect("a dropped row leaves the page short");
        assert_eq!(next.before(), Some((t(2), id(2).as_uuid())));
        assert_eq!(next.window(), page.window());
    }

    /// Read `backlog` window by window as a backend does: newest first,
    /// past the key of the page, at most one window. Returns the kept rows
    /// and the count of rows read.
    fn read_page(
        backlog: &[PendingStart],
        first: PendingPage,
        drop: &HashSet<ExecutionId>,
    ) -> (Vec<PendingStart>, usize) {
        let mut sorted = backlog.to_vec();
        sorted.sort_by(|a, b| {
            b.recorded_at
                .cmp(&a.recorded_at)
                .then_with(|| b.child.as_uuid().cmp(&a.child.as_uuid()))
        });
        let mut kept = Vec::new();
        let mut read = 0;
        let mut page = Some(first);
        while let Some(current) = page {
            let window: Vec<PendingStart> = sorted
                .iter()
                .filter(|row| {
                    current.before().is_none_or(|(at, child)| {
                        row.recorded_at < at
                            || (row.recorded_at == at && row.child.as_uuid() < child)
                    })
                })
                .take(current.window().rows())
                .cloned()
                .collect();
            read += window.len();
            kept.extend(
                window
                    .iter()
                    .filter(|row| !drop.contains(&row.child))
                    .cloned(),
            );
            page = current.next(&window, kept.len());
        }
        (kept, read)
    }

    /// A page of a large relay backlog reads one window, and keeps the
    /// rows that a read of the whole backlog puts first. A dropped row
    /// costs one more window, and the page still gets its rows.
    #[test]
    fn a_children_page_of_a_large_backlog_reads_one_window() {
        let root = id(1);
        let backlog: Vec<PendingStart> = (0..1_000)
            .map(|n| start(id(100 + u128::try_from(n).unwrap()), root, n))
            .collect();
        let page = PendingPage::of(&page_filters(3)).unwrap();
        let (kept, read) = read_page(&backlog, page.clone(), &HashSet::new());
        assert_eq!(read, 4, "one window of the page size plus one");
        let ids: Vec<ExecutionId> = kept.iter().map(|row| row.child).collect();
        assert_eq!(ids, [id(1_099), id(1_098), id(1_097), id(1_096)]);

        let (kept, read) = read_page(&backlog, page, &HashSet::from([id(1_098)]));
        assert_eq!(read, 8, "a dropped row costs one more window");
        let ids: Vec<ExecutionId> = kept.iter().take(4).map(|row| row.child).collect();
        assert_eq!(ids, [id(1_099), id(1_097), id(1_096), id(1_095)]);
    }

    /// Read `backlog` window by window as the page of `filters` does, and
    /// show the run of each relay row in its place. A child in `unheld` has
    /// no run. `shift` moves each run start from the record time of its
    /// relay row. Returns the rows of the page and the count of relay rows
    /// read.
    fn read_held_page(
        backlog: &[PendingStart],
        filters: &crate::api::WorkflowChildrenFilters,
        unheld: &[ExecutionId],
        shift: i64,
    ) -> (PendingPageRows, usize) {
        let mut sorted = backlog.to_vec();
        sorted.sort_by(|a, b| {
            b.recorded_at
                .cmp(&a.recorded_at)
                .then_with(|| b.child.as_uuid().cmp(&a.child.as_uuid()))
        });
        let mut rows = PendingPageRows::default();
        let mut read = 0;
        let mut page = PendingPage::of(filters);
        while let Some(current) = page {
            let window: Vec<PendingStart> = sorted
                .iter()
                .filter(|row| {
                    current.before().is_none_or(|(at, child)| {
                        row.recorded_at < at
                            || (row.recorded_at == at && row.child.as_uuid() < child)
                    })
                })
                .take(current.window().rows())
                .cloned()
                .collect();
            read += window.len();
            let held = window
                .iter()
                .filter(|row| !unheld.contains(&row.child))
                .map(|row| {
                    let mut run = row.clone().child_row(0);
                    run.status = "RUNNING".to_owned();
                    run.started_at = row.recorded_at + SignedDuration::from_secs(shift);
                    run
                })
                .collect();
            let split = split_held(window.clone(), held, filters);
            page = rows.absorb(&current, &window, split);
        }
        (rows, read)
    }

    /// A held run counts toward the window of the page. So a page of one
    /// child over a large backlog of held runs reads one window. The runs
    /// it keeps are the newest, in page order.
    #[test]
    fn a_children_page_counts_its_held_runs_toward_its_window() {
        let root = id(1);
        let backlog: Vec<PendingStart> = (0..1_000)
            .map(|n| start(id(100 + u128::try_from(n).unwrap()), root, n))
            .collect();
        let (rows, read) = read_held_page(&backlog, &page_filters(1), &[], 5);
        assert_eq!(read, 2, "one window of the page size plus one");
        assert_eq!(
            rows.pending,
            [] as [PendingStart; 0],
            "each relay row has a held run"
        );
        let ids: Vec<ExecutionId> = rows.started.iter().map(|run| run.exec_id).collect();
        assert_eq!(ids, [id(1_099), id(1_098)]);
    }

    /// A run that sorts after the last relay row read does not count yet,
    /// so the page reads on. The page still keeps at most one window of
    /// runs, and they are the newest.
    #[test]
    fn a_held_run_past_the_last_relay_row_does_not_fill_the_window() {
        let root = id(1);
        let backlog: Vec<PendingStart> = (0..1_000)
            .map(|n| start(id(100 + u128::try_from(n).unwrap()), root, n * 10))
            .collect();
        let (rows, read) = read_held_page(&backlog, &page_filters(1), &[], -15);
        assert_eq!(read, 4, "the runs of the first window count after one more");
        let ids: Vec<ExecutionId> = rows.started.iter().map(|run| run.exec_id).collect();
        assert_eq!(ids, [id(1_099), id(1_098)], "the cut keeps one window");
    }

    /// A run that the cursor leaves out is not a row of the page, so it
    /// does not count toward the window. The waiting row past each such
    /// run still shows. A page reads each window of a backlog within the
    /// window cap to reach it, as a read of every relay row would.
    #[test]
    fn a_run_before_the_cursor_does_not_fill_the_window() {
        let root = id(1);
        let mut backlog: Vec<PendingStart> = (1..=10)
            .map(|n| start(id(100 + u128::try_from(n).unwrap()), root, n))
            .collect();
        let waiting = start(id(50), root, 0);
        backlog.push(waiting.clone());
        let mut filters = page_filters(1);
        filters.cursor = Some(crate::api::WorkflowChildrenCursor {
            started_at: t(1_001),
            exec_id: id(101).as_uuid(),
        });
        let (rows, read) = read_held_page(&backlog, &filters, &[waiting.child], 1_000);
        let ids: Vec<ExecutionId> = rows.started.iter().map(|run| run.exec_id).collect();
        assert_eq!(ids, [] as [ExecutionId; 0], "each run is before the cursor");
        assert_eq!(
            rows.pending,
            [waiting],
            "the waiting row past the runs shows"
        );
        assert_eq!(read, 11, "the page reads each relay row");
        assert!(!rows.capped, "the backlog fits in the window cap");
    }

    /// A status filter that leaves out each run counts no run toward the
    /// window. The waiting row past the runs still shows.
    #[test]
    fn a_run_that_the_status_filter_leaves_out_does_not_fill_the_window() {
        let root = id(1);
        let mut backlog: Vec<PendingStart> = (1..=10)
            .map(|n| start(id(100 + u128::try_from(n).unwrap()), root, n))
            .collect();
        let waiting = start(id(50), root, 0);
        backlog.push(waiting.clone());
        let mut filters = page_filters(1);
        filters.statuses = vec![PENDING_START.to_owned()];
        let (rows, read) = read_held_page(&backlog, &filters, &[waiting.child], 5);
        let ids: Vec<ExecutionId> = rows.started.iter().map(|run| run.exec_id).collect();
        assert_eq!(
            ids,
            [] as [ExecutionId; 0],
            "the filter leaves out each run"
        );
        assert_eq!(
            rows.pending,
            [waiting],
            "the waiting row past the runs shows"
        );
        assert_eq!(read, 11, "the page reads each relay row");
        assert!(!rows.capped, "the backlog fits in the window cap");
    }

    /// A page stops at the window cap. A backlog of held runs that the
    /// status filter leaves out would make the page read each window. The
    /// page reads [`MAX_PENDING_WINDOWS`] windows, then sets `capped`, so
    /// the caller marks the page partial.
    #[test]
    fn a_page_stops_at_the_window_cap_and_says_so() {
        let root = id(1);
        let mut backlog: Vec<PendingStart> = (1..=100)
            .map(|n| start(id(100 + u128::try_from(n).unwrap()), root, n))
            .collect();
        let waiting = start(id(50), root, 0);
        backlog.push(waiting.clone());
        let mut filters = page_filters(1);
        filters.statuses = vec![PENDING_START.to_owned()];
        let (rows, read) = read_held_page(&backlog, &filters, &[waiting.child], 5);
        assert_eq!(
            read,
            MAX_PENDING_WINDOWS * 2,
            "the cap of windows of two rows"
        );
        assert_eq!(rows.windows, MAX_PENDING_WINDOWS);
        assert!(rows.capped, "the page says that it stopped early");
        assert_eq!(
            rows.pending,
            [] as [PendingStart; 0],
            "the waiting row is past the cap"
        );

        let mut cursor = page_filters(1);
        cursor.cursor = Some(crate::api::WorkflowChildrenCursor {
            started_at: t(1_001),
            exec_id: id(101).as_uuid(),
        });
        let (rows, read) = read_held_page(&backlog, &cursor, &[waiting.child], 1_000);
        assert_eq!(
            read,
            MAX_PENDING_WINDOWS * 2,
            "a cursor page stops there too"
        );
        assert!(rows.capped);
    }

    /// A page that reads its whole backlog within the cap is not capped,
    /// also when its last window is full.
    #[test]
    fn a_page_that_ends_at_the_cap_is_not_capped() {
        let root = id(1);
        let backlog: Vec<PendingStart> = (1..=15)
            .map(|n| start(id(100 + u128::try_from(n).unwrap()), root, n))
            .collect();
        let mut filters = page_filters(1);
        filters.statuses = vec![PENDING_START.to_owned()];
        let (rows, read) = read_held_page(&backlog, &filters, &[], 5);
        assert_eq!(read, 15);
        assert_eq!(rows.windows, MAX_PENDING_WINDOWS);
        assert!(!rows.capped, "no relay row is left to read");
    }

    /// One step of a relay that starts one child: the relay creates the
    /// child, then marks its relay row done.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum RelayStep {
        /// The relay row waits, and no shard holds the child.
        Waiting,
        /// The target shard holds the child, and the relay row still waits.
        Created,
        /// The relay row is done, and the target shard holds the child.
        Done,
    }

    /// A model of one lineage level and one relay. The relay takes
    /// `steps_left` steps after the first read of the level, so it acts
    /// between the two reads.
    struct RaceModel {
        step: RelayStep,
        steps_left: u8,
        reads: u8,
        start: PendingStart,
    }

    impl RaceModel {
        fn act(&mut self) {
            self.reads += 1;
            if self.reads != 1 {
                return;
            }
            for _ in 0..self.steps_left {
                self.step = match self.step {
                    RelayStep::Waiting => RelayStep::Created,
                    RelayStep::Created | RelayStep::Done => RelayStep::Done,
                };
            }
        }

        fn relay_rows(&mut self) -> Vec<PendingStart> {
            let rows = match self.step {
                RelayStep::Waiting | RelayStep::Created => vec![self.start.clone()],
                RelayStep::Done => Vec::new(),
            };
            self.act();
            rows
        }

        fn child_runs(&mut self) -> Vec<ExecutionId> {
            let rows = match self.step {
                RelayStep::Waiting => Vec::new(),
                RelayStep::Created | RelayStep::Done => vec![self.start.child],
            };
            self.act();
            rows
        }
    }

    /// The level of `model`, read in the order of [`relay_rows_first`]:
    /// each child that it shows, as a run or as a relay row.
    fn read_race_level(model: &mut RaceModel) -> Vec<ExecutionId> {
        let (pending, runs) = futures::executor::block_on(relay_rows_first(
            model,
            async |model: &mut RaceModel| model.relay_rows(),
            async |model: &mut RaceModel| model.child_runs(),
        ));
        let mut shown = runs.clone();
        shown.extend(
            unstarted(pending, |child| runs.contains(&child))
                .into_iter()
                .map(|start| start.child),
        );
        shown
    }

    /// A relay that creates a child and marks its row done between the two
    /// reads of a level never hides the child. The model runs the relay
    /// from each step, with each count of steps between the reads. Each
    /// read shows the child once.
    #[test]
    fn a_relay_between_the_two_reads_never_hides_the_child() {
        let root = id(1);
        let child = start(id(7), root, 0);
        for step in [RelayStep::Waiting, RelayStep::Created, RelayStep::Done] {
            for steps_left in 0..=2 {
                let mut model = RaceModel {
                    step,
                    steps_left,
                    reads: 0,
                    start: child.clone(),
                };
                assert_eq!(
                    read_race_level(&mut model),
                    [child.child],
                    "from {step:?} with {steps_left} relay steps"
                );
            }
        }
    }

    #[test]
    fn a_saturated_window_does_not_override_an_existing_verdict() {
        let root = id(1);
        let mut walk = LineageWalk::new(
            root,
            LineageLimits {
                max_depth: 20,
                max_nodes: 2,
            },
        );
        walk.admit_level(
            1,
            vec![
                row(id(2), root, "RUNNING", 1),
                row(id(3), root, "RUNNING", 2),
            ],
        );
        assert_eq!(walk.truncation_reason(), Some(TruncationReason::MaxNodes));
        walk.note_saturated_fetch_window();
        assert_eq!(
            walk.truncation_reason(),
            Some(TruncationReason::MaxNodes),
            "the reason already set by a rejected row stands"
        );
    }

    #[test]
    fn admit_level_sorts_by_started_at_not_by_execution_id() {
        // Ids are DECORRELATED from timestamps here on purpose, because real
        // execution ids are random. If uuid order matched `started_at` order,
        // the fixture could not tell a correct sort from one keyed on the id.
        // `started_at` must win.
        let root = id(1);
        let mut walk = LineageWalk::new(root, generous());
        let next = walk.admit_level(
            1,
            vec![
                row(id(100), root, "RUNNING", 30), // lowest id, NEWEST
                row(id(300), root, "RUNNING", 10), // highest id, OLDEST
                row(id(200), root, "RUNNING", 20),
            ],
        );
        assert_eq!(
            next,
            vec![id(300).as_uuid(), id(200).as_uuid(), id(100).as_uuid()],
            "oldest-first by started_at, which here is the REVERSE of id order"
        );
    }

    #[test]
    fn admit_level_breaks_started_at_ties_by_execution_id() {
        // Without a total order, two rows sharing a timestamp could survive a
        // truncation in either order depending on shard iteration.
        let root = id(1);
        let mut walk = LineageWalk::new(root, generous());
        let next = walk.admit_level(
            1,
            vec![
                row(id(900), root, "RUNNING", 5),
                row(id(400), root, "RUNNING", 5),
                row(id(700), root, "RUNNING", 5),
            ],
        );
        assert_eq!(
            next,
            vec![id(400).as_uuid(), id(700).as_uuid(), id(900).as_uuid()],
            "identical started_at falls back to exec_id, matching the SQL ORDER BY"
        );
    }

    #[test]
    fn admit_level_sorts_cross_shard_rows_deterministically() {
        // Rows arrive per-shard, so the merged level must be re-sorted before
        // any node-budget cut. Otherwise the rows that survive truncation
        // depend on shard iteration order.
        let root = id(1);
        let mut walk = LineageWalk::new(root, generous());
        let next = walk.admit_level(
            1,
            vec![
                row(id(30), root, "RUNNING", 30),
                row(id(10), root, "RUNNING", 10),
                row(id(20), root, "RUNNING", 20),
            ],
        );
        assert_eq!(
            next,
            vec![id(10).as_uuid(), id(20).as_uuid(), id(30).as_uuid()],
            "oldest-first regardless of arrival order"
        );
    }

    // ── Cycle / duplicate safety (AC) ────────────────────────────────────

    #[test]
    fn admitted_ids_excludes_budget_rejected_rows() {
        // `visited` is the cycle/duplicate guard. `admit_level` deliberately
        // LEAVES a budget-rejected id in it, so a duplicate of a rejected row
        // can never be admitted later. It is therefore a superset of the
        // returned tree. `admitted_ids` feeds the retained summary probe. Its
        // output names nodes that an operator looks up *in the tree*. So an
        // id sourced from `visited` might not be found there.
        let root = id(1);
        let mut walk = LineageWalk::new(
            root,
            LineageLimits {
                max_depth: 10,
                max_nodes: 2, // root + exactly one child
            },
        );
        let _ = walk.admit_level(
            1,
            vec![
                row(id(2), root, "RUNNING", 1),
                row(id(3), root, "RUNNING", 2), // budget-rejected
            ],
        );

        let admitted = walk.admitted_ids();
        assert!(admitted.contains(&root.as_uuid()), "the root is admitted");
        assert!(
            admitted.contains(&id(2).as_uuid()),
            "the admitted child is probed"
        );
        assert!(
            !admitted.contains(&id(3).as_uuid()),
            "a budget-rejected row is absent from the returned tree, so naming \
             it would hand the operator an id they cannot find in it"
        );
        assert_eq!(admitted.len(), 2, "exactly root + the one admitted child");
    }

    #[test]
    fn a_self_parent_row_is_rejected_by_the_visited_set() {
        // Malformed data: A claims itself as its own parent.
        let root = id(1);
        let mut walk = LineageWalk::new(root, generous());
        let next = walk.admit_level(1, vec![row(root, root, "RUNNING", 1)]);
        assert!(
            next.is_empty(),
            "the root must never be re-admitted as its own child"
        );
        assert_eq!(walk.node_count(), 1, "only the root counts");
    }

    #[test]
    fn a_two_node_cycle_terminates_instead_of_recursing_forever() {
        // A -> B, then B -> A (malformed back-edge).
        let a = id(1);
        let b = id(2);
        let mut walk = LineageWalk::new(a, generous());
        let level1 = walk.admit_level(1, vec![row(b, a, "RUNNING", 1)]);
        assert_eq!(level1, vec![b.as_uuid()]);
        let level2 = walk.admit_level(2, vec![row(a, b, "RUNNING", 2)]);
        assert!(level2.is_empty(), "the cycle back-edge is dropped");
    }

    #[test]
    fn a_duplicate_row_from_two_shards_appears_once() {
        let root = id(1);
        let dup = id(2);
        let mut walk = LineageWalk::new(root, generous());
        let next = walk.admit_level(
            1,
            vec![row(dup, root, "RUNNING", 1), row(dup, root, "RUNNING", 1)],
        );
        assert_eq!(next.len(), 1, "AC: each execution_id appears exactly once");
        assert_eq!(walk.node_count(), 2, "root + one child");
    }

    // ── max_nodes truncation (AC: no silent cap) ─────────────────────────

    #[test]
    fn max_nodes_truncation_sets_the_reason_and_names_the_dropped_parent() {
        let root = id(1);
        let mut walk = LineageWalk::new(
            root,
            LineageLimits {
                max_depth: 20,
                max_nodes: 2, // root + 1 child
            },
        );
        let next = walk.admit_level(
            1,
            vec![
                row(id(10), root, "RUNNING", 10),
                row(id(20), root, "RUNNING", 20),
            ],
        );
        assert_eq!(next.len(), 1, "only the budgeted child is admitted");
        assert_eq!(next[0], id(10).as_uuid(), "oldest survives (deterministic)");
        assert!(walk.truncated(), "AC: truncation is never silent");
        assert_eq!(walk.truncation_reason(), Some(TruncationReason::MaxNodes));
        assert!(
            walk.dropped_parent_ids().contains(&root.as_uuid()),
            "AC: the dropped subtree is named by its parent execution_id"
        );
    }

    #[test]
    fn remaining_budget_shrinks_as_nodes_are_admitted_and_never_underflows() {
        let root = id(1);
        let mut walk = LineageWalk::new(
            root,
            LineageLimits {
                max_depth: 20,
                max_nodes: 3,
            },
        );
        assert_eq!(walk.remaining_budget(), 2, "root already consumes one slot");
        walk.admit_level(1, vec![row(id(2), root, "RUNNING", 1)]);
        assert_eq!(walk.remaining_budget(), 1);
        walk.admit_level(2, vec![row(id(3), id(2), "RUNNING", 2)]);
        assert_eq!(walk.remaining_budget(), 0);
        assert!(walk.is_exhausted());
    }

    #[test]
    fn recording_a_probe_result_marks_max_depth_truncation() {
        let root = id(1);
        let mut walk = LineageWalk::new(
            root,
            LineageLimits {
                max_depth: 1,
                max_nodes: 1000,
            },
        );
        walk.admit_level(1, vec![row(id(2), root, "RUNNING", 1)]);
        assert!(
            !walk.truncated(),
            "not truncated until the probe proves children exist"
        );
        walk.record_probe_result(&[id(2).as_uuid()]);
        assert!(walk.truncated());
        assert_eq!(walk.truncation_reason(), Some(TruncationReason::MaxDepth));
        assert!(walk.dropped_parent_ids().contains(&id(2).as_uuid()));
    }

    #[test]
    fn a_probe_that_finds_nothing_leaves_the_tree_untruncated() {
        // The honest answer for a tree that happens to END exactly at the depth
        // cap: nothing was dropped, so `truncated` must stay false.
        let root = id(1);
        let mut walk = LineageWalk::new(
            root,
            LineageLimits {
                max_depth: 1,
                max_nodes: 1000,
            },
        );
        walk.admit_level(1, vec![row(id(2), root, "RUNNING", 1)]);
        walk.record_probe_result(&[]);
        assert!(!walk.truncated(), "no false-positive truncation");
        assert_eq!(walk.truncation_reason(), None);
        assert_eq!(walk.dropped_parent_ids(), [] as [uuid::Uuid; 0]);
    }

    #[test]
    fn max_nodes_wins_the_reason_when_both_bounds_are_hit() {
        // max_nodes terminated the walk, so it is the reported reason.
        let root = id(1);
        let mut walk = LineageWalk::new(
            root,
            LineageLimits {
                max_depth: 1,
                max_nodes: 1,
            },
        );
        walk.admit_level(1, vec![row(id(2), root, "RUNNING", 1)]);
        assert_eq!(walk.truncation_reason(), Some(TruncationReason::MaxNodes));
        walk.record_probe_result(&[root.as_uuid()]);
        assert_eq!(
            walk.truncation_reason(),
            Some(TruncationReason::MaxNodes),
            "the first bound that terminated the walk is reported"
        );
    }

    // ── Nesting ──────────────────────────────────────────────────────────

    #[test]
    fn finish_nests_a_three_level_tree_under_the_root() {
        let root = id(1);
        let mut walk = LineageWalk::new(root, generous());
        walk.admit_level(1, vec![row(id(2), root, "RUNNING", 1)]);
        walk.admit_level(2, vec![row(id(3), id(2), "FAILED", 2)]);
        let report = walk.finish(root_node(root));

        assert_eq!(report.node_count, 3);
        assert_eq!(report.max_depth_reached, 2);
        assert_eq!(report.root.children.len(), 1);
        let child = &report.root.children[0];
        assert_eq!(child.execution_id, id(2).to_string());
        assert_eq!(child.depth, 1);
        assert_eq!(child.parent_id.as_deref(), Some(root.to_string().as_str()));
        assert_eq!(child.children.len(), 1);
        let grandchild = &child.children[0];
        assert_eq!(grandchild.execution_id, id(3).to_string());
        assert_eq!(grandchild.depth, 2);
        assert_eq!(grandchild.state, "FAILED");
    }

    #[test]
    fn a_leaf_root_returns_an_empty_children_array_not_an_error() {
        let root = id(1);
        let walk = LineageWalk::new(root, generous());
        let report = walk.finish(root_node(root));
        assert!(
            report.root.children.is_empty(),
            "AC: empty children, not an error"
        );
        assert_eq!(report.node_count, 1);
        assert_eq!(report.max_depth_reached, 0);
        assert!(!report.truncated);
    }

    #[test]
    fn siblings_are_nested_oldest_first_for_a_stable_rendering() {
        let root = id(1);
        let mut walk = LineageWalk::new(root, generous());
        walk.admit_level(
            1,
            vec![
                row(id(30), root, "RUNNING", 30),
                row(id(10), root, "RUNNING", 10),
                row(id(20), root, "RUNNING", 20),
            ],
        );
        let report = walk.finish(root_node(root));
        let ids: Vec<String> = report
            .root
            .children
            .iter()
            .map(|c| c.execution_id.clone())
            .collect();
        assert_eq!(
            ids,
            vec![id(10).to_string(), id(20).to_string(), id(30).to_string()]
        );
    }

    #[test]
    fn the_spawn_relationship_is_carried_on_every_node() {
        let root = id(1);
        let mut walk = LineageWalk::new(root, generous());
        let mut detached = row(id(2), root, "RUNNING", 1);
        detached.await_mode = AwaitMode::Detached;
        detached.parent_close_policy = Some(ParentClosePolicy::RequestCancel);
        walk.admit_level(1, vec![detached]);
        let report = walk.finish(root_node(root));
        let child = &report.root.children[0];
        assert_eq!(child.await_mode, AwaitMode::Detached);
        assert_eq!(
            child.parent_close_policy.as_deref(),
            Some("request_cancel"),
            "AC: detached children carry their parent_close_policy"
        );
    }

    #[test]
    fn dropped_parent_ids_are_capped_and_flagged() {
        let root = id(1);
        let mut walk = LineageWalk::new(root, generous());
        let many: Vec<uuid::Uuid> = (0..(TRUNCATED_PARENTS_CAP as u128 + 5))
            .map(|n| id(1000 + n).as_uuid())
            .collect();
        walk.record_probe_result(&many);
        let report = walk.finish(root_node(root));
        assert_eq!(report.truncated_parent_ids.len(), TRUNCATED_PARENTS_CAP);
        assert!(report.truncated_parents_capped, "overflow must be flagged");
    }

    // ── Summary mode ─────────────────────────────────────────────────────

    #[test]
    fn summary_counts_descendants_by_state_and_excludes_the_root() {
        let root = id(1);
        let mut walk = LineageWalk::new(root, generous());
        walk.admit_level(
            1,
            vec![
                row(id(2), root, "RUNNING", 1),
                row(id(3), root, "RUNNING", 2),
                row(id(4), root, "FAILED", 3),
            ],
        );
        walk.admit_level(2, vec![row(id(5), id(2), "COMPLETED", 4)]);
        let report = walk.finish(root_node(root));
        let summary = report.into_summary();

        assert_eq!(summary.total_descendants, 4);
        assert_eq!(summary.counts.get("running"), Some(&2));
        assert_eq!(summary.counts.get("failed"), Some(&1));
        assert_eq!(summary.counts.get("completed"), Some(&1));
        // The root is RUNNING but must NOT be counted among its own descendants.
        assert_eq!(
            summary.counts.values().sum::<i64>(),
            4,
            "AC: per-state DESCENDANT counts"
        );
        assert_eq!(
            summary.root.state, "RUNNING",
            "root state is echoed separately"
        );
    }

    #[test]
    fn summary_always_reports_every_known_state_key_even_at_zero() {
        // A client checking `counts["failed"] > 0` must not have to handle a
        // missing key.
        let root = id(1);
        let walk = LineageWalk::new(root, generous());
        let summary = walk.finish(root_node(root)).into_summary();
        for state in [
            "running",
            "failed",
            "completed",
            "cancelled",
            "timed_out",
            "terminated",
        ] {
            assert_eq!(
                summary.counts.get(state),
                Some(&0),
                "state key `{state}` must always be present"
            );
        }
        assert_eq!(summary.total_descendants, 0);
    }

    #[test]
    fn summary_preserves_the_truncation_verdict() {
        let root = id(1);
        let mut walk = LineageWalk::new(
            root,
            LineageLimits {
                max_depth: 20,
                max_nodes: 1,
            },
        );
        walk.admit_level(1, vec![row(id(2), root, "RUNNING", 1)]);
        let summary = walk.finish(root_node(root)).into_summary();
        assert!(summary.truncated);
        assert_eq!(summary.truncation_reason, Some(TruncationReason::MaxNodes));
        assert_ne!(summary.truncated_parent_ids, [] as [std::string::String; 0]);
    }

    // ── Root node projection ─────────────────────────────────────────────

    #[test]
    fn a_mid_tree_root_reports_its_own_parent_and_depth_zero() {
        // AC: "Rooting at a mid-tree node returns just the subtree below it."
        // The chosen root is always depth 0 even when it has a parent.
        let parent = id(99);
        let me = id(1);
        let node = lineage_root_node(&LineageChildRow {
            exec_id: me,
            parent_id: Some(parent),
            workflow_name: "mid_wf".to_string(),
            workflow_id: "wf-mid".to_string(),
            state: "RUNNING".to_string(),
            started_at: t(0),
            completed_at: None,
            shard_id: 3,
            await_mode: AwaitMode::Detached,
            parent_close_policy: Some(ParentClosePolicy::Terminate),
        });
        assert_eq!(node.depth, 0);
        assert_eq!(node.parent_id.as_deref(), Some(parent.to_string().as_str()));
        assert_eq!(node.shard_id, 3);
        assert_eq!(node.parent_close_policy.as_deref(), Some("terminate"));
        assert!(node.children.is_empty());
        let _ = ShardId::new(0);
    }
}

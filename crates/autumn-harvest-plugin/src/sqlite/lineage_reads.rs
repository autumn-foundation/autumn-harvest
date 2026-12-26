//! The lineage reads of the SQLite backend: the children page and the
//! tree.
//!
//! A Postgres lineage read walks the lineage one level at a time. Each level
//! reads every shard, because a child can live on another shard than its
//! parent. Slot mode can place a child in another slot file, so each level
//! here reads every file of the fleet:
//!
//! ```text
//! level d ──► each slot file and the control file
//!               ├─ a file of this host ──► its reader
//!               ├─ a slot of another host ──► its owner, through the inbox
//!               ├─ a slot with no file ──► no row, counted as read
//!               └─ a file that fails ──► an unavailable shard: partial
//!         ──► the child runs of the level, by the shard of their file
//!         ──► the relay rows that wait for their start, by target shard
//! ```
//!
//! A child whose start the relay has not run yet is only a relay row in the
//! file of its parent. The read shows it as a
//! [`PendingStart`](crate::lineage::PendingStart), as Postgres shows its own
//! relay rows. Outside slot mode each level reads the one file of the
//! request.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use autumn_harvest::ExecutionId;
use autumn_harvest::store::{AwaitMode, LineageChildRow, WorkflowChildRow};
use autumn_harvest_sqlite::{ChildRun, PendingChildStart};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use super::api::ApiState;
use super::fanout::{OwnerWatch, ShardFile};
use super::front::Forward;
use super::{HarvestSqlite, HarvestSqliteError};
use crate::lineage::{
    LineageLimits, LineageTreeReport, LineageWalk, PendingStart, lineage_root_node,
};
use crate::shard_fanout::{FanoutStatus, UnavailableShard};

/// One level of a lineage walk in one file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadLineageLevel {
    /// The parents of the level.
    pub parents: Vec<ExecutionId>,
    /// The most child runs that the file gives, over all parents. The relay
    /// rows that wait for their start have the same cap.
    pub limit: Option<u32>,
}

/// What one file holds of one level of a lineage walk.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LineageLevel {
    /// The child runs of the parents, oldest start first.
    pub children: Vec<ChildRun>,
    /// The children of the parents that wait for their start in another file.
    pub pending: Vec<PendingChildStart>,
}

impl Forward for ReadLineageLevel {
    type Output = LineageLevel;
    const READ: bool = true;

    /// A missing slot file holds no child.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(LineageLevel::default())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { parents, limit } = self;
        file.read(move |reader| {
            Ok(LineageLevel {
                children: reader.children(&parents, limit)?,
                pending: reader.pending_child_starts(&parents, limit)?,
            })
        })
        .await
    }
}

/// The parents of one file that have a child run or a start that waits for
/// the relay.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeLineage {
    /// The parents to probe.
    pub parents: Vec<ExecutionId>,
}

impl Forward for ProbeLineage {
    type Output = Vec<ExecutionId>;
    const READ: bool = true;

    /// A missing slot file holds no child.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { parents } = self;
        file.read(move |reader| {
            let mut found = reader.parents_with_children(&parents)?;
            // The probe reads the parents only, so a relay backlog costs no
            // rows.
            for parent in reader.parents_with_pending_child_starts(&parents)? {
                if !found.contains(&parent) {
                    found.push(parent);
                }
            }
            Ok(found)
        })
        .await
    }
}

/// Send `op` to each file of the lineage fan-out, in ascending shard order.
/// Each answer carries the shard of its file. A slot with no file gives the
/// answer of a missing file.
///
/// `owners` is the watch of the whole walk. A host that stayed silent at an
/// earlier level fails at once here, so a host that is down costs one
/// deadline for the walk.
async fn each_file<W: Forward + Clone + Sync>(
    state: &ApiState,
    owners: &mut OwnerWatch,
    op: &W,
) -> Vec<(i32, Result<W::Output, String>)> {
    let mut answers = Vec::new();
    let watch = std::mem::replace(owners, OwnerWatch::new());
    let mut files = super::fanout::lineage_files(state, watch);
    while let Some(ShardFile { shard_id, file }) = files.next().await {
        let answer = match file {
            Ok(Some(handle)) => handle.forward(op.clone()).await,
            Ok(None) => op.absent(),
            Err(error) => Err(error),
        };
        answers.push((shard_id, answer.map_err(|error| error.to_string())));
    }
    *owners = files.into_owners();
    answers
}

/// The shards of one lineage walk: those that answered, and the first error
/// of each shard that failed.
///
/// A shard that fails at one level misses the children of that level. So it
/// stays unavailable for the whole walk, as on Postgres.
#[derive(Default)]
struct Tally {
    errors: BTreeMap<i32, String>,
    observed: BTreeSet<i32>,
}

impl Tally {
    /// Keep the answers of the files that answered, and count each file.
    fn absorb<T>(&mut self, answers: Vec<(i32, Result<T, String>)>) -> Vec<(i32, T)> {
        let mut kept = Vec::new();
        for (shard_id, answer) in answers {
            match answer {
                Ok(answer) => {
                    self.observed.insert(shard_id);
                    kept.push((shard_id, answer));
                }
                Err(error) => {
                    self.errors.entry(shard_id).or_insert(error);
                }
            }
        }
        kept
    }

    /// The shards that failed, in shard order.
    fn unavailable(&self) -> Vec<UnavailableShard> {
        self.errors
            .iter()
            .map(|(shard_id, reason)| UnavailableShard {
                shard_id: *shard_id,
                reason: reason.clone(),
            })
            .collect()
    }

    /// The status of a children read. A shard that failed at any level does
    /// not count as inspected, as on the Postgres children route.
    fn children_status(&self) -> FanoutStatus {
        let inspected = self
            .observed
            .iter()
            .filter(|shard| !self.errors.contains_key(shard))
            .count();
        FanoutStatus::from_counts(inspected, self.errors.len())
    }

    /// The status of a tree read. Each shard that answered once counts as
    /// inspected, as on the Postgres tree route.
    fn tree_status(&self) -> FanoutStatus {
        FanoutStatus::from_counts(self.observed.len(), self.errors.len())
    }
}

/// The mode of a stored child run.
const fn await_mode(child: &ChildRun) -> AwaitMode {
    if child.detached {
        AwaitMode::Detached
    } else {
        AwaitMode::Awaited
    }
}

/// The parent-close policy of a stored child run.
fn close_policy(child: &ChildRun) -> Option<autumn_harvest::ParentClosePolicy> {
    child
        .parent_close_policy
        .as_deref()
        .and_then(|policy| policy.parse().ok())
}

/// A stored time, or the Unix epoch when the row has none.
fn or_epoch(at: Option<Timestamp>) -> Timestamp {
    at.unwrap_or(Timestamp::UNIX_EPOCH)
}

fn child_row(child: ChildRun, depth: u8, shard_id: i32) -> WorkflowChildRow {
    WorkflowChildRow {
        exec_id: child.exec_id,
        await_mode: await_mode(&child),
        parent_close_policy: close_policy(&child),
        workflow_name: child.workflow_name,
        status: child.state,
        started_at: or_epoch(child.started_at),
        completed_at: child.closed_at,
        error_summary: autumn_harvest::store::summarize_error(child.error),
        shard_id,
        depth,
    }
}

fn lineage_row(child: ChildRun, shard_id: i32) -> LineageChildRow {
    LineageChildRow {
        exec_id: child.exec_id,
        parent_id: Some(child.parent),
        await_mode: await_mode(&child),
        parent_close_policy: close_policy(&child),
        workflow_name: child.workflow_name,
        workflow_id: child.workflow_id,
        state: child.state,
        started_at: or_epoch(child.started_at),
        completed_at: child.closed_at,
        shard_id,
    }
}

/// The shared form of a relay row that waits for its start.
fn pending_start(start: PendingChildStart) -> PendingStart {
    PendingStart {
        parent_close_policy: start
            .parent_close_policy
            .as_deref()
            .and_then(|policy| policy.parse().ok()),
        child: start.child,
        parent: start.parent,
        workflow_name: start.workflow_name,
        target_shard: start.target_shard,
        recorded_at: start.recorded_at,
    }
}

/// The descendants of `root` down to `max_depth`, from every file, as the
/// Postgres children route reads them. Depth 0 is the direct children.
pub(super) struct Descendants {
    /// Each descendant once, by level.
    pub(super) rows: Vec<WorkflowChildRow>,
    /// Whether each file answered.
    pub(super) status: FanoutStatus,
    /// Each file that failed.
    pub(super) unavailable_shards: Vec<UnavailableShard>,
}

/// Walk the descendants of `root`. See [`Descendants`].
pub(super) async fn descendants(state: &ApiState, root: ExecutionId, max_depth: u8) -> Descendants {
    let mut tally = Tally::default();
    let mut owners = OwnerWatch::new();
    let mut rows = Vec::new();
    let mut seen = HashSet::from([root]);
    let mut frontier = vec![root];
    for depth in 0..=max_depth {
        if frontier.is_empty() {
            break;
        }
        let op = ReadLineageLevel {
            parents: frontier,
            limit: None,
        };
        let mut next = Vec::new();
        let mut pending = Vec::new();
        for (shard_id, level) in tally.absorb(each_file(state, &mut owners, &op).await) {
            for child in level.children {
                // A corrupt parent link can form a cycle. Each run counts once.
                if seen.insert(child.exec_id) {
                    next.push(child.exec_id);
                    rows.push(child_row(child, depth, shard_id));
                }
            }
            pending.extend(level.pending.into_iter().map(pending_start));
        }
        for start in crate::lineage::unstarted(pending, |child| seen.contains(&child)) {
            seen.insert(start.child);
            rows.push(start.child_row(depth));
        }
        frontier = next;
    }
    Descendants {
        rows,
        status: tally.children_status(),
        unavailable_shards: tally.unavailable(),
    }
}

/// The lineage report of `root`, by the walk of the Postgres tree route,
/// over every file.
pub(super) async fn lineage_report(
    state: &ApiState,
    root: &LineageChildRow,
    limits: LineageLimits,
) -> LineageTreeReport {
    let mut tally = Tally::default();
    let mut owners = OwnerWatch::new();
    let mut walk = LineageWalk::new(root.exec_id, limits);
    let mut frontier = vec![root.exec_id.as_uuid()];
    for depth in 1..=limits.max_depth {
        if frontier.is_empty() || walk.is_exhausted() {
            break;
        }
        // One row past the budget, so the walk sees an overflow. The relay
        // rows use the same window, so a relay backlog costs one window too.
        let window = walk.fetch_window();
        let op = ReadLineageLevel {
            parents: frontier.into_iter().map(ExecutionId::from_uuid).collect(),
            limit: Some(window.sqlite_limit()),
        };
        let mut rows = Vec::new();
        let mut pending = Vec::new();
        let mut saturated = false;
        for (shard_id, level) in tally.absorb(each_file(state, &mut owners, &op).await) {
            saturated |=
                window.is_full(level.children.len()) || window.is_full(level.pending.len());
            rows.extend(
                level
                    .children
                    .into_iter()
                    .map(|child| lineage_row(child, shard_id)),
            );
            pending.extend(level.pending.into_iter().map(pending_start));
        }
        let found: HashSet<ExecutionId> = rows.iter().map(|row| row.exec_id).collect();
        rows.extend(
            crate::lineage::unstarted(pending, |child| found.contains(&child))
                .into_iter()
                .map(PendingStart::lineage_row),
        );
        frontier = walk.admit_level(depth, rows);
        if saturated {
            walk.note_saturated_fetch_window();
        }
    }
    // Name only the unexpanded leaves that have children.
    if !frontier.is_empty() {
        let op = ProbeLineage {
            parents: frontier.into_iter().map(ExecutionId::from_uuid).collect(),
        };
        let with_children: Vec<uuid::Uuid> = tally
            .absorb(each_file(state, &mut owners, &op).await)
            .into_iter()
            .flat_map(|(_, parents)| parents)
            .map(|parent| parent.as_uuid())
            .collect();
        walk.record_probe_result(&with_children);
    }
    let mut report = walk.finish(lineage_root_node(root));
    report.status = tally.tree_status();
    report.unavailable_shards = tally.unavailable();
    report
}

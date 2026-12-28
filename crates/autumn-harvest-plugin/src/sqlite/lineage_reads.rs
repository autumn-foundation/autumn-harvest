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
use autumn_harvest_sqlite::{ChildRun, HeldChildRun, PendingChildStart, PendingChildStartPage};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use super::api::ApiState;
use super::fanout::{OwnerWatch, ShardFile};
use super::front::Forward;
use super::{HarvestSqlite, HarvestSqliteError};
use crate::lineage::{
    LineageLimits, LineageTreeReport, LineageWalk, PendingPage, PendingPageRows, PendingStart,
    lineage_root_node,
};
use crate::shard_fanout::{FanoutStatus, UnavailableShard};

/// One level of a lineage walk in one file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadLineageLevel {
    /// The parents of the level.
    pub parents: Vec<ExecutionId>,
    /// The most child runs that the file gives, over all parents. The relay
    /// rows that wait for their start have the same cap, unless `pending`
    /// reads them for a children page.
    pub limit: Option<u32>,
    /// How the level reads the relay rows that wait for their start.
    #[serde(default)]
    pub pending: PendingRead,
    /// Whether the level reads the child runs. A level reads its relay rows
    /// in one op and its child runs in a second op. So the relay rows of
    /// every file come first. See [`crate::lineage::relay_rows_first`].
    /// An op of an older host has no such field, and reads both.
    #[serde(default = "reads_children")]
    pub children: bool,
}

/// The default of [`ReadLineageLevel::children`].
const fn reads_children() -> bool {
    true
}

/// How one level of a lineage walk reads the relay rows that wait for
/// their start.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub enum PendingRead {
    /// The oldest rows first, at most the `limit` of the level.
    #[default]
    Limit,
    /// One window of a children page. See [`PendingPage`].
    Page(PendingChildStartPage),
    /// No row, for a page whose status filter selects no relay row.
    Skip,
}

/// One more window of the relay rows of a children page in one file. See
/// [`PendingPage`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadPendingStarts {
    /// The parents of the level.
    pub parents: Vec<ExecutionId>,
    /// The window.
    pub page: PendingChildStartPage,
}

impl Forward for ReadPendingStarts {
    type Output = Vec<PendingChildStart>;
    const READ: bool = true;

    /// A missing slot file holds no relay row.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { parents, page } = self;
        file.read(move |reader| reader.pending_child_starts_page(&parents, &page))
            .await
    }
}

/// The SQLite form of the relay read of `page`.
fn sqlite_page(page: &PendingPage) -> PendingChildStartPage {
    PendingChildStartPage {
        workflow_name: page.workflow_name().map(str::to_owned),
        before: page
            .before()
            .map(|(at, child)| (at, ExecutionId::from_uuid(child))),
        limit: page.window().sqlite_limit(),
    }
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
        let Self {
            parents,
            limit,
            pending,
            children,
        } = self;
        file.read(move |reader| {
            let pending = match pending {
                PendingRead::Limit => reader.pending_child_starts(&parents, limit)?,
                PendingRead::Page(page) => reader.pending_child_starts_page(&parents, &page)?,
                PendingRead::Skip => Vec::new(),
            };
            let children = if children {
                reader.children(&parents, limit)?
            } else {
                Vec::new()
            };
            Ok(LineageLevel { children, pending })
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

/// The parents of one file that have a child that retention demoted into a
/// summary row. Retention collects the run of such a child, so a tree walk
/// cannot see it. The tree names these parents, as on Postgres.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeSummaryChildren {
    /// The parents to probe.
    pub parents: Vec<ExecutionId>,
}

impl Forward for ProbeSummaryChildren {
    type Output = Vec<ExecutionId>;
    const READ: bool = true;

    /// A missing slot file holds no summary.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { parents } = self;
        file.read(move |reader| reader.parents_with_summary_children(&parents))
            .await
    }
}

/// The runs of `children` that one file holds.
///
/// A tree level asks the target file of each relay row that it did not
/// list, when the window of that file came back full. See
/// [`crate::lineage::cut_by_window`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeExecutions {
    /// The children to look for.
    pub children: Vec<ExecutionId>,
}

impl Forward for ProbeExecutions {
    type Output = Vec<ExecutionId>;
    const READ: bool = true;

    /// A missing slot file holds no run.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { children } = self;
        file.read(move |reader| reader.existing_executions(&children))
            .await
    }
}

/// The child runs of `children` that one file holds.
///
/// A children page asks the target file of each relay row that no child
/// read listed. See [`crate::lineage::split_held`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadHeldChildren {
    /// The children to read.
    pub children: Vec<ExecutionId>,
}

impl Forward for ReadHeldChildren {
    type Output = Vec<HeldChildRun>;
    const READ: bool = true;

    /// A missing slot file holds no run.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { children } = self;
        file.read(move |reader| reader.child_runs_by_id(&children))
            .await
    }
}

/// The runs of the children of `pending` that their target file holds
/// already, for a children page.
///
/// Each target file gets one read for all its children. A file that fails
/// counts as unavailable, and the relay row stays.
async fn held_children(
    state: &ApiState,
    tally: &mut Tally,
    owners: &mut OwnerWatch,
    pending: &[PendingStart],
) -> Vec<WorkflowChildRow> {
    let by_target = crate::lineage::children_by_target(pending);
    if by_target.is_empty() {
        return Vec::new();
    }
    let answers = each_file_with(state, owners, |shard_id| {
        by_target.get(&shard_id).map(|children| ReadHeldChildren {
            children: children.clone(),
        })
    })
    .await;
    tally
        .absorb(answers)
        .into_iter()
        .flat_map(|(shard_id, runs)| runs.into_iter().map(move |run| held_row(run, shard_id)))
        .collect()
}

/// The children of `pending` that their target file holds already.
///
/// The relay creates a child in its target file before it marks the relay
/// row. Each target file gets one read for all its children. A file that
/// fails counts as unavailable, and the relay row stays.
async fn started_children(
    state: &ApiState,
    tally: &mut Tally,
    owners: &mut OwnerWatch,
    pending: &[PendingStart],
) -> HashSet<ExecutionId> {
    let by_target = crate::lineage::children_by_target(pending);
    if by_target.is_empty() {
        return HashSet::new();
    }
    let answers = each_file_with(state, owners, |shard_id| {
        by_target.get(&shard_id).map(|children| ProbeExecutions {
            children: children.clone(),
        })
    })
    .await;
    tally
        .absorb(answers)
        .into_iter()
        .flat_map(|(_, held)| held)
        .collect()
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
    each_file_with(state, owners, |_| Some(op.clone())).await
}

/// Send the op that `op_of` gives for the shard of each file, as
/// [`each_file`] does. A file with no op gets no answer.
///
/// A file of this host answers at once, one file at a time, so the fan-out
/// holds one open file at a time. A slot of another host answers through
/// the inbox, and a host that is down answers only at the deadline. So the
/// ops to other hosts all go out first, and the read waits for them
/// together. A level over many hosts that are down then waits one
/// deadline, not one for each host. The answers come back in shard order.
async fn each_file_with<W: Forward + Sync>(
    state: &ApiState,
    owners: &mut OwnerWatch,
    op_of: impl Fn(i32) -> Option<W>,
) -> Vec<(i32, Result<W::Output, String>)> {
    let mut answers = Vec::new();
    let mut remote = Vec::new();
    let watch = std::mem::take(owners);
    let mut files = super::fanout::lineage_files(state, watch);
    while let Some(ShardFile { shard_id, file }) = files.next().await {
        let Some(op) = op_of(shard_id) else {
            continue;
        };
        let answer = match file {
            Ok(Some(handle)) if handle.is_front() => {
                remote.push(async move {
                    let answer = handle.forward(op).await;
                    (shard_id, answer.map_err(|error| error.to_string()))
                });
                continue;
            }
            Ok(Some(handle)) => handle.forward(op).await,
            Ok(None) => op.absent(),
            Err(error) => Err(error),
        };
        answers.push((shard_id, answer.map_err(|error| error.to_string())));
    }
    *owners = files.into_owners();
    answers.extend(futures::future::join_all(remote).await);
    answers.sort_by_key(|(shard_id, _)| *shard_id);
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

/// The child row of a run that a children page reads by its id. The page
/// lists its direct children, so the row is at depth 0.
fn held_row(run: HeldChildRun, shard_id: i32) -> WorkflowChildRow {
    let parent_close_policy = run
        .parent_close_policy
        .as_deref()
        .and_then(|policy| policy.parse().ok());
    WorkflowChildRow {
        exec_id: run.exec_id,
        await_mode: if run.parent_close_policy.is_some() {
            AwaitMode::Detached
        } else {
            AwaitMode::Awaited
        },
        parent_close_policy,
        workflow_name: run.workflow_name,
        status: run.state,
        started_at: or_epoch(run.started_at),
        completed_at: run.closed_at,
        error_summary: autumn_harvest::store::summarize_error(run.error),
        shard_id,
        depth: 0,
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

/// The state that both reads of one lineage level change: the tally of
/// the shards, and the owner watch of the walk.
#[derive(Default)]
struct Reads {
    tally: Tally,
    owners: OwnerWatch,
}

/// Walk the descendants of `root` for the children page of `filters`. See
/// [`Descendants`].
///
/// The page reads its relay rows with [`PendingPage`], as on Postgres. A
/// status filter that selects no relay row reads none. Page mode reads the
/// run of each relay row from its target file, with
/// [`crate::lineage::split_held`], at each depth. Each level
/// reads the relay rows of every file before the child runs of any file,
/// with [`crate::lineage::relay_rows_first`].
pub(super) async fn descendants(
    state: &ApiState,
    root: ExecutionId,
    filters: &crate::api::WorkflowChildrenFilters,
) -> Descendants {
    let page = PendingPage::of(filters);
    let page = page.as_ref();
    let mut reads = Reads::default();
    let mut rows = Vec::new();
    let mut seen = HashSet::from([root]);
    let mut frontier = vec![root];
    for depth in 0..=filters.max_depth {
        if frontier.is_empty() {
            break;
        }
        let parents = frontier;
        let seen_before = &seen;
        let ((pending, started), level) = crate::lineage::relay_rows_first(
            &mut reads,
            async |reads: &mut Reads| {
                let Some(page) = page else {
                    return (Vec::new(), Vec::new());
                };
                let op = ReadLineageLevel {
                    parents: parents.clone(),
                    limit: None,
                    pending: PendingRead::Page(sqlite_page(page)),
                    children: false,
                };
                let answers = each_file(state, &mut reads.owners, &op).await;
                let windows = reads
                    .tally
                    .absorb(answers)
                    .into_iter()
                    .map(|(shard_id, level)| (shard_id, level.pending))
                    .collect();
                pending_page(
                    state,
                    reads,
                    PageLevel {
                        parents: &parents,
                        first: page,
                        filters,
                    },
                    windows,
                    seen_before,
                )
                .await
            },
            async |reads: &mut Reads| {
                let op = ReadLineageLevel {
                    parents: parents.clone(),
                    limit: None,
                    pending: PendingRead::Skip,
                    children: true,
                };
                let answers = each_file(state, &mut reads.owners, &op).await;
                reads.tally.absorb(answers)
            },
        )
        .await;
        let mut next = Vec::new();
        for (shard_id, level) in level {
            for child in level.children {
                // A corrupt parent link can form a cycle. Each run counts once.
                if seen.insert(child.exec_id) {
                    next.push(child.exec_id);
                    rows.push(child_row(child, depth, shard_id));
                }
            }
        }
        // The child read can list a child that the relay read gave too.
        // That child shows once, as the child read gives it. Its own
        // children belong to the next level.
        for mut run in started {
            if seen.insert(run.exec_id) {
                next.push(run.exec_id);
                run.depth = depth;
                rows.push(run);
            }
        }
        for start in pending {
            if seen.insert(start.child) {
                rows.push(start.child_row(depth));
            }
        }
        frontier = next;
    }
    Descendants {
        rows,
        status: reads.tally.children_status(),
        unavailable_shards: reads.tally.unavailable(),
    }
}

/// The relay read of one level of a children page.
#[derive(Clone, Copy)]
struct PageLevel<'a> {
    /// The parents of the level.
    parents: &'a [ExecutionId],
    /// The first window of each file.
    first: &'a PendingPage,
    /// The filters of the page. They apply to the run of each relay row.
    filters: &'a crate::api::WorkflowChildrenFilters,
}

/// The relay rows of the parents of `level` on one children page, from
/// the first window of each file in `windows`. See [`PendingPage`].
///
/// A row whose child is in `seen` drops. The read asks the target file of
/// each row left for the run of its child.
/// See [`crate::lineage::split_held`]. The second value holds
/// the runs that show in place of a relay row. Each such run counts toward
/// the window, as [`PendingPageRows`] says. A file whose full window
/// left the page short gives its next window, until each file fills the
/// page or runs out. A file that fails a next window counts as
/// unavailable, and its rows drop, as on Postgres. A file that reaches the
/// window cap keeps its rows, and counts as unavailable with
/// [`crate::lineage::capped_reason`].
async fn pending_page(
    state: &ApiState,
    reads: &mut Reads,
    level: PageLevel<'_>,
    windows: Vec<(i32, Vec<PendingChildStart>)>,
    seen: &HashSet<ExecutionId>,
) -> (Vec<PendingStart>, Vec<WorkflowChildRow>) {
    let PageLevel {
        parents,
        first,
        filters,
    } = level;
    let mut kept: BTreeMap<i32, PendingPageRows> = BTreeMap::new();
    let mut pages: BTreeMap<i32, PendingPage> = windows
        .iter()
        .map(|(shard_id, _)| (*shard_id, first.clone()))
        .collect();
    let mut answers = windows;
    loop {
        let mut windows_read = Vec::new();
        for (shard_id, read) in answers {
            let Some(page) = pages.remove(&shard_id) else {
                continue;
            };
            let read: Vec<PendingStart> = read.into_iter().map(pending_start).collect();
            let left = crate::lineage::unstarted(read.clone(), |child| seen.contains(&child));
            windows_read.push((shard_id, page, read, left));
        }
        let unlisted: Vec<PendingStart> = windows_read
            .iter()
            .flat_map(|(_, _, _, left)| left.iter().cloned())
            .collect();
        let runs = held_children(state, &mut reads.tally, &mut reads.owners, &unlisted).await;
        let mut more = BTreeMap::new();
        for (shard_id, page, read, left) in windows_read {
            let split = crate::lineage::split_held(left, runs.clone(), filters);
            let rows = kept.entry(shard_id).or_default();
            if let Some(next) = rows.absorb(&page, &read, split) {
                more.insert(shard_id, next);
            }
        }
        if more.is_empty() {
            break;
        }
        let replies = each_file_with(state, &mut reads.owners, |shard_id| {
            more.get(&shard_id).map(|page| ReadPendingStarts {
                parents: parents.to_vec(),
                page: sqlite_page(page),
            })
        })
        .await;
        answers = reads.tally.absorb(replies);
        for shard_id in more.keys() {
            if !answers.iter().any(|(answered, _)| answered == shard_id)
                && let Some(rows) = kept.get_mut(shard_id)
            {
                rows.pending.clear();
            }
        }
        pages = more;
    }
    let mut pending = Vec::new();
    let mut started = Vec::new();
    for (shard_id, rows) in kept {
        if rows.capped {
            reads
                .tally
                .errors
                .entry(shard_id)
                .or_insert_with(crate::lineage::capped_reason);
        }
        pending.extend(rows.pending);
        started.extend(rows.started);
    }
    (pending, started)
}

/// The lineage report of `root`, by the walk of the Postgres tree route,
/// over every file.
pub(super) async fn lineage_report(
    state: &ApiState,
    root: &LineageChildRow,
    limits: LineageLimits,
) -> LineageTreeReport {
    let mut reads = Reads::default();
    let mut walk = LineageWalk::new(root.exec_id, limits);
    let mut frontier = vec![root.exec_id.as_uuid()];
    for depth in 1..=limits.max_depth {
        if frontier.is_empty() || walk.is_exhausted() {
            break;
        }
        // One row past the budget, so the walk sees an overflow. The relay
        // rows use the same window, so a relay backlog costs one window too.
        let window = walk.fetch_window();
        let parents: Vec<ExecutionId> = frontier.into_iter().map(ExecutionId::from_uuid).collect();
        let level_op = |pending, children| ReadLineageLevel {
            parents: parents.clone(),
            limit: Some(window.sqlite_limit()),
            pending,
            children,
        };
        let (relay, level) = crate::lineage::relay_rows_first(
            &mut reads,
            async |reads: &mut Reads| {
                let op = level_op(PendingRead::Limit, false);
                let answers = each_file(state, &mut reads.owners, &op).await;
                reads.tally.absorb(answers)
            },
            async |reads: &mut Reads| {
                let op = level_op(PendingRead::Skip, true);
                let answers = each_file(state, &mut reads.owners, &op).await;
                reads.tally.absorb(answers)
            },
        )
        .await;
        let mut rows = Vec::new();
        let mut pending = Vec::new();
        let mut saturated = false;
        let mut full = BTreeSet::new();
        for (shard_id, level) in level {
            if window.is_full(level.children.len()) {
                full.insert(shard_id);
                saturated = true;
            }
            rows.extend(
                level
                    .children
                    .into_iter()
                    .map(|child| lineage_row(child, shard_id)),
            );
        }
        for (_, level) in relay {
            saturated |= window.is_full(level.pending.len());
            pending.extend(level.pending.into_iter().map(pending_start));
        }
        let found: HashSet<ExecutionId> = rows.iter().map(|row| row.exec_id).collect();
        let unlisted = crate::lineage::unstarted(pending, |child| found.contains(&child));
        // A full window can leave out a child that the relay created
        // already. So its target file says whether it holds the child.
        let cut = crate::lineage::cut_by_window(&unlisted, &full);
        let held = started_children(state, &mut reads.tally, &mut reads.owners, &cut).await;
        rows.extend(
            crate::lineage::unstarted(unlisted, |child| held.contains(&child))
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
        let answers = each_file(state, &mut reads.owners, &op).await;
        let with_children: Vec<uuid::Uuid> = reads
            .tally
            .absorb(answers)
            .into_iter()
            .flat_map(|(_, parents)| parents)
            .map(|parent| parent.as_uuid())
            .collect();
        walk.record_probe_result(&with_children);
    }
    // Retention can demote a terminal child into a summary row while its
    // parent is still live. Its run is then gone, so the walk above cannot
    // see it. The probe asks for every admitted node, not only the leaves,
    // as on Postgres.
    let admitted = walk.admitted_ids();
    if !admitted.is_empty() {
        let op = ProbeSummaryChildren {
            parents: admitted.into_iter().map(ExecutionId::from_uuid).collect(),
        };
        let answers = each_file(state, &mut reads.owners, &op).await;
        let parents: Vec<uuid::Uuid> = reads
            .tally
            .absorb(answers)
            .into_iter()
            .flat_map(|(_, parents)| parents)
            .map(|parent| parent.as_uuid())
            .collect();
        walk.record_retained_summary_parents(&parents);
    }
    let mut report = walk.finish(lineage_root_node(root));
    report.status = reads.tally.tree_status();
    report.unavailable_shards = reads.tally.unavailable();
    report
}

/// One open child of a run, for the stack and the diagnosis.
#[derive(Debug, Clone)]
pub(super) struct OpenChild {
    /// The id of the child.
    pub(super) exec_id: ExecutionId,
    /// The workflow type of the child.
    pub(super) workflow_name: String,
    /// The state of the child, or `PENDING_START` for a relay row.
    pub(super) state: String,
    /// Whether the child is detached. A detached child never wakes its
    /// parent.
    pub(super) detached: bool,
}

/// Log each file of a read of the children of `parent` that failed. The
/// stack, the diagnosis and the UI detail have no `partial` marker.
fn warn_failed(reads: &Reads, parent: ExecutionId) {
    for failed in reads.tally.unavailable() {
        tracing::warn!(
            shard_id = failed.shard_id,
            %parent,
            reason = %failed.reason,
            "a file gave no children of the run"
        );
    }
}

/// The open children of `parent` in every file of the lineage fan-out, in
/// id order. A relay row that waits for its start shows as
/// [`crate::lineage::PENDING_START`].
///
/// Slot mode can place a child in another slot file, so the read asks
/// each file, as a children page does. It reads the relay rows first, with
/// [`crate::lineage::relay_rows_first`]. A child that both reads give
/// shows once, as its run. Outside slot mode it reads the file of the
/// request.
pub(super) async fn open_children(state: &ApiState, parent: ExecutionId) -> Vec<OpenChild> {
    let mut reads = Reads::default();
    let level_op = |pending, children| ReadLineageLevel {
        parents: vec![parent],
        limit: None,
        pending,
        children,
    };
    let (relay, level) = crate::lineage::relay_rows_first(
        &mut reads,
        async |reads: &mut Reads| {
            let op = level_op(PendingRead::Limit, false);
            let answers = each_file(state, &mut reads.owners, &op).await;
            reads.tally.absorb(answers)
        },
        async |reads: &mut Reads| {
            let op = level_op(PendingRead::Skip, true);
            let answers = each_file(state, &mut reads.owners, &op).await;
            reads.tally.absorb(answers)
        },
    )
    .await;
    warn_failed(&reads, parent);
    let all: Vec<ChildRun> = level
        .into_iter()
        .flat_map(|(_, level)| level.children)
        .collect();
    // A relay row can still wait when its child ended. Each child that a
    // file holds hides its row, so the row of an ended child drops.
    let mut shown: HashSet<ExecutionId> = all.iter().map(|child| child.exec_id).collect();
    let mut children: Vec<OpenChild> = all
        .into_iter()
        .filter(|child| !crate::api::is_terminal_state(&child.state))
        .map(|child| OpenChild {
            exec_id: child.exec_id,
            detached: child.detached,
            workflow_name: child.workflow_name,
            state: child.state,
        })
        .collect();
    children.extend(
        relay
            .into_iter()
            .flat_map(|(_, level)| level.pending)
            .filter(|start| shown.insert(start.child))
            .map(|start| OpenChild {
                exec_id: start.child,
                detached: start.parent_close_policy.is_some(),
                workflow_name: start.workflow_name,
                state: crate::lineage::PENDING_START.to_owned(),
            }),
    );
    children.sort_by_key(|child| child.exec_id.as_uuid());
    children
}

/// The direct child runs of `parent` in every file of the lineage fan-out,
/// oldest start first, at most `limit`. The UI detail shows them.
pub(super) async fn direct_children(
    state: &ApiState,
    parent: ExecutionId,
    limit: u32,
) -> Vec<ChildRun> {
    let mut reads = Reads::default();
    let op = ReadLineageLevel {
        parents: vec![parent],
        limit: Some(limit),
        pending: PendingRead::Skip,
        children: true,
    };
    let answers = each_file(state, &mut reads.owners, &op).await;
    let mut children: Vec<ChildRun> = reads
        .tally
        .absorb(answers)
        .into_iter()
        .flat_map(|(_, level)| level.children)
        .collect();
    warn_failed(&reads, parent);
    children.sort_by_key(|child| (child.started_at, child.exec_id.as_uuid()));
    children.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    children
}

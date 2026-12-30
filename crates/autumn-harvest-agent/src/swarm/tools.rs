//! The tools of a swarm member (issue #2814).
//!
//! [`SwarmTools`] gives a member six tools over one [`Swarm`]. The member is
//! the session of the run. A durable agent has its agent id as its session.
//! Each write names the idempotency key of its call, so a call that runs
//! again after a crash writes once.
//!
//! The tools never show a score unless [`SwarmPolicy::reveal_scores`] is
//! set, and no tool runs the judge on demand.
//!
//! [`SwarmPolicy::reveal_scores`]: super::SwarmPolicy::reveal_scores

use std::sync::Arc;

use autumn_harvest::swarm_board::{ItemQuery, ItemRow, MergeRow, PostRow};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::Verdict;
use super::board::{ClaimOutcome, STALE_BASE, Swarm};
use super::kernel::{FenceRefusal, ItemStatus};
use crate::error::AgentError;
use crate::model::BoxFuture;
use crate::reversibility::{
    Builtin, CompensationStatus, Executed, Inverse, Reversibility, TargetRef, UndoToken,
};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::workspace::Workspace;

/// The name of the tool that reads the board.
pub const BOARD_TOOL: &str = "swarm_board";

/// The name of the tool that adds a post.
pub const POST_TOOL: &str = "swarm_post";

/// The name of the tool that claims an item.
pub const CLAIM_TOOL: &str = "swarm_claim";

/// The name of the tool that renews a lease.
pub const RENEW_TOOL: &str = "swarm_renew";

/// The name of the tool that releases a claim.
pub const RELEASE_TOOL: &str = "swarm_release";

/// The name of the tool that submits a change to the merge gate.
pub const SUBMIT_TOOL: &str = "swarm_submit";

/// The default number of items and posts that one board read returns.
pub const DEFAULT_BOARD_LIMIT: u32 = 50;

/// The hint of a refusal with [`FenceRefusal::StaleEpoch`]. The board shows
/// the current epoch, so the member can recover with one read.
const EPOCH_HINT: &str = "you hold this item at another epoch; read its current epoch with swarm_board, then call again with that epoch";

/// The six tools of a member of one swarm.
#[derive(Debug, Clone)]
pub struct SwarmTools {
    swarm: Arc<Swarm>,
}

impl SwarmTools {
    /// The tools of `swarm`.
    #[must_use]
    pub const fn new(swarm: Arc<Swarm>) -> Self {
        Self { swarm }
    }

    /// Every tool, ready for `AgentHarness::tools`.
    #[must_use]
    pub fn tools(&self) -> Vec<Arc<dyn Tool>> {
        [
            Kind::Board,
            Kind::Post,
            Kind::Claim,
            Kind::Renew,
            Kind::Release,
            Kind::Submit,
        ]
        .into_iter()
        .map(|kind| {
            Arc::new(SwarmTool {
                swarm: self.swarm.clone(),
                kind,
            }) as Arc<dyn Tool>
        })
        .collect()
    }
}

/// Which tool a [`SwarmTool`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Board,
    Post,
    Claim,
    Renew,
    Release,
    Submit,
}

/// One tool of a swarm member.
#[derive(Debug)]
struct SwarmTool {
    swarm: Arc<Swarm>,
    kind: Kind,
}

/// The undo of a claim that took an item: the item and the epoch of the
/// claim (issue #3051). It is the data of the [`Inverse::Native`] of the
/// token.
///
/// A claim stamps no key on the board. Its epoch is its key: the board
/// moves the epoch on at each new claim, so the pair names one claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClaimUndo {
    /// The item that the claim took.
    item: String,
    /// The epoch of the claim.
    epoch: u64,
}

/// The member of the call: its session.
///
/// Each call reads it before it acts, so a call with no session is refused
/// (issue #3012). The input readers below refuse a missing field the same
/// way.
fn member(ctx: &ToolContext) -> Result<String, AgentError> {
    ctx.session_id
        .as_ref()
        .map(|session| session.as_str().to_owned())
        .ok_or_else(|| {
            AgentError::refused("the swarm tools need a session; run them in a durable agent")
        })
}

/// The idempotency key of the call. It is the legacy key of the board:
/// a post and a submit stamp it on their write (issue #3051).
fn call_key(ctx: &ToolContext) -> String {
    format!("{}:{}:{}", ctx.run_id.as_str(), ctx.step, ctx.call_id)
}

/// The text field `name` of `input`.
fn text<'a>(input: &'a Value, name: &str) -> Result<&'a str, AgentError> {
    input
        .get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| AgentError::refused(format!("the input needs the text field {name:?}")))
}

/// The optional field `name` of `input`, read by `read`.
///
/// A missing field and a null field are `None`. A field of another shape is
/// refused with `expected` (issue #2918). A silent default there hides the
/// mistake of the model: a cursor passed as a string read every post again.
fn optional<'a, T>(
    input: &'a Value,
    name: &str,
    expected: &str,
    read: impl FnOnce(&'a Value) -> Option<T>,
) -> Result<Option<T>, AgentError> {
    match input.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => read(value).map(Some).ok_or_else(|| {
            AgentError::refused(format!("the optional field {name:?} must be {expected}"))
        }),
    }
}

/// The optional text field `name` of `input`.
fn opt_text<'a>(input: &'a Value, name: &str) -> Result<Option<&'a str>, AgentError> {
    optional(input, name, "a text", Value::as_str)
}

/// The optional number field `name` of `input`.
fn opt_number(input: &Value, name: &str) -> Result<Option<u64>, AgentError> {
    optional(input, name, "a whole number of at least 0", Value::as_u64)
}

/// The optional item status in the field `name` of `input`.
fn opt_status<'a>(input: &'a Value, name: &str) -> Result<Option<&'a str>, AgentError> {
    let expected = r#"one of "open", "claimed", "merged" and "dropped""#;
    optional(input, name, expected, |value| {
        value
            .as_str()
            .filter(|status| ItemStatus::parse(status).is_some())
    })
}

/// The number field `name` of `input`.
fn number(input: &Value, name: &str) -> Result<u64, AgentError> {
    input
        .get(name)
        .and_then(Value::as_u64)
        .ok_or_else(|| AgentError::refused(format!("the input needs the number field {name:?}")))
}

/// Run `f` on the workspace of the call.
///
/// A call with no workspace is refused (issue #3012). Each tool calls this
/// before it acts. A later call on the same context then finds the
/// workspace.
fn with_workspace<T>(
    ctx: &ToolContext,
    f: impl FnOnce(&mut Workspace) -> T,
) -> Result<T, AgentError> {
    let handle = ctx.workspace.as_ref().ok_or_else(|| {
        AgentError::refused(
            "the swarm tools need a workspace; turn it on with AgentProfile::workspace",
        )
    })?;
    Ok(handle.with(f))
}

/// An item for the board list, with no text.
fn summary(row: &ItemRow, member: &str) -> Value {
    json!({
        "id": row.item,
        "lane": row.lane,
        "title": row.title,
        "status": row.status,
        "holder": row.holder,
        "epoch": row.epoch,
        "yours": row.holder.as_deref() == Some(member) && row.status == "claimed",
    })
}

/// An item with its text.
fn detail(row: &ItemRow, member: &str) -> Value {
    let mut value = summary(row, member);
    value["body"] = json!(row.body);
    value["base_version"] = json!(row.base_version);
    value["lease_until_ms"] = json!(row.lease_until_ms);
    value
}

fn post_view(row: &PostRow) -> Value {
    json!({
        "seq": row.seq,
        "channel": row.channel,
        "author": row.author,
        "text": row.body,
    })
}

fn fence_view(result: Result<ItemRow, FenceRefusal>, done: &str) -> Value {
    match result {
        Ok(row) => json!({
            "verdict": done,
            "item": row.item,
            "epoch": row.epoch,
            "lease_until_ms": row.lease_until_ms,
        }),
        Err(FenceRefusal::StaleEpoch) => json!({
            "verdict": FenceRefusal::StaleEpoch.as_str(),
            "hint": EPOCH_HINT,
        }),
        Err(refusal) => json!({"verdict": refusal.as_str()}),
    }
}

impl SwarmTool {
    async fn board(&self, input: &Value, ctx: &ToolContext) -> Result<Value, AgentError> {
        let member = member(ctx)?;
        let swarm = &self.swarm;
        let limit = opt_number(input, "limit")?.map_or(DEFAULT_BOARD_LIMIT, |n| {
            u32::try_from(n).unwrap_or(u32::MAX)
        });
        let mine = optional(input, "mine", "true or false", Value::as_bool)?.unwrap_or(false);
        let query = ItemQuery {
            lane: opt_text(input, "lane")?,
            status: opt_status(input, "status")?.or_else(|| mine.then_some("claimed")),
            holder: mine.then_some(member.as_str()),
            after: opt_text(input, "after_item")?,
            limit,
        };
        let channel = opt_text(input, "channel")?;
        let after_post = opt_number(input, "after_post")?.unwrap_or(0);
        let wanted = opt_text(input, "item")?;
        let items = swarm.items(query).await?;
        let posts = swarm.posts(channel, after_post, limit).await?;
        let next_post = posts.last().map_or(after_post, |post| post.seq);
        let main = swarm.main().await?;
        let mut out = json!({
            "swarm": swarm.id().as_str(),
            "you": member,
            "main": main.map(|main| json!({
                "version": main.version,
                "item": main.item,
                "author": main.author,
            })),
            "items": items.iter().map(|row| summary(row, &member)).collect::<Vec<_>>(),
            "posts": posts.iter().map(post_view).collect::<Vec<_>>(),
            "next_post": next_post,
        });
        if let Some(id) = wanted {
            out["item"] = swarm
                .item(id)
                .await?
                .map_or(Value::Null, |row| detail(&row, &member));
        }
        Ok(out)
    }

    async fn post(&self, input: &Value, ctx: &ToolContext) -> Result<Value, AgentError> {
        let member = member(ctx)?;
        let row = self
            .swarm
            .post(
                &member,
                text(input, "channel")?,
                text(input, "text")?,
                &call_key(ctx),
            )
            .await?;
        Ok(json!({"seq": row.seq}))
    }

    async fn claim(&self, input: &Value, ctx: &ToolContext) -> Result<Value, AgentError> {
        self.claimed(input, ctx).await.map(|(output, _)| output)
    }

    /// Run a claim. Returns its result and the epoch of the claim that it
    /// took. A claim that kept an older claim, or that took nothing, took
    /// no epoch.
    async fn claimed(
        &self,
        input: &Value,
        ctx: &ToolContext,
    ) -> Result<(Value, Option<ClaimUndo>), AgentError> {
        let member = member(ctx)?;
        let item = text(input, "item")?;
        let mut workspace = with_workspace(ctx, |files| files.clone())?;
        let outcome = self.swarm.claim(&member, item, &mut workspace).await?;
        let (verdict, row, took) = match outcome {
            ClaimOutcome::Claimed(row) => {
                let took = ClaimUndo {
                    item: row.item.clone(),
                    epoch: row.epoch,
                };
                ("claimed", row, Some(took))
            }
            ClaimOutcome::Kept(row) => ("kept", row, None),
            ClaimOutcome::Refused { refusal, item } => {
                let output = json!({
                    "verdict": refusal.as_str(),
                    "item": summary(&item, &member),
                });
                return Ok((output, None));
            }
        };
        with_workspace(ctx, |files| *files = workspace)?;
        let output = json!({
            "verdict": verdict,
            "item": detail(&row, &member),
            "root": self.swarm.policy().prefix(),
        });
        Ok((output, took))
    }

    /// The target of a claim of `item`, or `None` over the target cap.
    fn claim_target(&self, item: &str) -> Option<TargetRef> {
        TargetRef::new(format!("swarm:{}:{item}", self.swarm.id().as_str())).ok()
    }

    /// Release the claim of the call that `ctx` names at the epoch of
    /// `undo` (issue #3051).
    ///
    /// The release is fenced by the member and the epoch. Epochs never go
    /// back, so it can never release an older or a later claim. A fence
    /// that refuses means that the claim is gone already.
    async fn release_claim(
        &self,
        undo: &ClaimUndo,
        ctx: &ToolContext,
    ) -> Result<CompensationStatus, AgentError> {
        let member = member(ctx)?;
        let released = self.swarm.release(&member, &undo.item, undo.epoch).await?;
        Ok(match released {
            Ok(_) => CompensationStatus::Restored,
            Err(_) => CompensationStatus::AlreadyRestored,
        })
    }

    async fn renew(&self, input: &Value, ctx: &ToolContext) -> Result<Value, AgentError> {
        let member = member(ctx)?;
        let result = self
            .swarm
            .renew(&member, text(input, "item")?, number(input, "epoch")?)
            .await?;
        Ok(fence_view(result, "renewed"))
    }

    async fn release(&self, input: &Value, ctx: &ToolContext) -> Result<Value, AgentError> {
        let member = member(ctx)?;
        let result = self
            .swarm
            .release(&member, text(input, "item")?, number(input, "epoch")?)
            .await?;
        Ok(fence_view(result, "released"))
    }

    async fn submit(&self, input: &Value, ctx: &ToolContext) -> Result<Value, AgentError> {
        let member = member(ctx)?;
        let item = text(input, "item")?;
        let epoch = number(input, "epoch")?;
        let mut workspace = with_workspace(ctx, |files| files.clone())?;
        let row = self
            .swarm
            .submit(&member, item, epoch, &call_key(ctx), &mut workspace)
            .await?;
        if row.verdict == Verdict::Merged.as_str() {
            with_workspace(ctx, |files| *files = workspace)?;
        }
        Ok(self.verdict_view(&row))
    }

    fn verdict_view(&self, row: &MergeRow) -> Value {
        let mut out = json!({
            "verdict": row.verdict,
            "item": row.item,
            "main_version": row.merged_version.unwrap_or(row.main_version),
        });
        let hint = match Verdict::parse(&row.verdict) {
            Some(Verdict::Merged) => "main now holds your change; your workspace is the new main",
            Some(Verdict::Rejected) => {
                "the change does not beat main; you still hold the item, so improve it and submit again"
            }
            Some(Verdict::Conflict) => {
                "main changed the same paths; claim the item again to check out the current main, then make your change again on it"
            }
            Some(Verdict::Fenced) if row.detail == STALE_BASE => {
                "your workspace does not hold the checkout of this claim; claim the item again, then make your change again on it"
            }
            Some(Verdict::Fenced) if row.detail == FenceRefusal::StaleEpoch.as_str() => EPOCH_HINT,
            Some(Verdict::Fenced) => "you do not hold this item at this epoch",
            Some(Verdict::JudgeFailed) => "the eval failed; submit again later",
            Some(Verdict::Contended) | None => "main kept moving; submit again",
        };
        out["hint"] = json!(hint);
        if !row.detail.is_empty() && row.verdict != Verdict::JudgeFailed.as_str() {
            out["detail"] = json!(row.detail);
        }
        if self.swarm.policy().reveal_scores {
            out["score"] = json!(row.candidate_score);
            out["main_score"] = json!(row.main_score);
        }
        out
    }
}

impl Kind {
    /// The fixed name of the tool.
    const fn name(self) -> &'static str {
        match self {
            Self::Board => BOARD_TOOL,
            Self::Post => POST_TOOL,
            Self::Claim => CLAIM_TOOL,
            Self::Renew => RENEW_TOOL,
            Self::Release => RELEASE_TOOL,
            Self::Submit => SUBMIT_TOOL,
        }
    }
}

impl Tool for SwarmTool {
    fn name(&self) -> &str {
        self.kind.name()
    }

    fn description(&self) -> &str {
        match self.kind {
            Kind::Board => {
                "Read the swarm board: the work items, the new posts after `after_post`, and the \
                 main version. Pass `item` to read the text of one item. Pass `mine: true` for \
                 the items you hold. Keep `next_post` and pass it as `after_post` next time."
            }
            Kind::Post => {
                "Post `text` on the swarm channel `channel`, for the other members to read. Say \
                 what you work on, what you found and what blocks you."
            }
            Kind::Claim => {
                "Claim the open item `item`. A claim checks out main into your workspace and \
                 returns the epoch of your claim. Pass the epoch to renew, release and submit. \
                 A claim of an item you hold keeps your epoch, checks out the current main \
                 again and drops your changes."
            }
            Kind::Renew => {
                "Renew the lease of your claim on `item` at `epoch`. A lapsed lease lets another \
                 member take the item."
            }
            Kind::Release => {
                "Release your claim on `item` at `epoch`, so another member can take it."
            }
            Kind::Submit => {
                "Submit your workspace for `item` at `epoch`. The gate merges your changes onto \
                 main, and merges only a change that beats main on a hidden eval. A rejected \
                 change keeps your claim, so you can improve it and submit again."
            }
        }
    }

    fn input_schema(&self) -> Value {
        let fenced = json!({
            "type": "object",
            "properties": {
                "item": {"type": "string"},
                "epoch": {"type": "integer", "minimum": 0},
            },
            "required": ["item", "epoch"],
        });
        match self.kind {
            Kind::Board => json!({
                "type": "object",
                "properties": {
                    "lane": {"type": "string"},
                    "status": {"type": "string", "enum": ["open", "claimed", "merged", "dropped"]},
                    "mine": {"type": "boolean"},
                    "after_item": {"type": "string"},
                    "item": {"type": "string"},
                    "channel": {"type": "string"},
                    "after_post": {"type": "integer", "minimum": 0},
                    "limit": {"type": "integer", "minimum": 1},
                },
            }),
            Kind::Post => json!({
                "type": "object",
                "properties": {
                    "channel": {"type": "string"},
                    "text": {"type": "string"},
                },
                "required": ["channel", "text"],
            }),
            Kind::Claim => json!({
                "type": "object",
                "properties": {"item": {"type": "string"}},
                "required": ["item"],
            }),
            Kind::Renew | Kind::Release | Kind::Submit => fenced,
        }
    }

    fn execute<'a>(
        &'a self,
        input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(async move {
            match self.kind {
                Kind::Board => self.board(&input, ctx).await,
                Kind::Post => self.post(&input, ctx).await,
                Kind::Claim => self.claim(&input, ctx).await,
                Kind::Renew => self.renew(&input, ctx).await,
                Kind::Release => self.release(&input, ctx).await,
                Kind::Submit => self.submit(&input, ctx).await,
            }
        })
    }

    fn effect(&self) -> ToolEffect {
        match self.kind {
            Kind::Board => ToolEffect::ReadOnly,
            Kind::Post | Kind::Claim | Kind::Renew | Kind::Release | Kind::Submit => {
                ToolEffect::Write
            }
        }
    }

    fn uses_workspace(&self) -> bool {
        matches!(self.kind, Kind::Claim | Kind::Submit)
    }

    /// The class of each op, from section 5.4 of
    /// `docs/design/DESIGN-2972-0-types.md` (issue #2990).
    ///
    /// A board read changes nothing. A claim is `Residue`, because a release
    /// at the claimed epoch takes it back. Phase 3 ships that compensation,
    /// so until then the clamp reads it as `Irreversible`. Other members read
    /// a post after their cursor. A renew, a release and a submit have no
    /// inverse.
    fn reversibility(&self) -> Reversibility {
        match self.kind {
            Kind::Board => Reversibility::Clean,
            Kind::Claim => Reversibility::Residue,
            Kind::Post | Kind::Renew | Kind::Release | Kind::Submit => Reversibility::Irreversible,
        }
    }

    /// Only a claim compensates: a release at the claimed epoch takes it
    /// back (issue #3051). Its token covers the board. The harness undoes
    /// the checkout in the workspace by a head move (issue #3043).
    fn compensates(&self) -> bool {
        self.kind == Kind::Claim
    }

    /// A claim returns a token. A claim that took an item gets a release
    /// at its epoch. A claim that kept an older claim, or that took
    /// nothing, gets [`Inverse::Discard`], so its undo never touches the
    /// older claim. Every other op runs as `execute` does, with no token.
    fn execute_effect<'a>(
        &'a self,
        input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Executed, AgentError>> {
        Box::pin(async move {
            if self.kind != Kind::Claim {
                return self.execute(input, ctx).await.map(Executed::new);
            }
            let (output, took) = self.claimed(&input, ctx).await?;
            let item = text(&input, "item")?;
            let token = self.claim_target(item).and_then(|target| {
                let inverse = match &took {
                    Some(undo) => Inverse::Native {
                        data: serde_json::to_value(undo).ok()?,
                    },
                    None => Inverse::Discard,
                };
                Some(UndoToken::new(ctx.effect_key(), target, inverse).with_idempotent_inverse())
            });
            let executed = Executed::new(output);
            Ok(match token {
                Some(token) => executed.with_undo(token),
                None => executed,
            })
        })
    }

    /// Release the claim of the token at its epoch (issue #3051). The
    /// member is the session of the forward call, which `ctx` names. A
    /// token of another swarm is refused.
    fn compensate<'a>(
        &'a self,
        token: &'a UndoToken,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
        Box::pin(async move {
            if self.kind != Kind::Claim {
                return Ok(CompensationStatus::Unsupported);
            }
            let data = match token.inverse() {
                Inverse::Discard => return Ok(CompensationStatus::AlreadyRestored),
                Inverse::Native { data } => data,
                _ => return Ok(CompensationStatus::Unsupported),
            };
            let undo: ClaimUndo = serde_json::from_value(data.clone())
                .map_err(|err| AgentError::refused(format!("not a claim undo: {err}")))?;
            if self.claim_target(&undo.item).as_ref() != Some(token.target()) {
                return Err(AgentError::refused("the token names another swarm or item"));
            }
            self.release_claim(&undo, ctx).await
        })
    }

    /// A post and a submit name the key of their call, so a re-run of one
    /// call lands once. A release is fenced by the epoch. A repeat finds no
    /// holder, so the fence refuses it. A renew does not read the key. A
    /// repeat sets the lease end again from the clock, so a renew is not
    /// idempotent. A claim of an item that the member holds checks out the
    /// current main again and drops the changes, so a claim is not
    /// idempotent.
    fn idempotent(&self) -> bool {
        !matches!(self.kind, Kind::Claim | Kind::Renew)
    }

    /// A read and a release may run again after a pivot. A post adds a
    /// message that others read, and a submit can merge, so neither one may.
    /// A renew is not idempotent, so it may not run again either.
    fn retriable(&self) -> bool {
        matches!(self.kind, Kind::Board | Kind::Release)
    }

    /// The marker binds the fixed name of each op, so the fixed lists can
    /// name it.
    fn builtin(&self) -> Option<Builtin> {
        Some(Builtin::entry::<Self>(self.kind.name()))
    }
}

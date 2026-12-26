//! Take back the write of an agent, with no API key and no network.
//!
//! An agent holds two tools. `set_price` writes a price list that keeps a
//! version for each write, so the harness can undo it. `send_email` cannot
//! be undone. The run is under `RevMode::Enforce`. Four acts share one price
//! list:
//!
//! 1. Undo in a live run. The agent sets a price, then asks to send an
//!    email. A person rejects the email and undoes the price.
//! 2. The point of no return. A person approves the email. The price can no
//!    longer be undone, because the email tells people about it.
//! 3. Undo after the run ended. The agent sets a price and ends. A person
//!    then undoes it.
//! 4. A write of somebody else. A person changes the price after the agent.
//!    The undo gives `Conflict` and overwrites nothing.
//!
//! The example exits non-zero when an act ends at another price or status.
//!
//! ```sh
//! cargo run -p autumn-harvest-agent --features sqlite --example undo_agent_write
//! ```
//!
//! The guide is `docs/reversibility.md`.

use std::error::Error;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use autumn_harvest::ExecutionId;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest_agent::model::BoxFuture;
use autumn_harvest_agent::reversibility::conformance::{CaseCall, CaseRig, FenceCase, FenceTarget};
use autumn_harvest_agent::reversibility::kernel::FenceStep;
use autumn_harvest_agent::reversibility::{
    BeforeImage, BeforeImageRef, CallRef, Classified, Compensated, CompensationReport,
    CompensationStatus, Executed, Fence, Inverse, Precondition, Reversibility, TargetRef,
    TreeUndoRequest, UNDO_NOTE_HEAD, UndoRequest, UndoToken, plan_fence, undo_signal,
};
use autumn_harvest_agent::{
    AgentError, AgentHarness, AgentModel, AgentReport, AgentTask, Approval, ChatRequest,
    ChatResponse, ChatRole, ContentPart, ErrorKind, FnTool, RevMode, Rule, StopReason, TokenUsage,
    Tool, ToolContext, ToolEffect, ToolRules, sqlite,
};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::{Value, json};

/// The price at the start, in cents.
const START: i64 = 1000;

/// The id of the `set_price` call in each run.
const PRICE_CALL: &str = "price_1";

// ── The target: a price list with a version ─────────────────────────────

#[derive(Debug)]
struct Price {
    cents: i64,
    /// It goes up by one on each write and never goes down.
    version: u64,
    /// The conformance kit arms one write that lands inside the next write.
    armed: bool,
    raced: Option<String>,
}

/// A stand-in for a remote service with a conditional write, such as an
/// HTTP `PUT` with `If-Match` on a write counter.
#[derive(Debug)]
struct PriceList {
    price: Mutex<Price>,
}

impl PriceList {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            price: Mutex::new(Price {
                cents: START,
                version: 1,
                armed: false,
                raced: None,
            }),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Price> {
        self.price.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The price and its version.
    fn read(&self) -> (i64, u64) {
        let price = self.lock();
        (price.cents, price.version)
    }

    /// Write only while the list is at `version`. The check and the write
    /// are one step. A `None` price moves the version only.
    fn write_if(&self, version: u64, cents: Option<i64>) -> bool {
        let mut price = self.lock();
        if std::mem::take(&mut price.armed) {
            price.cents = 4242;
            price.version += 1;
            price.raced = Some(seen(&price));
        }
        if price.version != version {
            return false;
        }
        if let Some(cents) = cents {
            price.cents = cents;
        }
        price.version += 1;
        true
    }

    /// Another writer sets the price, with no guard.
    fn overwrite(&self, cents: i64) {
        let mut price = self.lock();
        price.cents = cents;
        price.version += 1;
    }
}

/// The text of a price and its version. It changes with each write.
fn seen(price: &Price) -> String {
    format!("{}@{}", price.cents, price.version)
}

// ── The tool: capture, write, undo ──────────────────────────────────────

/// Sets the price, and can take the change back.
#[derive(Debug)]
struct SetPrice {
    list: Arc<PriceList>,
}

fn refused(why: &str) -> AgentError {
    AgentError::new(ErrorKind::Refused, why)
}

fn target() -> Result<TargetRef, AgentError> {
    TargetRef::new("price:widget").map_err(|err| refused(&err.to_string()))
}

/// The version of an `If-Match` precondition.
fn if_match(precondition: Option<&Precondition>) -> Option<u64> {
    match precondition {
        Some(Precondition::IfMatch { version }) => version.parse().ok(),
        _ => None,
    }
}

impl SetPrice {
    /// Read the state before the write. Harvest records it.
    fn capture(&self) -> Result<Classified, AgentError> {
        let (cents, version) = self.list.read();
        Ok(Classified::new(Reversibility::Clean, target()?)
            .with_precondition(Precondition::IfMatch {
                version: version.to_string(),
            })
            .with_before(BeforeImage::inline(json!(cents)))
            .with_fence(Fence::VersionCas))
    }

    /// Write under the recorded precondition, and return the undo token.
    fn write(&self, input: &Value, ctx: &ToolContext) -> Result<Executed, AgentError> {
        let sent = ctx.precondition.clone();
        let (Some(sent), Some(before)) = (sent.clone(), if_match(sent.as_ref())) else {
            return Err(refused("set_price needs an If-Match precondition"));
        };
        let cents = input["cents"]
            .as_i64()
            .ok_or_else(|| refused("cents is not a whole number"))?;
        // Under the guard, this is the price that the write replaces.
        let (old, _) = self.list.read();
        if !self.list.write_if(before, Some(cents)) {
            return Err(refused("the price moved after the capture"));
        }
        let data = json!({"cents": old, "version": before.to_string()});
        let token = UndoToken::new(ctx.effect_key(), target()?, Inverse::Native { data })
            .with_before_image_ref(BeforeImageRef::Capture)
            .with_post_version((before + 1).to_string())
            .with_fence(Fence::VersionCas);
        Ok(Executed::new(json!({"cents": cents}))
            .with_undo(token)
            .with_precondition_echo(sent))
    }

    /// Put the old price back, but only over the write of this call.
    fn undo(&self, token: &UndoToken) -> CompensationStatus {
        let Inverse::Native { data } = token.inverse() else {
            return CompensationStatus::Unsupported;
        };
        let current = self.list.read().1.to_string();
        let Some(plan) = plan_fence(token, data["version"].as_str(), Some(&current)) else {
            return CompensationStatus::Unsupported;
        };
        let guard = if_match(plan.guard());
        let landed = match (plan.step(), guard) {
            // The list is as this call left it. Restore the old price.
            (FenceStep::Undo, Some(version)) => self.list.write_if(version, data["cents"].as_i64()),
            // The write never landed. Move the version, so it never can.
            (FenceStep::Bump, Some(version)) => self.list.write_if(version, None),
            // Somebody else wrote. Overwrite nothing.
            _ => false,
        };
        plan.status(landed)
    }
}

impl Tool for SetPrice {
    fn name(&self) -> &'static str {
        "set_price"
    }

    fn description(&self) -> &'static str {
        "Set the price of the widget, in cents."
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {"cents": {"type": "integer"}},
            "required": ["cents"]
        })
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn reversibility(&self) -> Reversibility {
        Reversibility::Clean
    }

    fn captures(&self) -> bool {
        true
    }

    fn compensates(&self) -> bool {
        true
    }

    fn fence(&self) -> Fence {
        Fence::VersionCas
    }

    fn fence_case(&self) -> Option<FenceCase> {
        Some(FenceCase::new(price_rig))
    }

    fn classify<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Classified, AgentError>> {
        Box::pin(std::future::ready(self.capture()))
    }

    /// The plain path has no precondition, so it refuses the write.
    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        let err = refused("set_price runs only under RevMode::Enforce");
        Box::pin(std::future::ready(Err(err)))
    }

    fn execute_effect<'a>(
        &'a self,
        input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Executed, AgentError>> {
        Box::pin(std::future::ready(self.write(&input, ctx)))
    }

    fn compensate<'a>(
        &'a self,
        token: &'a UndoToken,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
        Box::pin(std::future::ready(Ok(self.undo(token))))
    }
}

// ── The proof that the target enforces the fence ────────────────────────

impl FenceTarget for PriceList {
    fn observe<'a>(&'a self, _call: &'a CaseCall) -> BoxFuture<'a, Result<String, AgentError>> {
        let now = seen(&self.lock());
        Box::pin(std::future::ready(Ok(now)))
    }

    fn interfere<'a>(&'a self, call: &'a CaseCall) -> BoxFuture<'a, Result<String, AgentError>> {
        self.overwrite(9999);
        self.observe(call)
    }

    fn arm_race<'a>(&'a self, _call: &'a CaseCall) -> BoxFuture<'a, Result<(), AgentError>> {
        self.lock().armed = true;
        Box::pin(std::future::ready(Ok(())))
    }

    fn raced<'a>(
        &'a self,
        _call: &'a CaseCall,
    ) -> BoxFuture<'a, Result<Option<String>, AgentError>> {
        let raced = self.lock().raced.clone();
        Box::pin(std::future::ready(Ok(raced)))
    }
}

/// A fresh tool over a fresh price list, for the conformance kit.
fn price_rig() -> CaseRig {
    let list = PriceList::new();
    let tool = SetPrice {
        list: Arc::clone(&list),
    };
    CaseRig::new(Arc::new(tool), list, json!({"cents": 1500}))
}

// ── The agent ───────────────────────────────────────────────────────────

/// A stand-in model. It sets the price, and sends the email when the task
/// asks for one. It keeps the undo note that it reads.
#[derive(Debug, Default)]
struct OfflineModel {
    note: Mutex<Option<String>>,
}

impl OfflineModel {
    /// Take the undo note of the last run, if the model read one.
    fn take_note(&self) -> Option<String> {
        self.note
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

fn tool_call(id: &str, name: &str, arguments: Value) -> ChatResponse {
    ChatResponse {
        content: vec![ContentPart::ToolCall {
            id: id.into(),
            name: name.into(),
            arguments,
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage::new(10, 5),
    }
}

impl AgentModel for OfflineModel {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let parts = || request.messages.iter().flat_map(|message| &message.content);
        let results = parts()
            .filter(|part| matches!(part, ContentPart::ToolResult { .. }))
            .count();
        let user_texts: Vec<&str> = request
            .messages
            .iter()
            .filter(|message| message.role == ChatRole::User)
            .flat_map(|message| &message.content)
            .filter_map(|part| match part {
                ContentPart::Text(text) => Some(text.as_str()),
                _ => None,
            })
            .collect();
        if let Some(note) = user_texts
            .iter()
            .find(|text| text.starts_with(UNDO_NOTE_HEAD))
        {
            *self.note.lock().unwrap_or_else(PoisonError::into_inner) = Some((*note).to_owned());
        }
        let task = user_texts.first().copied().unwrap_or_default();
        // The offline model reads the price from the task: "Set 1200 ...".
        let cents = task
            .split_whitespace()
            .find_map(|word| word.parse::<i64>().ok());
        let reply = match results {
            0 => tool_call(PRICE_CALL, "set_price", json!({"cents": cents})),
            1 if task.contains("email") => tool_call("email_1", "send_email", json!({})),
            _ => ChatResponse {
                content: vec![ContentPart::Text("Done.".into())],
                stop_reason: StopReason::EndTurn,
                usage: TokenUsage::new(10, 5),
            },
        };
        Box::pin(std::future::ready(Ok(reply)))
    }
}

/// The harness: both tools, the ceiling and the reader of undo tokens.
fn harness(
    db: &Path,
    model: &Arc<OfflineModel>,
    list: &Arc<PriceList>,
) -> Result<AgentHarness, Box<dyn Error>> {
    let set_price = SetPrice {
        list: Arc::clone(list),
    };
    // A real tool sends the key as the `Idempotency-Key` of the email API.
    // So a repeat of one call sends no second email.
    let send_email = FnTool::with_context(
        "send_email",
        "Email the new price to each customer.",
        json!({"type": "object"}),
        |_input, ctx: ToolContext| async move {
            Ok(json!({"sent": true, "idempotency_key": ctx.effect_key()}))
        },
    )
    .effect(ToolEffect::External)
    .reversibility(Reversibility::Irreversible)
    .idempotent();
    let model: Arc<dyn AgentModel> = Arc::<OfflineModel>::clone(model);
    Ok(AgentHarness::new(model)
        .tool(Arc::new(set_price))
        .tool(send_email.shared())
        // The app policy allows both tools. Only the reversibility table
        // asks a person for the email.
        .policy(Arc::new(
            ToolRules::new()
                .effect(ToolEffect::Write, Rule::Allow)
                .effect(ToolEffect::External, Rule::Allow),
        ))
        .reversibility_ceiling(RevMode::Enforce)?
        .undo_source(Arc::new(sqlite::Sources::open(db))))
}

// ── The four acts ───────────────────────────────────────────────────────

struct Shop {
    rt: SqliteRuntime,
    model: Arc<OfflineModel>,
    list: Arc<PriceList>,
    lines: Vec<String>,
}

impl Shop {
    fn open(db: &Path) -> Result<Self, Box<dyn Error>> {
        let model = Arc::new(OfflineModel::default());
        let list = PriceList::new();
        let mut rt = SqliteRuntime::open(db)?;
        sqlite::register(&mut rt, Arc::new(harness(db, &model, &list)?));
        Ok(Self {
            rt,
            model,
            list,
            lines: Vec::new(),
        })
    }

    fn say(&mut self, line: impl Into<String>) {
        self.lines.push(line.into());
    }

    fn price(&self) -> i64 {
        self.list.read().0
    }

    /// Start a run that opts in to `Enforce`.
    fn start(&mut self, prompt: &str) -> Result<ExecutionId, Box<dyn Error>> {
        let mut task = AgentTask::new(prompt);
        task.reversibility = Some(RevMode::Enforce);
        Ok(sqlite::start(&mut self.rt, &task)?)
    }

    /// Drive the run to its approval wait, and return the signal.
    async fn until_approval(&mut self, run: ExecutionId) -> Result<String, Box<dyn Error>> {
        match self.rt.run_until_blocked(run).await? {
            RunState::WaitingSignal(signal) if signal.starts_with("tool_approval:") => {
                self.say(format!(
                    "  price is {}, and the email waits for a person",
                    self.price()
                ));
                Ok(signal)
            }
            state => Err(format!("expected an approval wait, got {state:?}").into()),
        }
    }

    async fn finish(&mut self, run: ExecutionId) -> Result<AgentReport, Box<dyn Error>> {
        match self.rt.run_until_blocked(run).await? {
            RunState::Completed(value) => Ok(serde_json::from_value(value)?),
            state => Err(format!("expected a completed run, got {state:?}").into()),
        }
    }

    /// The status of the only undo of the compensation run `undo`.
    ///
    /// A run that admitted no call ends at once with its report. Any other
    /// run stays open for more requests until the undo window closes. Its
    /// history already holds the status.
    fn undo_status(
        &self,
        undo: ExecutionId,
        state: RunState,
    ) -> Result<CompensationStatus, Box<dyn Error>> {
        if let RunState::Completed(value) = state {
            let report: CompensationReport = serde_json::from_value(value)?;
            let first = report.statuses.into_iter().next();
            return Ok(first.ok_or("the report holds no status")?.status);
        }
        let events = self.rt.load_history(undo)?;
        let compensate = events.iter().find_map(|event| match event {
            WorkflowEvent::ActivityScheduled {
                activity_id, name, ..
            } if name == "agent_tool_compensate" => Some(*activity_id),
            _ => None,
        });
        let output = events.iter().find_map(|event| match event {
            WorkflowEvent::ActivityCompleted {
                activity_id,
                output,
                ..
            } if Some(*activity_id) == compensate => Some(output.clone()),
            _ => None,
        });
        let done: Compensated = serde_json::from_value(output.ok_or("no undo ran")?)?;
        Ok(done.status)
    }

    /// Undo the price call of the ended run `root`.
    async fn undo_ended(
        &mut self,
        root: ExecutionId,
    ) -> Result<CompensationStatus, Box<dyn Error>> {
        // The price call is step 0 of the run.
        let call = CallRef::new(root.to_string(), 0, PRICE_CALL);
        let request = TreeUndoRequest::new(vec![call]);
        let undo = sqlite::undo_tree(&mut self.rt, root, &request)?.exec_id;
        let state = self.rt.run_until_blocked(undo).await?;
        let status = self.undo_status(undo, state)?;
        self.say(format!("  undo after the run: {}", text(&status)));
        self.say(format!("  price is {}", self.price()));
        Ok(status)
    }

    /// The end of an act must hold `want` as the price.
    fn check_price(&self, act: &str, want: i64) -> Result<(), Box<dyn Error>> {
        let got = self.price();
        if got == want {
            return Ok(());
        }
        Err(format!("{act}: expected the price {want}, got {got}").into())
    }

    async fn undo_in_a_live_run(&mut self) -> Result<(), Box<dyn Error>> {
        self.say("act 1: undo in a live run");
        let run = self.start("Set 1200 as the price, then email it.")?;
        let signal = self.until_approval(run).await?;
        // The name holds the place of the call: the first turn, the first call.
        let undo = serde_json::to_value(UndoRequest::new().requested_by("ops"))?;
        self.rt
            .send_signal(run, &undo_signal(0, 0, PRICE_CALL), undo)?;
        let no = Approval::Reject {
            reason: "Wrong price.".into(),
        };
        sqlite::decide(&mut self.rt, run, &signal, &no)?;
        self.finish(run).await?;
        let note = self.model.take_note().ok_or("the model read no note")?;
        self.say("  a person rejects the email and undoes the price");
        self.say(format!("  the model reads: {note}"));
        self.say(format!("  price is {}", self.price()));
        self.check_price("act 1", START)
    }

    async fn the_point_of_no_return(&mut self) -> Result<(), Box<dyn Error>> {
        self.say("act 2: the point of no return");
        let run = self.start("Set 1200 as the price, then email it.")?;
        let signal = self.until_approval(run).await?;
        sqlite::decide(&mut self.rt, run, &signal, &Approval::Approve)?;
        let report = self.finish(run).await?;
        self.say("  a person approves, and the email goes out");
        self.say(format!(
            "  calls still open to undo: {}",
            report.open_undos.len()
        ));
        let status = self.undo_ended(run).await?;
        expect(&status, &CompensationStatus::refused("unit_committed"))?;
        self.check_price("act 2", 1200)
    }

    async fn undo_after_the_run(&mut self) -> Result<(), Box<dyn Error>> {
        self.say("act 3: undo after the run ended");
        let run = self.start("Set 1500 as the price.")?;
        let report = self.finish(run).await?;
        self.say(format!(
            "  the run ended, and the price is {}",
            self.price()
        ));
        self.say(format!(
            "  calls still open to undo: {}",
            report.open_undos.len()
        ));
        let status = self.undo_ended(run).await?;
        expect(&status, &CompensationStatus::Restored)?;
        self.check_price("act 3", 1200)
    }

    async fn a_write_of_somebody_else(&mut self) -> Result<(), Box<dyn Error>> {
        self.say("act 4: somebody else wrote after the agent");
        let run = self.start("Set 1500 as the price.")?;
        self.finish(run).await?;
        self.list.overwrite(1800);
        self.say("  the agent set 1500, then a person set 1800");
        let status = self.undo_ended(run).await?;
        expect(&status, &CompensationStatus::Conflict)?;
        self.check_price("act 4", 1800)
    }

    async fn all(&mut self) -> Result<(), Box<dyn Error>> {
        self.undo_in_a_live_run().await?;
        self.the_point_of_no_return().await?;
        self.undo_after_the_run().await?;
        self.a_write_of_somebody_else().await
    }
}

fn text(status: &CompensationStatus) -> String {
    match status {
        CompensationStatus::Refused { code } => format!("refused ({code})"),
        other => format!("{other:?}").to_lowercase(),
    }
}

fn expect(got: &CompensationStatus, want: &CompensationStatus) -> Result<(), Box<dyn Error>> {
    if got == want {
        return Ok(());
    }
    Err(format!("expected the status {want:?}, got {got:?}").into())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    // The directory and the database go away when `dir` drops.
    let dir = tempfile::tempdir()?;
    let mut shop = Shop::open(&dir.path().join("shop.db"))?;
    let outcome = shop.all().await;
    for line in &shop.lines {
        println!("{line}");
    }
    outcome
}

#[cfg(test)]
mod tests {
    use autumn_harvest_agent::reversibility::{conformance, startup_lint};

    use super::*;

    /// Each act checks its own price and status, so a pass is the proof.
    /// The guide then shows the real output.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_four_acts_hold_and_the_guide_shows_the_real_output() {
        let dir = tempfile::tempdir().expect("a directory");
        let mut shop = Shop::open(&dir.path().join("shop.db")).expect("the shop opens");
        shop.all().await.expect("each act holds");
        let output = shop.lines.join("\n");
        // A Windows checkout can hold CRLF line ends.
        let guide = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/reversibility.md"
        ))
        .expect("the guide reads")
        .replace("\r\n", "\n");
        assert!(
            guide.contains(&format!("```text\n{output}\n```")),
            "docs/reversibility.md shows this output:\n{output}"
        );
    }

    /// The price list enforces the fence, also under a concurrent write.
    #[tokio::test(flavor = "multi_thread")]
    async fn set_price_passes_the_conformance_kit() {
        let tool = SetPrice {
            list: PriceList::new(),
        };
        let passed = conformance::check(&tool).await.expect("the tool conforms");
        assert_eq!(passed.scenarios, conformance::SCENARIOS);
    }

    /// The declarations of the tool give no finding at startup.
    #[test]
    fn set_price_gives_no_lint() {
        let tool: Arc<dyn Tool> = Arc::new(SetPrice {
            list: PriceList::new(),
        });
        assert!(startup_lint(&[tool]).is_empty());
    }
}

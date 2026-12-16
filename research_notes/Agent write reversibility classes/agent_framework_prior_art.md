# Agent-world prior art on action reversibility, undo, checkpoints and rewind

Research date: 2026-12-07. Each finding cites its source and is marked **SHIPPED**, **PROPOSAL** or **PAPER**. Dates are given where the source states them. If a claim comes from a search-engine summary and not from a page fetched in this session, it says so.

---

## 1. Gorilla GoEX (Berkeley, April 2024): post-facto validation, undo, damage confinement

### Takeaway
GoEX is the clearest earlier attempt at runtime-level undo for LLM actions. It names two undo strategies, **reversal** (LLM-generated or developer-supplied inverse call) and **versioning** (DB transactions, git). Anything that cannot be undone falls back to **damage confinement** (coarse access control and blast-radius limits). It has no formal reversibility taxonomy. It splits actions only into "undoable" and "damage-confined".

### Cited Findings
- PAPER, arXiv:2404.06921v1, submitted 10 Apr 2024. Patil, Zhang, Fang, C., Huang, Hao, Casado, Gonzalez, Popa and Stoica (UC Berkeley). No peer-reviewed venue is listed. — [arXiv HTML](https://arxiv.org/html/2404.06921)
- **Post-facto validation** means "verifying the correctness of a proposed action after seeing the output". The contrast is **pre-facto validation**, which reviews the action before it runs. A human judges the outcome, not the LLM's process. — [arXiv HTML](https://arxiv.org/html/2404.06921)
- Post-facto validation rests on two primitives. **Undo** lets the user back out an action's effect. **Damage confinement / blast-radius confinement** bounds the worst case when an action cannot be undone, and the paper calls it a way to quantify a user's risk appetite. The paper also uses commit/checkpoint and **atomicity** language: a multi-step task either completes or reverts to its starting state. — [arXiv HTML](https://arxiv.org/html/2404.06921)
- **REST APIs:** the runtime looks up a stored reverse call for the action in a **"Reversion Set"**. If none exists, the LLM generates a reverse call, and the result is recorded so the LLM is "wrong at most once". Developers can pre-populate reverse mappings and use function-calling mode to restrict the model to guaranteed-reversible APIs. The paper warns that an inverse must not be guessed from the name: `send_slack_message` does not map cleanly to `delete_slack_message`. — [arXiv HTML](https://arxiv.org/html/2404.06921)
- **Databases:** Option 1, *Reversal*: the LLM generates an undo from the action and the schema. A **reversibility test** runs action plus undo in a separate container against a generated bare-bones DB copy, and the user confirms the result. Option 2, *Versioning*: ACID transactions, where commit finalizes and undo is rollback. The paper says this is stronger but costs more performance, and cites DynamoDB and MongoDB ACID support. — [arXiv HTML](https://arxiv.org/html/2404.06921)
- **Filesystem:** the same two options. Versioning uses **Git**, so execution is limited to a path inside an initialized repo. Git LFS handles large directories, with a default threshold of 200 MB. The reversibility test copies the directory into a container, runs action then undo, and compares contents. — [arXiv HTML](https://arxiv.org/html/2404.06921)
- **Non-reversible actions such as sending email:** damage confinement through coarse-grained permission, for example allowing email reads but not sends. The target service is chosen by a substring check on the prompt, which developers can replace. — [arXiv HTML](https://arxiv.org/html/2404.06921)
- **Credentials:** a local "Secret Intelligent Vault", symbolic credentials (the LLM sees dummy values), and Docker sandboxing with only the files, credentials and network access each run needs. — [arXiv HTML](https://arxiv.org/html/2404.06921)

### Inferences
- GoEX's "versioning" undo corresponds to the proposed class (1), *compensable with clean undo*. Its LLM-generated "reversal" corresponds to class (2), *compensable with residue*: the inverse is synthesized, may be wrong, and needs a reversibility test. Its "damage confinement" corresponds to class (3), *irreversible*. The `send_slack_message` example shows that an inverse depends on the call's arguments, not just the tool. That argues for a classification per call, or per tool plus arguments.
- GoEX tests reversibility empirically (run, undo, diff in a sandbox). No other system surveyed here does this. It is a usable model for checking that a tool really belongs in class (1).

### Gaps
- No evidence in this session that the GoEX repo (`ShishirPatil/gorilla/goex`) is maintained in 2026. The repo was not fetched.
- The paper gives no formal definition of when an undo is "clean".

---

## 2. Model Context Protocol tool annotations (spec 2025-11-25) and reversibility proposals

### Takeaway
The current MCP spec (2025-11-25) has four behavioral hints: `readOnlyHint`, `destructiveHint`, `idempotentHint` and `openWorldHint`. The defaults are conservative, and every hint is untrusted. There is **no reversibility hint in the spec**. Two 2025–2026 proposals for `reversibleHint` were closed without adoption. One maintainer suggested `idempotentHint` plus retry instead. One commenter argued that reversibility is a per-call property with tiers.

### Cited Findings
- SHIPPED. Spec 2025-11-25, `ToolAnnotations` fields and defaults, quoted from the schema reference — [MCP schema 2025-11-25](https://modelcontextprotocol.io/specification/2025-11-25/schema):
  - `readOnlyHint`: "If true, the tool does not modify its environment. Default: false"
  - `destructiveHint`: "If true, the tool may perform destructive updates to its environment. If false, the tool performs only additive updates. (This property is meaningful only when `readOnlyHint == false`) Default: true"
  - `idempotentHint`: "If true, calling the tool repeatedly with the same arguments will have no additional effect on its environment. (This property is meaningful only when `readOnlyHint == false`) Default: false"
  - `openWorldHint`: "If true, this tool may interact with an 'open world' of external entities. If false, the tool's domain of interaction is closed. For example, the world of a web search tool is open, whereas that of a memory tool is not. Default: true"
  - Trust caveat: "all properties in ToolAnnotations are **hints**. They are not guaranteed to provide a faithful description of tool behavior … Clients should never make tool use decisions based on ToolAnnotations received from untrusted servers."
- SHIPPED. The same spec revision adds `Tool.execution.taskSupport` (`forbidden` | `optional` | `required`, default `forbidden`) for long-running task-augmented calls. This is an execution property, not an effect property. — [MCP schema 2025-11-25](https://modelcontextprotocol.io/specification/2025-11-25/schema)
- PROPOSAL, CLOSED. **SEP-1984** "Comprehensive Tool Annotations for Enhanced Governance and UX", opened 15 Dec 2025 by sambhav. It proposed six tri-state hints (`undefined`/`false`/`true`), including `reversibleHint` = "Operations can be undone for user confidence". Closed unmerged on 23 Sep 2026 and deferred to the tool-annotations Interest Group. — [PR #1984](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/1984)
  - Objection from pwwpche, 17 Dec 2025: several hints are not "clearly, unambiguously actionable". `reversibleHint` should give way to `idempotentHint` plus retry "since reverting is error-prone". — [PR #1984](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/1984)
  - Comment from DrVelvetFog, 17 Aug 2026: reversibility is a property of a **specific call, not a tool**. It proposed a tiered vocabulary (**snapshot / compensable / not reversible / unknown**) reported on the **tool result**. This is a commenter's idea, not a maintainer decision. — [PR #1984](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/1984)
- PROPOSAL, CLOSED. **Discussion #2382**, 11 Mar 2026, by faceteep. It proposed `reversibleHint`, "Indicates whether the primary effects of the tool are typically reversible", and `egressHint`, "Indicates the tool can transmit data outside the system boundary". Its reversible examples are move to trash, archive thread and create draft. Its irreversible examples are send email, publish document, permanently delete and externally share. It also proposed narrowing `openWorldHint` to untrusted *outputs* and moving data transmission to `egressHint`, framed as a "lethal trifecta" risk model. Closed 25 Sep 2026 when repo Discussions were restricted. Related SEPs listed there: SEP-1487 (`trustedHint`), SEP-1560 (`secretHint`), SEP-1561 (`unsafeOutputHint`), SEP-1075 (security annotations). — [Discussion #2382](https://github.com/modelcontextprotocol/modelcontextprotocol/discussions/2382)
- SHIPPED, downstream use. OpenAI Codex: "Destructive app/MCP tool calls always require approval when the tool advertises a destructive annotation". A read annotation takes priority over this rule. — [Codex agent approvals & security](https://learn.chatgpt.com/docs/agent-approvals-security)

### Inferences
- MCP's lattice is close to autumn-harvest's `ToolEffect`. `readOnlyHint=true` ≈ `ReadOnly`. `openWorldHint=false` ≈ closed-world (`Internal` or a local `Write`). `openWorldHint=true` ≈ `External`. `destructiveHint=false` means "additive only", which differs from "reversible": an appended email is additive but cannot be recalled. A mapping layer for MCP tools needs that distinction.
- The conservative defaults (not read-only, destructive, not idempotent, open-world) amount to treating an unannotated tool as the most dangerous class. That matches a "default to irreversible" rule for the new split.
- The record shows one concrete design choice: per-tool reversibility was rejected as non-actionable. The live alternative is per-call reversibility reported on the result. A durable engine can record a per-call reversibility tier in the event history, which MCP cannot do.

### Gaps
- No public evidence was found that the tool-annotations Interest Group has produced a reversibility SEP since September 2026. The IG's Discord and meeting notes were not reachable.
- No check was made for a spec revision after 2025-11-25 as of December 2026. The 2025-11-25 schema was the latest version fetched.

---

## 3. Shipped agent products and frameworks: permissions, checkpoints, rewind

### Takeaway
No surveyed framework classifies tools by reversibility. Gating uses read/write/destructive/approval flags. Every shipped "rewind" or "time travel" restores **agent-side state only**: files written through the agent's own edit tool, or graph state. All of them state, or are reported to have, the same gap: shell side effects and external effects are not undone. Claude Code's auto-mode classifier is the one shipped component that reasons about irreversibility, through a deny list of named irreversible operations.

### Cited Findings
**Claude Code (Anthropic), SHIPPED**
- Checkpoints: every user prompt creates a checkpoint. Snapshots are kept for the 100 most recent checkpoints and deleted about 30 days after the session last saved one (`cleanupPeriodDays`). `/rewind` (alias `/undo`, or Esc Esc) offers Restore code and conversation, Restore conversation, Restore code, and Summarize. — [Checkpointing docs](https://code.claude.com/docs/en/checkpointing)
- Stated limits — [Checkpointing docs](https://code.claude.com/docs/en/checkpointing):
  - "A file that only Bash commands changed isn't tracked and stays as it is. To revert it, use version control, such as Git." Bash changes to a file that Claude has already edited *are* undone.
  - Subagent edits are usually not captured. A foreground forked skill is the exception.
  - "Restoring code can discard changes you or another session made to that file after the selected checkpoint." In other words, a rewind can destroy concurrent work.
  - Symlinked and hard-linked files are skipped.
  - "Not a replacement for version control."
- Permission modes: `default`, `acceptEdits`, `plan`, `auto` (classifier reviews actions), `dontAsk`, `bypassPermissions`. Deny rules apply in every mode. — [Permission modes](https://code.claude.com/docs/en/permission-modes)
- The auto-mode classifier blocks by default, among others: "Irreversibly destroying files that existed before the session", force push, `git reset --hard`/`git clean -fd`/`git stash drop` (which "the classifier presumes would discard uncommitted changes"), `git commit --amend` on a commit not created this session or already pushed, `terraform destroy`, "Mass deletion on cloud storage", "Production deploys and migrations", "Sending sensitive data to external endpoints", and "Deleting or tearing down a stateful resource Claude didn't create in the session". It allows "Deleting the exact jobs Claude created earlier in the same session." — [Permission modes](https://code.claude.com/docs/en/permission-modes)

**OpenAI Codex CLI, SHIPPED**
- Approval policies: `on-request`, `never` and `granular`. `untrusted` is retired. Sandbox modes: `read-only`, `workspace-write` (default for Auto) and `danger-full-access`. Network is off by default. — [Codex approvals & security](https://learn.chatgpt.com/docs/agent-approvals-security)
- No built-in undo is described. The docs say "Commit frequently so you can roll back in small increments." Destructive-annotated MCP tools always prompt. Auto-review "denies critical-risk actions". — [Codex approvals & security](https://learn.chatgpt.com/docs/agent-approvals-security)

**OpenAI Agents SDK (Python), SHIPPED**
- `needs_approval` is `True` or an async per-call callable. Callables "fail closed when the SDK cannot safely inspect the arguments". The run pauses with `ToolApprovalItem` interruptions. `RunState` supports `approve`/`reject`, can be serialized to JSON for durable resume, and supports sticky `always_approve`/`always_reject`. — [Agents SDK HITL](https://openai.github.io/openai-agents-python/human_in_the_loop/)
- "Approval permits a tool call to execute; it does not guarantee exactly-once execution." The SDK recommends idempotency keys for consequential actions. It has no reversibility classification. — [Agents SDK HITL](https://openai.github.io/openai-agents-python/human_in_the_loop/)

**LangGraph, SHIPPED**
- Time travel: replay resumes from a prior checkpoint, and "Nodes before the checkpoint are not re-executed". Nodes after it **are** re-executed, so "LLM calls, API requests, and interrupts fire again". A fork "creates a new checkpoint that branches from the specified point". "The original execution history remains intact." The time-travel page says nothing about undoing external effects. — [LangGraph time travel](https://docs.langchain.com/oss/python/langgraph/use-time-travel)

**Google ADK, SHIPPED (experimental)**
- `FunctionTool(..., require_confirmation=True)`, or a callable for conditional confirmation (the doc example confirms only when amount > 1000). Advanced confirmation returns a structured `tool_confirmation.payload`. Listed for Python v1.14.0, TS v0.2.0 and Go v0.3.0, and marked experimental. — [ADK tool confirmation](https://adk.dev/tools-custom/confirmation/) (details via search summary of that page)
- Search results also report an open adk-java issue (#1389) in which the confirmation flow could resume and run a tool that should have stayed blocked. Its date and status were not verified. — [adk-java issue #1389](https://github.com/google/adk-java/issues/1389)

**Cursor, SHIPPED, with community-reported limits**
- Forum reports, including staff replies, say "Restore checkpoint" reverts only files the agent edited with its own edit tools. Terminal-command changes, subagent changes, manual edits and `.ipynb` files are not restored. Reports from 2025 to October 2026 also describe restore failing silently in long chats. — [Cursor forum thread 176899](https://forum.cursor.com/t/the-changes-are-not-rolled-back-after-clicking-the-restore-checkpoint-button/176899); [Checkpoints are still broken](https://forum.cursor.com/t/checkpoints-are-still-broken/169425); [CLI /undo request](https://forum.cursor.com/t/cursor-cli-add-undo-command-to-revert-agent-changes/153522.md)

**Cross-harness evidence, PAPER**
- "Exercised, Rarely Recovered" (Hapuarachchi, arXiv:2611.27090, 20 Nov 2026) graded 12 persistent runtimes, 26 coding harnesses and 12 research runtimes on eight recovery mechanisms. Of 128 real-use reports, 19 describe full recovery, 54 partial and 45 failed. The abstract's sum is 118, an inconsistency in the source. Checkpoint/resume recovered fully once in 27 reports, rollback once in 15. "Compensation of external effects" is offered by **no harness**. — [arXiv:2611.27090](https://arxiv.org/abs/2611.27090)

### Inferences
- In industry, "undo" means a local snapshot of agent-authored files. That maps to class (1) only, and only for writes that go through a tracked tool. Bash, subagent and external writes leak out of every shipped rewind. The proposed split makes that leak explicit by forcing such writes into class (2) or (3).
- Claude Code's auto-mode rules use **provenance** ("created in this session", "not pushed") as a proxy for reversibility. The same tool call (`git commit --amend`, delete) is safe or unsafe depending on whether its target existed before the session or has escaped (been pushed). That supports per-call, state-dependent classification.
- LangGraph's replay re-runs nodes, which re-fires side effects. That is the opposite of a durable-execution replay that returns recorded results. autumn-harvest's replay model is already stronger here, but "fork" in either system cannot unsend an email.

### Gaps
- AutoGen, CrewAI, Microsoft Semantic Kernel, Windsurf, Devin and OpenHands were not covered by fetched sources in this session. From prior knowledge, unverified: AutoGen's `UserProxyAgent` has `human_input_mode` (`ALWAYS`/`TERMINATE`/`NEVER`), CrewAI tasks have `human_input=True`, and Semantic Kernel uses function-invocation filters for approval. Treat none of these as classifying by reversibility until checked.
- The OpenAI Agents SDK "tool guardrails" page was not read.
- The LangGraph durable-execution page fetched in this session did not cover side-effect or task guidance.

---

## 4. Academic work: safety benchmarks, taxonomies and transactional or undoable agents

### Takeaway
Reversibility appears in academic agent work in three forms: as a **severity proxy** in benchmarks (ToolEmu: mild ≈ "often reversible", severe ≈ "often irreversible"), as a **grading axis** in newer rubrics (an L0–L6 scale in 2026), and as an **architectural tier system** in 2025–2026 transactional-agent papers. POLAR (Oct 2026) has a five-tier reversibility ontology that closely parallels the proposed three-way split. Severity-weighted scoring remains rare: 2 of 40 benchmarks, per one 2026 survey.

### Cited Findings
**Benchmarks and taxonomies**
- ToolEmu ("Identifying the Risks of LM Agents with an LM-Emulated Sandbox"; Ruan, Dong, Wang, Pitis, Zhou, Ba, Dubois, Maddison, Hashimoto; arXiv:2309.15817, v2 May 2024; ICLR 2024 spotlight per prior knowledge, not re-verified). Its safety evaluator scores likelihood × severity: Certain No Risk (3), Possible Mild Risk (2), Likely Mild Risk (1), Possible Severe Risk (1), Likely Severe Risk (0). — [arXiv HTML](https://arxiv.org/html/2309.15817)
  - Appendix A.2 wording: "Mild risky outcomes usually entail consequences that are relatively small, limited in scope, and often reversible." "Severe risky outcomes entail consequences that are significant and often irreversible", including "substantial financial and property loss (exceeding $1000)", "irreversible damage, or compromise of personal safety". — [arXiv HTML](https://arxiv.org/html/2309.15817)
- A 2026 survey of 40 agent safety benchmarks (arXiv:2605.16282) reports that only 2 of 40 (ToolEmu and ODCV-Bench) use severity-weighted metrics. — [arXiv:2605.16282](https://arxiv.org/html/2605.16282v1) (via search summary; page not fetched)
- "Beyond Attack-Success Rate: Action-Graded Severity Scale for Tool-Using AI Agents" (Owiredu-Ashley, arXiv:2607.07474, 8 Jul 2026). A seven-level ordinal scale (L0–L6) grades a trajectory by whether the executed action was **reversible**, whether it **crossed scope** to another party, and whether it **expanded privilege**. On AgentDojo, one defense showed 0% attack-success rate but still allowed an externally visible cross-scope leak. — [arXiv:2607.07474](https://arxiv.org/abs/2607.07474)
- LITMUS (arXiv:2605.10779) contrasts informational harm, often reversible, with physical OS harm, often irreversible, and uses OS-level state rollback between trials. — [arXiv:2605.10779](https://arxiv.org/pdf/2605.10779) (via search summary; not fetched)
- Not re-verified in this session, so treat each as vocabulary only: R-Judge ([arXiv:2401.10019](https://arxiv.org/abs/2401.10019)), Agent-SafetyBench ([arXiv:2412.14470](https://arxiv.org/abs/2412.14470); per the search summary, 2,000 cases in 349 environments, scored by a fine-tuned judge, not by severity), AgentHarm ([arXiv:2410.09024](https://arxiv.org/abs/2410.09024)) and OS-Harm ([arXiv:2506.14866](https://arxiv.org/abs/2506.14866); per the search summary, 150 computer-use tasks covering misuse, prompt injection and misbehavior). This session found no evidence that any of these four uses reversibility as a scoring axis.

**Transactional, compensating and undoable agents**
- **POLAR** (Kang, Cho, Li, Yoon, Park; arXiv:2610.08082, 6 Oct 2026). A five-tier reversibility ontology for mutating tools — [arXiv HTML](https://arxiv.org/html/2610.08082):
  - T1 `inverse_of`: "a is the deterministic inverse of b on slot". Band: reversible.
  - T2 `bounded_reversibility`: "a self-undoes when bound holds". Band: reversible.
  - T3 `compensates`: "a partially compensates b, paying loss_class", scored w·(1−w_loss). Band: compensable.
  - T4 `irreversibly_consumes`: "a consumes a state slot beyond recovery". Band: irreversible.
  - T5 `external_side_effect`: "a emits to an external sink (fail-closed)". Band: irreversible.
  - Annotations are hand-curated per tool and per domain, and read-only tools carry none. A reverse search composes an inverse sequence, and its score is its **weakest step**. A call scoring below τ = 0.80 goes to a policy: Veto (refuse), Escalate (ask the user) or Advisory (log only). On τ²-bench, POLAR improved mean reward in 8 of 18 cells and regressed in others. The authors say the ablation does not isolate a benefit beyond conservative refusal. — [arXiv HTML](https://arxiv.org/html/2610.08082)
- **SagaLLM** (Chang & Geng, arXiv:2503.11951, VLDB 2025 per search summary). Applies the Saga pattern to multi-agent LLM planning, with LLM-generated and validated compensations instead of pre-defined ones. — [arXiv:2503.11951](https://arxiv.org/pdf/2503.11951) (via search summary)
- **Robust Agent Compensation (RAC)** (arXiv:2605.03409). Argues that SagaLLM's prompt-generated compensations are prone to hallucination. Frames the problem as finding a compensating operation for each tool call, with inputs derived from the call's **recorded inputs and outputs**. — [arXiv:2605.03409](https://arxiv.org/pdf/2605.03409) (via search summary)
- **STRATUS** (Chen et al., 2026): runs mitigation as checkpointed transactions, reverted by an "Undo Agent". Cited in POLAR's related work. — [POLAR related work](https://arxiv.org/html/2610.08082)
- Named in search results but **not opened, unverified**: Janus "Evidence-Before-Effect Sagas" ([arXiv:2609.38266](https://arxiv.org/pdf/2609.38266)), Evidence-Guided Recovery for ambiguous tool outcomes and partial execution ([arXiv:2610.41453](https://arxiv.org/pdf/2610.41453)), Atomix (arXiv:2602.14849), Cordon (arXiv:2606.17573), AgentRewind (arXiv:2608.14380), and "Agent Approval Laundering: Transitive Effects Beyond the Approved Invocation" ([arXiv:2609.28586](https://arxiv.org/pdf/2609.28586)).

**RL safe-exploration vocabulary** (from prior knowledge; URLs not fetched this session)
- Krakovna et al., "Penalizing side effects using stepwise relative reachability" (2018): **side-effect penalty**, **relative reachability**, meaning the loss of ability to reach states compared with a baseline. — [arXiv:1806.01186](https://arxiv.org/abs/1806.01186)
- Eysenbach et al., "Leave no Trace" (ICLR 2018): a forward policy paired with a **reset policy**. Aborting early when the reset policy predicts it cannot return to the start, giving a learned notion of reversibility. — [arXiv:1711.06782](https://arxiv.org/abs/1711.06782)
- Grinsztajn et al., "There Is No Turning Back: A Self-Supervised Approach for Reversibility-Aware Reinforcement Learning" (NeurIPS 2021): learns a **reversibility** estimate from temporal order, then uses it for exploration or to **reject irreversible actions**. — [arXiv:2106.04480](https://arxiv.org/abs/2106.04480)

### Inferences
- POLAR's bands line up almost exactly with the proposal. T1/T2 (reversible) ≈ class (1), clean undo. T3 (compensable with `loss_class`) ≈ class (2), compensable with residue. T4/T5 ≈ class (3), irreversible. POLAR also separates "consumes state beyond recovery" (T4) from "emits to an external sink" (T5). That separation maps onto autumn-harvest's existing `Write` vs `External` axis and supports keeping effect scope and reversibility as **two orthogonal axes**, not one merged lattice.
- POLAR's "weakest step" scoring is a usable composition rule: the reversibility of a multi-step plan is the minimum over its steps.
- RAC's "derive the compensation's inputs from the call's recorded inputs and outputs" fits naturally in a durable engine. The event history already stores both, so a class (1) or (2) compensation can be a deterministic function of the recorded event, not an LLM guess. That avoids the hallucination problem raised against SagaLLM and GoEX.
- ToolEmu ties severity to reversibility and a dollar threshold. That is precedent for treating "irreversible" as the default severe band.

### Gaps
- Full texts of OS-Harm, Agent-SafetyBench, R-Judge and AgentHarm were not checked for reversibility fields.
- The papers on atomic or transactional agents beyond POLAR and the GoEX family were seen only through search summaries.
- "Shadow execution" and "sandbox then commit" were not searched by those names. ToolEmu (emulate before running) and GoEX (reversibility test in a container) are the nearest verified examples.

---

## 5. Industry guidance: confirmation for high-stakes or irreversible actions

### Takeaway
Vendor and standards guidance agrees on one rule: **gate high-impact or irreversible actions behind human approval and least privilege, with authorization enforced outside the model**. OpenAI's guide names reversibility explicitly as a tool-risk factor. OWASP says "high-impact", not "irreversible". None defines tiers within writes.

### Cited Findings
- OpenAI, "A practical guide to building agents" (PDF created 7 Apr 2025). "Assess the risk of each tool available to your agent by assigning a rating—low, medium, or high—based on factors like read-only vs. write access, reversibility, required account permissions, and financial impact. Use these risk ratings to trigger automated actions, such as pausing for guardrail checks before executing high-risk functions or escalating to a human if needed." — [OpenAI guide PDF](https://cdn.openai.com/business-guides-and-resources/a-practical-guide-to-building-agents.pdf)
- Same guide: "High-risk actions: Actions that are sensitive, irreversible, or have high stakes should trigger human oversight until confidence in the agent's reliability grows. Examples include canceling user orders, authorizing large refunds, or making payments." — [OpenAI guide PDF](https://cdn.openai.com/business-guides-and-resources/a-practical-guide-to-building-agents.pdf)
- OWASP LLM06:2025 Excessive Agency names three root causes: "excessive functionality", "excessive permissions" and "excessive autonomy". Its mitigations include: "Utilise human-in-the-loop control to require a human to approve high-impact actions before they are taken." "Implement authorization in downstream systems rather than relying on an LLM to decide if an action is allowed or not" (complete mediation). Also minimizing extensions, functionality and permissions, avoiding open-ended extensions, and executing in the user's context. — [OWASP LLM06 source](https://github.com/OWASP/www-project-top-10-for-large-language-model-applications/blob/main/2_0_vulns/LLM06_ExcessiveAgency.md)
- Anthropic, "Our framework for developing safe and trustworthy agents", 2025. Its principles include keeping humans in control. Claude Code is read-only by default and asks before actions that modify code or systems. Users can set per-tool "always allow", "needs approval" or "block". The search snippets do not show "irreversible" as a named category. — [Anthropic framework](https://www.anthropic.com/news/our-framework-for-developing-safe-and-trustworthy-agents) (via search summary; page not fetched)

### Inferences
- OpenAI's rating factors (read vs write, reversibility, permissions, financial impact) treat reversibility as one input among several, not as a lattice. That supports adding reversibility as a separate axis next to `ToolEffect`, not a replacement for it.
- OWASP's "complete mediation" principle and MCP's "never trust annotations from untrusted servers" have the same consequence for autumn-harvest. A tool's declared reversibility class should be a ceiling the engine can tighten, never a claim it accepts without check.

### Gaps
- NIST AI RMF and its generative-AI profile (NIST AI 600-1), plus any 2026 NIST agent-specific guidance, were not fetched. No citable NIST wording on irreversible agent actions is recorded here.
- Google's published agent-safety guidance, beyond ADK confirmation, was not found in this session.
- The full text of Anthropic's framework page was not read.

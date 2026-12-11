# Reversibility classification for agent tool calls: design theory

Scope: lattice design, effect systems, per-call classification, composition, undo data and policy usage. The target is the `ToolEffect` data model in `crates/autumn-harvest-agent/src/tool.rs`.

Current repo state (read directly, no URL):
- `ToolEffect` is `ReadOnly < Internal < Write < External`, derives `Ord`, and its doc says `effect <= ToolEffect::Internal` reads as "safe for an unattended run" (`crates/autumn-harvest-agent/src/tool.rs:17-32`).
- `fn effect(&self) -> ToolEffect` takes no input. So the class is per tool instance, not per call.
- The sandbox tool already computes its effect from runtime config: `NetworkPolicy::Allow => External`, `Deny` with `IsolationLevel >= MicroVm => Internal`, otherwise `Write` (`crates/autumn-harvest-agent/src/sandbox.rs:220-228`).
- The swarm tools pick the effect per `Kind` (`crates/autumn-harvest-agent/src/swarm/tools.rs:439-446`). Memory tools declare `Internal` (`crates/autumn-harvest-agent/src/memory.rs:1049`).
- The policy keys rules by effect (`policy.rs:157`, `by_effect.insert(effect, rule)`), and `decide_now(&self, call, tool)` already receives the call. So per-call classification fits the existing call site.

## 1. Lattice design: is reversibility orthogonal to scope, and how do safety standards model severity x reversibility?

### Takeaway
Reversibility is a separate axis from scope (who or what can observe the change). Every mature framework found keeps them as separate parameters or as separate MCP flags. The current single ladder conflates "who sees it" with "can it be undone". A product of two chains (scope x reversibility), ordered componentwise, is the standard construction. It stays a lattice, so the join and the "unknown = top" default still work.

### Cited Findings
- MCP's tool annotations already split the axes into independent booleans. `readOnlyHint` ("does not modify its environment", default false). `destructiveHint` ("may perform destructive updates"; false means "only additive updates", default **true**). `idempotentHint` ("repeatedly with the same arguments will have no additional effect", default false). `openWorldHint` ("may interact with an 'open world' of external entities ... a web search tool is open, ... a memory tool is not", default **true**). Every default is the pessimistic value — [MCP schema 2025-06-18, ToolAnnotations](https://modelcontextprotocol.io/specification/2025-06-18/schema)
- The same spec says "all properties in ToolAnnotations are **hints**", "not guaranteed to provide a faithful description of tool behavior", and "Clients should never make tool use decisions based on ToolAnnotations received from untrusted servers" — [MCP schema](https://modelcontextprotocol.io/specification/2025-06-18/schema)
- IEC 61508-5 Annex E's risk graph uses four separate parameters to pick a SIL. They are consequence (C), frequency and exposure (F), **possibility of avoiding the hazard (P)**, and demand probability (W). P has two classes: P1 "avoidance possible" and P2 "avoidance not likely / almost impossible". This is a secondary paraphrase. The standard text was not retrieved — [ABB white paper WP_SIL_1](https://library.e.abb.com/public/b1349eaeafeb8f6c80256f930050f74b/WP_SIL_1.pdf); [Chalmers course notes on functional safety](https://www.cse.chalmers.se/edu/year/2011/course/EDA122/course-material-2011/SPINFO201027%20Functional_Safety.pdf)
- The risk-graph method "must yield conservative results so that required risk reduction is not underestimated". Its parameters are criticized as subjective — [Techniques de l'Ingénieur, "What is a risk graph?"](https://www.techniques-ingenieur.fr/en/resources/article/ti593/evaluation-of-the-required-sil-level-of-safety-instrumented-functions-sif-sil-level-allocation-fic0542/what-is-a-risk-graph-1)
- ISO 14971 defines severity as a "measure of the possible consequences of a hazard" and leaves the scale to the manufacturer. A Johner Institute template folds irreversibility *into* the severity class ("critical" = intensive treatment needed or irreversible harm with ≥ n% disability). In medical devices, reversibility is often an attribute that raises severity, not a separate axis — [Johner Institute, severity of harm under ISO 14971](https://blog.johner-institute.com/iso-14971-risk-management/severity-harm-iso-14971/)
- An EU injury-severity table separates reversible from irreversible consequences. It says authorities can justifiably spend more effort on preventing irreversible consequences than temporary discomfort — [EU Injury Severity Rating Table (Australian Dept of Infrastructure copy)](https://www.infrastructure.gov.au/sites/default/files/migrated/vehicles/recalls/rvr/files/Attachment-A-EU-Injury-Severity-Rating-Table.pdf)
- FMEA's Risk Priority Number (Severity x Occurrence x Detection) is widely criticized. Ordinal scores are multiplied, and only 120 distinct values exist in 1..1000, so different risks tie. AIAG-VDA FMEA dropped RPN for an Action Priority lookup table — [Quality Digest, Wheeler "Problems with risk priority numbers"](https://www.qualitydigest.com/inside/quality-insider-article/problems-risk-priority-numbers.html); [Bioprocess Online, "Is it time to say goodbye to RPN"](https://www.bioprocessonline.com/doc/is-it-time-to-say-goodbye-to-fmea-risk-priority-number-rpn-scores-0001)
- A 2025 study found FMEA "does not meet all risk analysis requirements per ISO14971:2019" — [DOAJ, J. Open Innovation (Mar 2025)](https://doaj.org/article/7e8ce2bfa080498f8b15a1969e8352d4)
- Google's SAIF agent self-assessment frames the safeguard as the user having the final say before "state-changing or irreversible actions with high consequences". That puts irreversibility next to consequence as a gating criterion, not inside a scope ladder — [Google SAIF Agent Risk Self Assessment](https://saif.google/agent-risk-self-assessment); [Google's Approach for Secure AI Agents](https://services.google.com/fh/files/misc/google_approach_for_secure_ai_agents.pdf)
- OpenAI's agent-governance paper treats irreversibility as its own criterion for approval: "initiating an irreversible large financial transaction". It also treats it as the criterion for after-the-fact review: "Actions that can only be reviewed after the fact should be more easily reversible than those that require approval" (§4.2, §4.4) — [OpenAI, Practices for Governing Agentic AI Systems](https://cdn.openai.com/papers/practices-for-governing-agentic-ai-systems.pdf)
- GoEx (Berkeley) separates the two concepts by name. "Undo" covers reversible actions. "Damage confinement" ("blast-radius confinement"), "a quantification of the user's risk appetite", covers the actions that cannot be undone, through credential scoping — [GoEx, arXiv 2404.06921](https://arxiv.org/html/2404.06921v1)
- Gmail's "Undo Send" can be set to a 5, 10, 20 or 30 second cancellation period. "After that, the message is actually delivered and can't be taken back." So an External action is reversible inside a window and irreversible after it — [Google Support, send or unsend Gmail messages](https://support.google.com/mail/answer/2645922?hl=en); [Google blog](https://blog.google/products/gmail/how-to-unsend-email-gmail/)
- Denning's lattice model of information flow requires the classes to form a lattice. A class set that is not a lattice can be made one by adding classes without changing the flows among the originals. The combining operator is associative and commutative — [Denning 1976, A Lattice Model of Secure Information Flow](https://courses.cs.duke.edu/spring15/cps210/readings/ifc-denning76.pdf); [Purdue lecture notes](https://www.cs.purdue.edu/homes/ninghui/courses/Spring06/lectures/lecture06.pdf)

### Inferences
- **Counterexamples break the single ladder.**
  - Creating a Gmail draft, or sending with an undo window, is External in scope and clean or windowed in reversibility.
  - Deleting the agent's own memory with no history is Internal in scope and irreversible. Under the current ladder it is "safe for an unattended run" (`<= Internal`), which is wrong.
  - Re-sending an idempotent webhook is External in scope but idempotent.
  - No total order can put "Internal+irreversible" and "External+reversible" in a defensible sequence. They are incomparable, and a ladder forces an arbitrary choice.
- **Recommended shape.** Use `Effect = Scope x Reversibility`, both chains, ordered componentwise: `(s1,r1) <= (s2,r2)` iff `s1 <= s2 && r1 <= r2`.
  - Scope: `None(read) < Internal < Shared(Write) < External`.
  - Reversibility: `Clean < Residue < Irreversible`. `Clean` means an exact inverse or a discardable before-image. `Residue` means compensable, but observers may have seen it, or side data remains. An optional `Windowed{until}` can refine Residue or Clean, see section 5.
  - The product of two finite chains is a finite distributive lattice. The join is componentwise `max`, the bottom is `(None, Clean)`, and the top is `(External, Irreversible)`. Every lattice law a Verus proof needs follows from the per-chain `Ord`.
- **ReadOnly does not need a reversibility value.** Model it as scope `None`, and force or normalize reversibility to `Clean`. Do not let `(None, Irreversible)` be constructible. Otherwise the product has meaningless points. A smart constructor and a Verus invariant can enforce this.
- **Keep the old ladder as a projection.** A function `legacy(e) -> ToolEffect` keeps existing `by_effect` rules working. The serde wire name `write`/`external` maps to the scope component. This lets the migration be additive.
- **Risk-matrix lesson.** Do not collapse the two axes into a product score (the RPN mistake). Drive policy with an explicit lookup table over the product, as the AIAG-VDA Action Priority table does. A 4x3 table is small enough to state in full and to prove total.
- **A possible third axis.** Idempotency (MCP `idempotentHint`) is orthogonal to both, and it matters for retries (section 6). Keep it a separate boolean, not a lattice point.

### Gaps
- No primary text of IEC 61508-5 Annex E or ISO/TR 24971 tables was retrieved. The parameter descriptions are secondary paraphrases.
- No published Microsoft agent-risk framework with an explicit reversibility axis was found in this pass. The Microsoft agent failure-mode taxonomy was not fetched.
- No source was found confirming GitHub draft-PR side effects. Notifications and webhooks fire on PR creation, so a draft PR is probably "Residue", not "Clean". This is unverified.

## 2. Effect systems in PL: which ideas apply to typing tools and runs?

### Takeaway
Treat a tool's class as an effect annotation and a run's class as the effect of a program. Two theory results carry over directly.
- **Commutative effect systems are join-semilattices.** A set or product of classes with `join` is the textbook structure.
- **Order-sensitive properties need a sequential effect system.** "No compensable step after the pivot" is one. Gordon's effect quantales give that structure: a join-semilattice plus a non-commutative sequencing monoid with an error top.

Capability systems give the runtime half: a tool can only do what the handle it holds allows. Affine or linear types fit undo tokens that may be spent once.

### Cited Findings
- Koka types effects as rows, such as `<div|e>`, with row polymorphism that allows duplicate labels. Duplicates give natural types to effect elimination, such as catching exceptions. Effect labels carry semantic guarantees: an expression typed without `div` always terminates — [Leijen, Koka: Programming with Row-polymorphic Effect Types (MSR-TR-2013-79)](https://www.microsoft.com/en-us/research/publication/koka-programming-with-row-polymorphic-effect-types/); [PDF](https://microsoft.com/en-us/research/wp-content/uploads/2016/02/koka-effects-2013.pdf)
- Koka's overview notes that explicit sub-effect constraints "became unreadable", which motivated rows — [Koka 2012 overview slides](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/koka-2012-overviewkoka.pdf)
- Plotkin and Pretnar's handlers: an algebraic effect is a set of operations plus equations. A handler gives a new algebra, that is, a redefinition of every operation. The construction generalizes exception handlers — [Plotkin & Pretnar, Handling Algebraic Effects, LMCS 2013](https://arxiv.org/abs/1312.1399v1)
- Later work found that many useful handlers do not respect the effect's equations. So most current work assumes trivial equational theories, and Lukšič and Pretnar propose annotating computation types with the equations they respect — [Local algebraic effect theories, JFP](https://www.cambridge.org/core/services/aop-cambridge-core/content/view/670D4567BB7D87DA956E1EAD7F1DFD6F/S0956796819000212a.pdf/local-algebraic-effect-theories.pdf)
- Gordon: commutative effect systems form "a bounded join semilattice — a lattice with top, bottom, and all binary joins". "If an effect system is not a join semilattice, why not? (Usually this indicates a mistake.)" Where effects are sets of capabilities, "simply specifying the capabilities and exploiting the default powerset lattice makes core design choices straightforward" — [Gordon, A Generic Approach to Flow-Sensitive Polymorphic Effects, ECOOP 2017 / arXiv 1705.02264](https://arxiv.org/abs/1705.02264)
- Gordon defines an *effect quantale* as "essentially an upper unital quantale with nilpotent top", equivalently "a bounded-join-semilattice-ordered monoid with nilpotent top". The semilattice gives subeffecting. A "(non-commutative) monoid operation ▷ will act as the sequential composition". The unit `I` is the empty effect and "need not be a bottom element". `⊤` is "an error (invalid effect ...)". Distributivity of ▷ over joins lets common prefixes and suffixes move in and out of joins. The paper also gives derived constructions for products and iteration — [Gordon, arXiv 1705.02264](https://arxiv.org/abs/1705.02264)
- Gordon's atomicity example uses Flanagan and Qadeer's mover classes (Lipton reduction): right (R), both (B), left (L) movers and atomic (A). "Any sequence of movers matching the regular expression (R∗ B∗)∗ A (B∗ L∗)∗ reduces to an atomic action." This sequential effect quantale has the same shape as the saga rule *compensable\* pivot retriable\** (section 4) — [Gordon, arXiv 1705.02264, §4.2 and Fig. 1](https://arxiv.org/abs/1705.02264)
- Katsumata's parametric effect (graded) monads index effects by a preordered monoid. That is weaker than a join-semilattice, and the join used for `let` is "sound but not always precise". All of Katsumata's own examples are total join-semilattices satisfying the effect-quantale laws — [Orchard et al., Unifying graded and parameterised monads, arXiv 2001.10274](https://arxiv.org/pdf/2001.10274); [Gordon, Polymorphic Iterable Sequential Effect Systems, arXiv 1808.02010](https://arxiv.org/pdf/1808.02010)
- Object capabilities: authority comes only from held references. Attenuation is a proxy that forwards only allowed messages. "Deep attenuation" applies the same restriction to every object obtained through the wrapped one, through a membrane — [Wikipedia, Object-capability model](https://www.wikipedia.org/wiki/Object-capability_model)
- Capabilities give "much better support for least-privilege operation and for avoiding confused deputy problems" than ACLs — [Miller, Yee & Shapiro, Capability Myths Demolished](https://classpages.cselabs.umn.edu/Fall-2024/csci5271/papers/SRL2003-02.pdf)
- Miller's thesis defines authority versus permission — [Miller 2006, Robust Composition (via arXiv 1907.07154 survey)](https://arxiv.org/pdf/1907.07154)

### Inferences
- **Two lattice structures, both needed.**
  - The per-call class lives in a commutative join-semilattice. It answers "how bad can this call be".
  - The run lives in a sequential effect quantale. It answers "is this sequence well-formed": no compensable step after a pivot, at most one pivot per atomic unit.
  - Do not try to get the saga rule from `max` alone. `max` is commutative, and pivot ordering is not.
- **A concrete saga quantale.** Elements are `{Empty, C, P, R, ⊤err}` plus joins, giving phase sets. Sequencing works as follows.
  - `C▷C = C`, `C▷P = P`, `P▷R = R`, `R▷R = R`, and `C▷R = R`, because a run may have no pivot.
  - `P▷C = ⊤err` and `R▷C = ⊤err` in strict mode. In lenient mode they flag a new sub-saga.
  - `P▷P = ⊤err` within one atomic unit.
  - Mapping: `Clean`/`Residue` calls are C, `Irreversible` is P, and idempotent post-pivot steps are R.
  - Proof obligations for Verus: associativity of ▷, unit laws, ⊤ absorbing (nilpotent), and distributivity over join. These are finite tables, so the proofs reduce to case analysis that `by (compute)` or exhaustive `match` lemmas can handle.
- **Row/set view for scope.** A row or set of resource capabilities (`fs:/repo`, `net:api.github.com`, `mail:send`) is more precise than a scope chain. The chain can be the abstraction (a Galois-connection-style projection) used for policy, while the set is kept for audit and for attenuation. Gordon's "powerset lattice" remark endorses this default.
- **Handlers equal the harness.** A tool call is an operation, and the harness is its handler. Speculative or "dry run" mode is a different handler that interprets `Write` operations into a staging area. This handler substitution is exactly what algebraic effects formalize. A run built against operations, not direct I/O, can be re-handled for preview, sandbox or replay.
- **Capabilities instead of claims.** The sandbox tool already ties its class to the capabilities it holds (network on or off, isolation level). Generalize: derive the class from the attenuated capabilities a call is given, such as a path-prefix-scoped fs handle or a network allowlist. The class is then a consequence of authority, not a self-report.
- **Affine undo tokens.** In Rust, a non-`Clone`, non-`Copy` `UndoToken` consumed by value in `undo(self)` gives at-most-once use at compile time. `#[must_use]` warns when one is dropped. Durable persistence breaks the type-level guarantee across replays, so it needs a runtime one-shot guard: a DB row with a CAS state `Pending -> Undone | Expired`. This mirrors the repo's CAS discipline. This is design inference, not sourced.

### Gaps
- No WASI capability documentation was retrieved (preopened directories, `wasi:filesystem` descriptors). The WASI claim rests on general ocap literature only.
- No published effect system specifically for agent tools or reversibility was found in this pass.

## 3. Dynamic classification: per-call classify(input), post-hoc reports, trust and verification

### Takeaway
The class is a property of a call in a world state, not of a tool. Use three tiers.
1. Static upper bound per tool. Today's `effect()`, which must be sound.
2. Pre-flight `classify(input, ctx)`, which may only refine *downward* within that bound.
3. Post-hoc `outcome.class` plus an undo token, which the harness checks against the pre-flight claim.

Unknown or missing means top. Only harness-verified or capability-derived claims may lower a class below the static bound. Tool-asserted claims are hints, in the MCP sense.

### Cited Findings
- MCP's annotations default to the pessimistic value: `destructiveHint: true`, `openWorldHint: true`, `readOnlyHint: false`, `idempotentHint: false`. Untrusted servers' hints must not drive decisions — [MCP schema](https://modelcontextprotocol.io/specification/2025-06-18/schema)
- GoEx does not trust LLM-generated inverses. It runs the action and its generated undo in a container against a generated test bed, compares results, shows them to the user, and records "whether the reversion worked" for future calls. It concedes: "We recognize that this gives no guarantees." — [GoEx arXiv 2404.06921](https://arxiv.org/html/2404.06921v1)
- GoEx says a name-level inverse is wrong: "it is *not* sufficient to say the reverse of send_slack_message is delete_slack_message". The inverse depends on arguments and the returned ids — [GoEx](https://arxiv.org/html/2404.06921v1)
- GoEx ranks mechanisms by guarantee. Transaction (DB rollback) and Git versioning give "reversal guarantees that branch 1 [LLM-generated inverse] cannot, at the expense of higher performance overhead" — [GoEx](https://arxiv.org/html/2404.06921v1)
- In RL, reversibility can be estimated without labels, by learning to order trajectory events in time (RAE/RAC). This is approximate and learned, so it is useful as a signal but not as an authority — [Grinsztajn et al., There Is No Turning Back, NeurIPS 2021](https://arxiv.org/abs/2106.04480v3)
- The risk-graph method must be conservative "so that required risk reduction is not underestimated" — [Techniques de l'Ingénieur](https://www.techniques-ingenieur.fr/en/resources/article/ti593/evaluation-of-the-required-sil-level-of-safety-instrumented-functions-sif-sil-level-allocation-fic0542/what-is-a-risk-graph-1)

### Inferences
- **Proposed trait shape** (sketch, not code to commit):
  - `fn effect_bound(&self) -> Effect`: static, sound, the upper bound. It feeds the tool listing and coarse policy.
  - `fn classify(&self, input, ctx) -> Classified { effect: Effect, basis: Basis }`, with the default impl returning `effect_bound()` and `Basis::Declared`.
  - `Basis` is `Declared | Probed { evidence } | CapabilityDerived | HarnessVerified`.
  - The harness enforces `classify(..).effect <= effect_bound()`, the monotone refinement check. A claim above the bound is a tool bug: fail closed and use the claim. A claim below it is accepted only per the trust rules below.
- **Who may claim a class.**
  - (a) The **harness** may lower a class when it controls the undo mechanism: workspace snapshot, git stash/commit in a harness-owned worktree, DB transaction held open, staging handler.
  - (b) A **first-party tool** compiled into the binary may lower it with `Basis::Probed`. Examples: "path is git-tracked and the index is clean", "target is a draft object". The probe result is recorded in the event history for replay.
  - (c) A **third-party or MCP tool** may never lower below its operator-configured bound. Its hints only *raise* the class.
  - (d) An **operator** may pin a class per tool or per argument pattern in policy config. That pin is an upper bound the tool cannot exceed downward.
- **Time-of-check versus time-of-use.** "Path is tracked and clean" can change between classify and execute. Run the probe and the write under one lock, or make the write itself produce the before-image: snapshot, then write. A before-image taken by the harness is self-verifying. The undo exists because the harness holds it, not because the tool said so.
- **Post-hoc check.** The tool returns `Outcome { class, undo: Option<UndoToken> }`. If the post-hoc class is above the pre-flight class, record a policy violation event, raise the run's class, and alert. If the outcome claims `Clean` but provides no token, treat it as `Irreversible`.
- **Conformance suite.** For each tool claiming `Clean`, use a property test: `state0 -> do(input) -> undo(token) -> state0'`, with `state0 == state0'` on the observable projection. Use generated inputs, the GoEx idea made deterministic. `Residue` tools test `undo` restores the primary state, and they list the residue fields. Run it in CI per tool. A tool that fails is capped at `Irreversible` for that input shape.
- **Determinism and replay.** Because autumn-harvest replays from `harvest_events`, the per-call class and its evidence must be recorded as event data at decision time. Never recompute it on replay, because the git state may differ. This follows the append-only invariant in CLAUDE.md.
- **The sandbox precedent.** `sandbox.rs` derives its effect from runtime config. That is a capability-derived class. The proposed design generalizes it from "per instance" to "per call".

### Gaps
- No industry standard for a per-call reversibility classification API was found. MCP's annotations are per tool, not per call. The MCP 2025-11 or later spec revisions were not checked for per-call annotations.
- No empirical data was found on how often tool self-classification is wrong.

## 4. Composition: class of a sequence or a run; pivot rule; order properties to prove

### Takeaway
For gating "how bad is what has happened so far", the run class is the componentwise join (max) of its calls. It is monotone, associative, commutative and idempotent, with bottom as identity and top absorbing. For deciding *what recovery is allowed*, the join is not enough. Use the saga structure "compensable\*, pivot, retriable\*". Once a pivot commits, earlier compensable steps must not be rolled back blindly; the run must go forward. That is a sequential, non-commutative property.

### Cited Findings
- Saga steps are compensable, pivot or retriable. The pivot is "the go/no-go point". Once it succeeds, compensation is no longer relevant and the remaining steps must finish. Retriable steps must be idempotent — [Microsoft Azure Architecture Center, Saga pattern](https://learn.microsoft.com/en-us/azure/architecture/patterns/saga); [AWS Prescriptive Guidance, Saga patterns](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/saga.html)
- Sources differ on placement. The pivot can be the last compensable step or the first retriable one — [Microsoft Azure reference architecture](https://learn.microsoft.com/sr-latn-rs/azure/architecture/reference-architectures/saga/saga)
- An irreversible action such as a payout or an email placed before the pivot cannot be retracted, so it should be the pivot or a retriable step — [arc42 quality model, saga pattern](https://quality.arc42.org/approaches/saga-pattern)
- GoEx groups actions into commits or checkpoints so undo applies to a scope. Users can request atomicity: either all operations in a task complete, or the system reverts to the initial state — [GoEx](https://arxiv.org/html/2404.06921v1)
- Relative reachability has a known limit: "if the objective requires an irreversible action (e.g. breaking eggs for the omelette), then any further irreversible actions will not be penalized, since reversibility has already been lost." An absorbing "irreversible" state stops discriminating among later actions. Penalizing only reversibility also creates an incentive to block others' irreversible changes — [Krakovna et al., Penalizing side effects using stepwise relative reachability, arXiv 1806.01186](https://arxiv.org/abs/1806.01186v2)
- Effect-quantale laws: the join-semilattice gives subeffecting. A non-commutative ▷ gives sequencing with unit `I` and nilpotent error top. ▷ distributes over joins. Products of effect quantales are effect quantales (a derived construction) — [Gordon arXiv 1705.02264](https://arxiv.org/abs/1705.02264)
- Graded-monad semantics: a `let` with a join is sound but imprecise. A preordered monoid gives finer sequencing — [Orchard et al. arXiv 2001.10274](https://arxiv.org/pdf/2001.10274)

### Inferences
- **Properties to prove in Verus for the per-call class lattice `(E, <=, join, bot, top)`:**
  1. `join` is associative, commutative and idempotent.
  2. `a <= join(a,b)`.
  3. `join(a, bot) == a`, and `join(a, top) == top`.
  4. `<=` is a partial order (antisymmetric). It is **not** total once it is a product.
  5. Run class is monotone: `run_class(xs ++ [x]) >= run_class(xs)`.
  6. Refinement soundness: `classify(i) <= effect_bound()` for every accepted claim.
  7. Default safety: `classify` on error or timeout returns `top`.
  8. The policy table is monotone: `e1 <= e2 ==> rule(e1) <= rule(e2)` in `Allow < Ask < Deny`. This is the key gate property, because a higher class can never get a laxer gate.
- **Partial order consequences.** `Ord` cannot be derived on the product. Code that compares effects with `<` must move to `PartialOrd` or explicit `leq`. Anywhere a total ordering was relied on, such as sorting or `max()` over an iterator, needs `join` instead. Grep `max()` and `<=` uses of `ToolEffect` before migrating. The current doc example `effect <= ToolEffect::Internal` becomes `effect.scope <= Internal && effect.rev <= Clean`. That is a more honest "unattended-safe" predicate.
- **Join is saturating, so do not gate on the run class alone.** After the first irreversible call, the run class is top forever (Krakovna's omelette problem). Gate each call on *its own* class. Use the run join for reporting, for "can this whole run be rolled back", and for choosing the recovery mode.
- **Recovery semantics derived from the sequence.**
  - Before any pivot: abort means run the compensations in reverse order (LIFO), as in standard sagas.
  - After a pivot: abort is forbidden. The run must roll forward through retriable steps, or stop and escalate to a human. Compensating pre-pivot steps "blindly" could leave the world inconsistent with the committed pivot. Example: the email announcing a PR was sent, and then the PR branch is deleted.
  - Record the pivot index in history. Each sub-task or checkpoint (GoEx "commit") can be its own saga with its own pivot.
- **Compensations have classes too.** A compensation of a `Residue` step is itself a write, and may fail. Treat the undo token's execution as a tool call with its own class. Require that the compensation's class is `<=` the forward class, so an undo is never riskier than the action. Make compensations retriable (idempotent).
- **Residue and composition.** Two Residue steps join to Residue. But residue accumulates, because observers saw both. If the UI must say what remains after undo, keep the residue *set* (a powerset component), not only the max.

### Gaps
- No formal (mechanized) treatment of saga pivot ordering as an effect quantale was found. The mapping to Gordon's atomicity quantale is my own analogy.
- No source quantifies how often agent runs need multiple pivots.

## 5. Undo tokens and inverse operations: before-images vs semantic inverses; expiry

### Takeaway
There are three mechanisms, in decreasing strength.
- (a) **Isolation, then commit**: a staging area, an open transaction or a worktree. The undo is "discard", which is exact and needs no inverse.
- (b) **Before-image** recorded at write time: a snapshot, a git object or a row copy. The undo is a restore, which is exact for the owned state but blind to concurrent writers.
- (c) **Semantic inverse API**: delete the message, close the PR. Compensable, usually with residue, and dependent on the counterparty's API and retention.

Lenses formalize (b) and (c) as round-trip laws you can test. Undo data must have an explicit expiry, and the class must degrade when the window closes.

### Cited Findings
- Lenses: each expression denotes both a `get` (concrete to view) and a `put` (updated view plus original concrete to new concrete). They guarantee "strong well-behavedness and totality" for well-typed lenses. Well-behavedness is the round-trip laws, usually named GetPut and PutGet — [Foster, Greenwald, Moore, Pierce, Schmitt, Combinators for Bidirectional Tree Transformations, TOPLAS 2007](https://www.cis.upenn.edu/~bcpierce/papers/lenses-toplas-final.pdf); [HAL copy](https://hal.archives-ouvertes.fr/inria-00484971)
- GoEx: database "versioning" holds the ACID transaction open until the user commits or rolls back. Filesystem undo uses Git scoped to a user path, with Git LFS above 200 MB. Journaling or log-structured filesystem undo is left as future work. No undo time window is specified for any action type — [GoEx](https://arxiv.org/html/2404.06921v1)
- GoEx's fallback for services without privileged undo is to "keep a local copy before deletion", which is a before-image — [GoEx](https://arxiv.org/html/2404.06921v1)
- "Emails currently cannot be unsent after some time has elapsed" — [GoEx blog](https://gorilla.cs.berkeley.edu/blogs/10_gorilla_exec_engine.html)
- Gmail Undo Send has a 5 to 30 second window. After that the message "can't be taken back" — [Google Support](https://support.google.com/mail/answer/2645922?hl=en)

### Inferences
- **Undo token schema** (proposal):
  - `UndoToken { kind: Discard | Restore{before_image_ref} | Inverse{op, args}, scope, created_at, expires_at: Option<Timestamp>, residue: Vec<ResidueKind>, verified: VerificationLevel }`.
  - The token is data recorded at write time, which makes it replay-safe and auditable. Never derive it lazily from the tool name (the GoEx `send` vs `delete` lesson).
- **Lens laws as conformance properties.**
  - For a `Clean` claim: `undo(do(s, x), token) == s` on the tool's observable projection. That is the "PutGet"-style round trip.
  - For idempotency: `do(do(s,x),x) == do(s,x)`.
  - These are property tests per tool, and for harness-owned mechanisms such as worktree snapshots they are Verus lemmas.
- **Expiry makes the class time-dependent.** A Gmail send is `Windowed(30s)` and then becomes Irreversible. A harness before-image is Clean until GC. So the stored class is `rev_at(t)`.
  - The token's `expires_at` must be checked when undo is *attempted*. An expired token means the step is now a pivot after the fact.
  - The run class at time t is the join over `rev_at(t)` of the steps. It is monotone in t, so the class only ever rises as windows close. That is provable and matches "safe default is top".
- **GC policy.** Before-images live until the run is terminal plus a retention period, or until an explicit commit. Undo data that holds payload must follow the same PII-erasure path as `harvest_events` (CLAUDE.md exception #2), or erasure will be bypassed through undo blobs. When GC deletes a before-image, the step's class must be raised and recorded as an event, never silently.
- **Residue catalogue.** Residue examples: notifications sent, webhooks fired, cache entries, audit log lines, other users' views, counters and ids consumed. Make `ResidueKind` an enum so approval prompts can say exactly what remains after undo.

### Gaps
- No primary source was found on undo-window conventions across major APIs (GitHub, Slack edit/delete windows, Stripe refunds versus cancellations). Each needs a per-integration check.
- Reversible-computing surveys (Landauer/Bennett lineage, Janus) were not fetched. They are likely of low practical value here, beyond the "record the before-image" principle.

## 6. Policy usage: gates, speculative execution, retries, approvals

### Takeaway
Drive gates from a monotone table over (scope x reversibility), with per-call classes. Run speculatively only what is Clean under a harness-owned discard mechanism. Require idempotency, or keys, before auto-retrying anything at or above the pivot. Approval prompts must name the reversibility class, the residue and the undo window. Approval fatigue is a known failure mode, so do not ask about Clean actions.

### Cited Findings
- Requiring proactive user authorization for irreversible, high-stakes actions is "a standard way to limit egregious failures". The challenge is giving the user enough context, and approvals degrade when "the user must approve many decisions and thus must make each approval quickly" — [OpenAI, Practices for Governing Agentic AI Systems §4.2](https://cdn.openai.com/papers/practices-for-governing-agentic-ai-systems.pdf)
- The same paper asks for best practices such as "minimum review times" so that approvals do not become a "rubber stamp". It suggests an action ledger as a lighter alternative for reversible actions: "Actions that can only be reviewed after the fact should be more easily reversible than those that require approval" (§4.4) — [OpenAI](https://cdn.openai.com/papers/practices-for-governing-agentic-ai-systems.pdf)
- SAIF: the user should have the final say before "state-changing or irreversible actions with high consequences". It also asks whether an agent runs asynchronously when the user may not be present — [Google SAIF agent self-assessment](https://saif.google/agent-risk-self-assessment); [Google's Approach for Secure AI Agents](https://services.google.com/fh/files/misc/google_approach_for_secure_ai_agents.pdf)
- GoEx's thesis is that checking an output after execution is often easier than checking it in advance. That holds only if undo exists; otherwise fall back to damage confinement — [GoEx](https://arxiv.org/html/2404.06921v1)
- Retriable saga steps must be idempotent — [Azure Saga pattern](https://learn.microsoft.com/en-us/azure/architecture/patterns/saga)
- MCP's `idempotentHint` defaults to false — [MCP schema](https://modelcontextprotocol.io/specification/2025-06-18/schema)

### Inferences
- **A default gate table** (unattended run; rows are reversibility, columns are scope None / Internal / Shared / External):
  - Clean: Allow / Allow / Allow / Allow-if-harness-verified, else Ask.
  - Residue: Allow / Allow / Ask / Ask.
  - Irreversible: n/a / Ask / Ask / Deny-unless-preapproved.
  - The table must be proven monotone (section 4, property 8). Interactive runs shift one step laxer. Operators override per tool by name, as `by_name` already does.
- **Speculative execution.** Allow it only for calls whose class is Clean *with* `Basis::HarnessVerified` or `CapabilityDerived`. Run them in a staging handler (section 2). Promote on commit. Discarding is the undo. Never speculate on Residue: the residue *is* the leak.
- **Retries** (durable engine specifics).
  - Auto-retry with backoff is safe for Clean, and for idempotent steps of any class.
  - For a non-idempotent Irreversible step, an unknown outcome (timeout after send) must not be blindly retried. Require an idempotency key carried in the event history, or a read-back probe, or escalate.
  - Retriable post-pivot steps must be idempotent by contract, as in sagas.
  - Note that `retry` and `class` interact: a timed-out Irreversible call has unknown effect, so record it as "happened" (top) for the run class.
- **Approval content.** Show the class ("cannot be undone" versus "can be undone until 14:05 UTC" versus "can be undone, but recipients were notified"). Show the residue list, the pivot status of the run ("this is the point of no return; 3 earlier steps will no longer be rolled back automatically"), and the evidence basis ("classified by tool, unverified").
  - Do not ask for Clean steps, which addresses approval fatigue.
  - Default an unanswered approval to deny, never proceed on timeout. This comes from a third-party practitioner source surfaced in search and is not verified primary guidance — [Arcjet, preventing irreversible AI agent actions](https://arcjet.com/learn/prevent-irreversible-ai-agent-actions)
- **The policy needs `decide_now(call, tool)` to see the per-call class.** Compute `classify()` before `decide_now`, record it as an event, and key `by_effect` on the product type. The legacy single-ladder keys can be kept through the projection in section 1.

### Gaps
- No quantitative study was found on approval fatigue rates in agent UIs.
- No standard "risk tier to gate" table from Microsoft or Google with explicit cells was found. The table above is a proposal derived from the cited principles, not a cited standard.

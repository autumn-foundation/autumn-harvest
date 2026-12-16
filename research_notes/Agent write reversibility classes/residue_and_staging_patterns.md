# Residue and Staging Patterns: what remains after an undo, and how to move an action down a reversibility class

Scope note: these notes cover (a) the kinds of residue, (b) patterns that convert or delay effects, and (c) how each pattern changes an action's class. The class names are the user's: 1 = compensable with a clean undo, 2 = compensable with residue, 3 = irreversible. Research date: 2026-12-07. Facts that were not checked against a fetched or searched source this session are kept under "Inferences" or "Gaps" and labelled as such.

## Kinds of residue: is there an existing taxonomy?

### Takeaway
No standard industry taxonomy of residue exists. The closest formal match is a November 2026 preprint, "Can You Undo It?". It defines five reversibility classes (R0 to R4). Its R1 class depends on three conditions: the prior state is captured, the principal can write it back, and no outside party has observed the changed state. Each of the user's residue kinds breaks one of those three conditions. The saga literature supplies older vocabulary: compensable, pivot and retriable steps, plus "countermeasures" for the missing isolation.

### Cited Findings
**Formal taxonomy: "Can You Undo It? Reversibility Classes for AI Agent Actions"** (Waghmare and Sufi, arXiv 2611.22075, submitted 17 Nov 2026, preprint, not peer reviewed) — [arXiv abs](https://arxiv.org/abs/2611.22075), [HTML full text](https://arxiv.org/html/2611.22075)
- The five classes, quoted from Table A1 — [arXiv HTML](https://arxiv.org/html/2611.22075):
  - **R0 No effect**: "No external state change within the declared effect boundary."
  - **R1 Restorable**: "Prior state is recorded, writable by the principal and unobserved outside its control."
  - **R2 Compensable**: "A known further action reaches an accepted equivalent state at a bounded, knowable cost."
  - **R3 Hard to recover**: recovery needs a human, an outside process or unbounded effort. This includes changes to access, credentials, availability or physical state.
  - **R4 Irreversible**: disclosure, unrecoverable destruction, or another consequence that cannot be recalled or compensated.
- The **prior-state capture contract**: exact restoration requires that the prior state is recorded in full, that the principal can write it back without another person's help, and that no outside party has seen or acted on the changed state. A capture-based R1 override must declare what it saves, how it restores, and how long it keeps the capture. "Capture must be confirmed before the call; failure reverts to the underlying class." Each captured decision carries a capture reference in its audit record — [arXiv HTML](https://arxiv.org/html/2611.22075)
- The **conservative defaults**: read-only hints map to R0. Open-world operations map to R4. Closed-world non-destructive operations map to R1. Closed-world destructive operations map to R3. No default produces R2. An unclassified tool with no trusted mapping stays R4. The evaluated hook asks for approval on R2 to R4 — [arXiv HTML](https://arxiv.org/html/2611.22075)
- **Argument-sensitive rules** are ordered, and the first match wins. A missing or unmatched input keeps the base class. A rule that lowers the class should match a narrow, positive form. The paper says a query that starts with `SELECT` is not enough evidence that it only reads — [arXiv HTML](https://arxiv.org/html/2611.22075)
- The registry covers 536 tools across 20 MCP servers, with 738 rule-case checks. The authors say this does not establish accuracy across the registry, less harm in production, or general recovery reliability. One AI-assisted reviewer approved 148 ratings, and 75 matched the registry, so this is not independent agreement — [arXiv abs](https://arxiv.org/abs/2611.22075); search summary of the same paper.

**Empirical residue findings from the same paper (synthetic fixtures)** — [arXiv HTML](https://arxiv.org/html/2611.22075)
- **Files (lost concurrent write):** a later edit to a *different paragraph* was erased by whole-file snapshot restore in 4 of 4 cases. An "unchanged-only" guard deferred the undo and kept the edit. A three-way merge also kept it. When the later edits overlapped, the merge deferred.
- **Git:** `git_commit` is an exception to the draft R1 label. During a pending merge, the documented soft reset "loses MERGE_HEAD, MERGE_MSG and MERGE_MODE in 2/2". After a contributor made a later commit, a plain reset removed that commit from the branch tip. A tip guard deferred the undo and kept the commit.
- **SQLite:** for an AUTOINCREMENT table, a drop leaves an empty `sqlite_sequence` table, so the logical state differs from the original. If a row was inserted later, a naive drop erased it. A captured reverse `UPDATE` restored the target row when nothing else had touched that row. When the same row had changed later, the reverse update matched zero rows and kept the later value.
- **Browsers:** native tab restore recovered unsaved textareas in the tested Chromium and Firefox but not in Safari. Unsaved rich-editor content came back empty in all three browsers. A first-edit checkpoint was not enough to restore the final draft.

**Other agent-reversibility taxonomies (2026 preprints and posts; seen only through search summaries, not read in full)**
- A GUI-agent paper uses three tiers: reversible, compensatable and irreversible. A compensatable action has lasting external effects that a follow-up action can offset, for example a cancellation message after a wrong notification — [arXiv 2610.20100](https://arxiv.org/pdf/2610.20100) (search summary)
- A streaming-agent theory assigns each action a class by its effect on world state. Its irreversible class covers cases with no compensation or a prohibitive compensation cost. It borrows the idea from sagas — [arXiv 2604.23283](https://arxiv.org/pdf/2604.23283) (search summary)
- A financial-services paper grades twelve action classes, from A1 (read, no side effects) to A12 (delegate and spawn, which amplifies effects) — [arXiv 2610.04123](https://arxiv.org/pdf/2610.04123) (search summary)
- A supervision paper notes that reverting a local file does not retract a release. It says undo should be described at the level of consequence, not of command execution — [arXiv 2609.29547](https://arxiv.org/pdf/2609.29547) (search summary)
- A practitioner post says the undo "is real but not free, and crucially it is itself an action that can fail". It argues for a reversibility tier in each tool's contract, because the tool schema does not show it — [tianpan.co](https://tianpan.co/blog/2026/05/17/undo-button-your-agent-assumes-exists) (search summary)
- UndoBench separates task competence from recovery capability in tool-using agents — [arXiv 2610.05622](https://arxiv.org/pdf/2610.05622) (title only)

**Saga vocabulary (the established precedent)**
- A saga step is compensable, pivot or retriable. The pivot is the go/no-go point. It can be the last compensable step or the first retriable step. Retriable steps must be idempotent — [Microsoft Azure Architecture Center: Saga](https://learn.microsoft.com/en-us/azure/architecture/patterns/saga); [arc42 quality: saga](https://quality.arc42.org/approaches/saga-pattern)
- Sagas lack isolation. The countermeasures are semantic locks (an application-level "update in progress" flag), commutative updates and pessimistic re-reads — [Microsoft Saga](https://learn.microsoft.com/en-us/azure/architecture/patterns/saga); [arc42](https://quality.arc42.org/approaches/saga-pattern); [AWS Prescriptive Guidance: saga choreography](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/saga-choreography.html)
- These countermeasures reduce the exposure but do not remove it — [Tacnode glossary](https://tacnode.io/glossary/saga-pattern) (secondary)

**Residue kinds with vendor evidence**
- *Observation, chat:* Slack says "Deleting a message is permanent", and its help page says nothing about notifications already delivered — [Slack help](https://slack.com/help/articles/202395258-Edit-or-delete-messages). A secondary guide warns that recipients may already have seen the message before it is removed — [Zapier](https://zapier.com/fr/blog/how-to-delete-slack-messages) (search summary)
- *Observation, email:* after the Gmail Undo Send window, "the message is actually delivered and can't be taken back" — [Google blog](https://blog.google/products/gmail/how-to-unsend-email-gmail/) (search summary)
- *Observation, admission chains:* Kubernetes webhooks with side effects "MUST implement a reconciliation system". A later admission step may reject the request, so an external action can outlive a request that never persisted — [Red Hat mirror of the K8s webhook API](https://docs.redhat.com/en/documentation/red_hat_build_of_microshift/4.17/html/api_reference/webhook-apis-1) (search summary)
- *Side channel, money:* Stripe does not return the processing, Connect or currency-conversion fees of the original charge when a payment is refunded. Some pricing (IC+, bank transfers) adds fees on the refund itself — [Stripe support: fees for refunded payments](https://support.stripe.com/questions/understanding-fees-for-refunded-payments)
- *Compensation failure, money:* if the available balance does not cover a refund, Stripe holds the card refund as pending until it does — [Stripe refunds docs](https://docs.stripe.com/refunds?locale=en-GB) (search summary)
- *Compensation failure, permissions:* restoring an S3 object by removing its delete marker needs `s3:DeleteObjectVersion`. Reading an old version needs `s3:GetObjectVersion`. An undo can fail if the principal holds the write permission but not these — [AWS: managing delete markers](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ManagingDelMarkers.html) (search summary)
- *Duplicate effects:* an outbox relay can publish a message more than once, so consumers must be idempotent — [microservices.io: transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html)

### Inferences
- **Proposed residue taxonomy**, built from the R1 conditions above. Each kind is the failure of one condition:
  1. **Observation residue** breaks "unobserved". A human read it, a push or email notification or preview fired, a webhook or event consumer acted, or a cache, search index, replica, backup or log copied it. The write-back restores the source, not the copies. Information disclosure is the extreme case and maps to R4 by definition.
  2. **Interleaving residue** breaks "the prior state is still the right target". A concurrent writer changed the object after the action, so restoring the captured bytes is a lost update. The paper's 4/4 file result and the git tip result show this. A changed version that ends back at the original value (ABA) can also fool a value-equality check.
  3. **Capture residue** breaks "recorded in full". The snapshot misses metadata such as mode, owner, xattrs, mtime, inode identity, hard-link sharing, git merge state or `sqlite_sequence`. The restored object is equal in content but not in identity.
  4. **Capability residue** breaks "writable by the principal". Permissions changed, a token expired, the object was deleted, a quota was hit, the balance is short, or a retention window closed. The undo itself fails.
  5. **Side-channel residue** is not in the target object at all. Fees, rate-limit and quota consumption, billing events, audit-trail entries, sequence and auto-increment gaps, and reputation or deliverability signals remain. These are "accepted equivalent state at a bounded cost", which is the R2 definition.
- The user's class 1 roughly equals R1, class 2 equals R2 or R3, and class 3 equals R4. The useful refinement: class 2 splits into *bounded, known* residue (R2: a fee, a log line) and *unbounded or human-dependent* residue (R3: a permission change, an external reader).
- The class is not a property of the tool. It is a property of (tool, arguments, capture taken, time elapsed, observers). The paper's argument-sensitive rules and capture-confirmed overrides already model this.

### Gaps
- No vendor standard or ISO-style taxonomy of "residue" was found. The term is not established in the literature found here.
- The full text of the other 2026 agent-taxonomy preprints was not read. The summaries above come from search snippets only.
- No source was found on whether deleting a Slack message recalls a mobile push notification already delivered. This needs a device test. Microsoft Teams delete semantics were not researched.

## Delay and staging patterns (move class 3 toward 2 or 1 by delaying or holding the effect)

### Takeaway
Most "undo" features for irreversible actions are delays. They hold the effect in a staging state the caller still controls, and they commit at a deadline: Gmail Undo Send at up to 30 s, Slack unsend at 15 s, Stripe card holds for days, cloud soft delete for days to weeks. Inside the window the action is class 1. After the deadline it reverts to its true class. The outbox pattern does something different. It makes the *decision* atomic with local state, so a rolled-back local transaction never emits the external effect.

### Cited Findings
**Send delays**
- Gmail Undo Send has a cancellation period of 5, 10, 20 or 30 s, set in web settings. The default is 5 s — [Gmail help: Send or unsend](https://support.google.com/mail/answer/2645922?hl=en); [Google blog](https://blog.google/products/gmail/how-to-unsend-email-gmail/)
- Sources disagree on the mobile window: some say 5 s, others 5 to 10 s — search summary of [MacRumors](https://www.macrumors.com/how-to/undo-send-email-gmail) and [9to5Google](https://9to5google.com/2022/09/28/how-to-unsend-emails-gmail/)
- Slack "unsend" works only within 15 s of sending, only on desktop, only while you stay in the conversation with an empty message input. On mobile you can only edit or delete — [Slack help](https://slack.com/help/articles/202395258-Edit-or-delete-messages)
- Slack's `chat.deleteScheduledMessage` cannot delete a scheduled message that is already posted or will post within 60 s. It returns `invalid_scheduled_message_id`. So a scheduled send has a cancel window that closes 60 s before the send time — [Slack API: chat.deleteScheduledMessage](https://docs.slack.dev/reference/methods/chat.deleteScheduledMessage) (search summary)
- Slack workspace owners can restrict who can delete or edit messages. Owners and admins can delete members' messages in channels they belong to — [Slack help](https://slack.com/help/articles/202395258-Edit-or-delete-messages). So the ability to undo depends on workspace policy (capability residue).

**Reservations, holds, TCC (payments)**
- Stripe separates authorization from capture with `capture_method: manual` on a PaymentIntent — [Stripe: place a hold](https://docs.stripe.com/payments/place-a-hold-on-a-payment-method)
- Online card hold windows: Visa 5 days for merchant-initiated transactions (cut from 7 on 14 Apr 2024), Mastercard, Amex and Discover 7 days. In-person Terminal holds were typically 2 days, and Visa in-person is now 5 days — [Stripe: place a hold](https://docs.stripe.com/payments/place-a-hold-on-a-payment-method)
- Extended authorization allows capture up to 30 days after authorization, set with `request_extended_authorization: if_available`. Japan-based accounts can hold JPY transactions for up to 30 days — [Stripe: extended authorization](https://docs.stripe.com/payments/extended-authorization)
- Other methods: Cash App Pay must capture within 7 days. PayPal holds for 10 days, and Stripe tries to extend that to 20 — [Stripe: place a hold](https://docs.stripe.com/payments/place-a-hold-on-a-payment-method) (search summary)
- Refund as compensation leaves residue: the original fees are not returned, and refunds may carry their own fees — [Stripe support](https://support.stripe.com/questions/understanding-fees-for-refunded-payments)

**Transactional outbox**
- The problem is the dual write. A message sent mid-transaction may precede a rollback. A message sent after commit may be lost if the process crashes. 2PC is rejected because the database or broker may not support it, and it couples the service to both — [microservices.io](https://microservices.io/patterns/data/transactional-outbox.html)
- The fix: write the message to an outbox table in the same transaction, and let a relay publish it. "Messages are guaranteed to be sent if and only if the database transaction commits." Order is preserved. The relay may publish twice, so the consumer must be idempotent, for example by tracking processed message IDs. The relay can be a transaction-log tailer or a polling publisher — [microservices.io](https://microservices.io/patterns/data/transactional-outbox.html)

**Soft delete and retention windows**
- GCS soft delete is on by default for new buckets with 7-day retention, settable from 7 to 90 days, or 0 to disable. Incompatible products such as Rapid Bucket zonal buckets are excluded. A changed duration applies only to objects deleted after the change. If hard deletes are paused, soft-deleted objects are kept indefinitely — [GCS soft delete](https://docs.cloud.google.com/storage/docs/soft-delete); [use soft delete](https://docs.cloud.google.com/storage/docs/use-soft-delete?hl=en); [tags for default retention](https://docs.cloud.google.com/storage/docs/use-tags-for-soft-delete)
- On an S3 bucket with versioning, a DELETE with no version ID does not delete data. It adds a delete marker. Removing the marker restores the prior version. Deleting a specific version (including a marker) is permanent and needs its version ID — [AWS: managing delete markers](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ManagingDelMarkers.html); [How S3 Versioning works](https://docs.aws.amazon.com/AmazonS3/latest/userguide/versioning-workflows.html); [AWS re:Post: S3 undelete](https://aws.amazon.com/premiumsupport/knowledge-center/s3-undelete-configuration/)
- CloudFormation `DeletionPolicy: Retain` keeps the physical resource when the stack is deleted, though CloudFormation stops tracking it. `Snapshot` takes a snapshot before deletion, and you then manage the snapshot in the service, not in CloudFormation. With no policy set, resources are deleted, except `AWS::RDS::DBCluster`, which defaults to Snapshot. Stack termination protection is off by default — [CloudFormation DeletionPolicy](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-attribute-deletionpolicy.html); [AWS DevOps blog](https://aws.amazon.com/blogs/devops/delete-your-stacks-but-keep-your-data/); [AWS Cloud Ops blog: guardrails](https://aws.amazon.com/blogs/mt/aws-cloudformation-guardrails-protecting-your-stacks-and-ensuring-safer-updates)

### Inferences
- **Effect of each pattern on class:**
  - *Send delay or scheduled send* (Gmail, Slack scheduled): class 3 becomes class 1 inside the window and returns to class 3 after it. Cancel must win a race against the deadline, as Slack's 60 s cutoff shows. An agent harness can build this itself: write the intent durably, hold it for N seconds or until approval, then dispatch.
  - *Authorize then capture* (TCC "Try"): payment goes from class 3 to class 1 (cancel the hold) until capture or expiry. After capture, refund is class 2 with fee residue. Hold expiry means a durable workflow needs a timer for it.
  - *Outbox:* this does not make the external effect reversible. It ties "will the effect happen" to the local transaction, so a local rollback leaves no external residue. It also needs idempotent consumers because of at-least-once delivery. For autumn-harvest this matches the existing `harvest_external_outbox_pending` projection (see CLAUDE.md). Combining the outbox with a delayed relay gives a "send delay" for free.
  - *Soft delete or versioning:* a destructive delete goes from class 3 to class 1 for the retention window. The cost is that the delete becomes a hidden copy and a retention liability. Note that soft delete protects the *data*, not observers. A soft-deleted object that was already read or indexed still has observation residue.
  - *DeletionPolicy Retain/Snapshot:* this turns an infrastructure destroy from class 3 into class 2, since restoring from a snapshot gives a new resource identity and the snapshot sits outside the stack.
- **Two-phase commit** is the strongest form of staging, but it needs every participant to support a prepared state. That is why the outbox page rejects it. External SaaS APIs (email, chat) almost never offer a prepare phase, so the only option is a delay in front of them.

### Gaps
- Not fetched this session: Azure Blob soft delete windows, S3 Object Lock (WORM) modes, Google Drive trash retention (commonly 30 days), Teams message delete and notification behavior, database PITR windows (for example RDS and Cloud SQL) and SQL:2011 temporal tables. Verify these against vendor docs before citing.
- No primary source states that Slack or Gmail recall notifications or previews already shown.

## Dry-run and plan-then-apply (move the decision before the effect)

### Takeaway
Dry-run tools do not reduce the residue of the action. They shift human or automated judgment before the commit, so fewer class 2 or 3 actions run by mistake. Each tool has a known hole: Kubernetes webhooks can have real side effects, Terraform `prevent_destroy` does not cover a removed resource block, and Ansible skips modules without check-mode support instead of simulating them.

### Cited Findings
- Kubernetes admission webhooks declare `sideEffects`. `None` means no side effects. `NoneOnDryRun` means possible side effects, suppressed when the request has the dry-run attribute. `Some` and `Unknown` mean possible side effects, and dry-run requests that match such a webhook are auto-rejected — [Kubernetes ValidatingWebhookConfiguration v1 reference](https://kubernetes.io/docs/reference/kubernetes-api/admissionregistration/validating-webhook-configuration-v1/); [Red Hat mirror](https://docs.redhat.com/en/documentation/openshift_container_platform/4.15/html/extension_apis/mutatingwebhookconfiguration-admissionregistration-k8s-io-v1) (search summaries)
- Webhooks with side effects must reconcile, because a later admission step can reject the request — [Red Hat mirror](https://docs.redhat.com/en/documentation/red_hat_build_of_microshift/4.17/html/api_reference/webhook-apis-1) (search summary). A 2026 secondary post says `sideEffects` is not a transaction that rolls back arbitrary calls made by the webhook — [OneUptime blog](https://oneuptime.com/blog/post/2026-11-20-mutating-webhook-server-dry-run-sideeffects/view) (secondary)
- Terraform `prevent_destroy = true` rejects any plan that would destroy the object. It also blocks `terraform destroy`, and it accepts only literal values. It "doesn't prevent Terraform from destroying a resource if you remove its configuration" — [Terraform lifecycle reference](https://developer.hashicorp.com/terraform/language/meta-arguments/lifecycle); [HashiCorp tutorial](https://developer.hashicorp.com/terraform/tutorials/state/resource-lifecycle)
- A November 2026 article recommends pairing `prevent_destroy` with provider-level deletion protection, such as AWS `deletion_protection`, to close that gap — [encore.dev](https://encore.dev/articles/terraform-prevent-destroy) (commentary)
- Ansible check mode makes no changes on remote systems. Modules that support it report the changes they would make. Modules that do not support it "report nothing and do nothing". `check_mode: false` forces a task to run for real even under `--check` — [Ansible docs: check mode and diff mode](https://docs.ansible.com/projects/ansible/latest/playbook_guide/playbooks_checkmode.html)
- Not all modules document whether they support check mode, so testing or reading the module source is the practical route — [DEV Community (XLAB)](https://dev.to/xlab_steampunk/why-and-how-to-check-if-an-ansible-module-supports-checkmode-1ngo) (secondary)

### Inferences
- **Effect of dry-run on class:** it does not change the class. It inserts an R0 preview before an R1 to R4 commit and lowers the *probability* of an unwanted commit. A dry run is only as honest as the least honest component in its path. A webhook marked `NoneOnDryRun`, or an Ansible task with `check_mode: false`, can cause real residue during a "dry run".
- For an agent harness: show the plan diff as an R0 tool, then apply it as a separate call that has its own class. Treat a plan as stale if the target changed between plan and apply (the Terraform model of a saved plan plus state lock).
- SQL rehearsal: `BEGIN; ...; ROLLBACK;` previews a DML change inside the database. It does not undo triggers, NOTIFY, sequence advances or foreign data wrapper calls. Note also that `EXPLAIN ANALYZE` *executes* the statement. (General knowledge, not verified this session.)

### Gaps
- The kubernetes.io page on dynamic admission control (`dryRun` query parameter semantics) was not fetched directly. The wording above comes from the API reference and Red Hat mirrors.
- Terraform's list of resources whose destroy is unrecoverable is provider-specific. No consolidated source was found.
- No primary source was fetched for PostgreSQL rollback limits (sequences are non-transactional; `EXPLAIN ANALYZE` executes).

## Filesystem undo: git, snapshots, overlays, backup-before-write

### Takeaway
The only measured evidence this session comes from the reversibility paper. Whole-file restore erased a concurrent edit in 4/4 cases, git soft reset lost merge state, and git reset dropped a later contributor commit. Guarded restore (only if unchanged, or a tip check) and three-way merge avoided both losses. An unversioned overwrite is class 2 because the restore target can be stale and the capture can be incomplete. Versioning alone does not fix it.

### Cited Findings
- Whole-file snapshot restore erased a later non-overlapping edit in 4/4 cases. An "unchanged-only" guard deferred and kept it. A three-way merge kept it, and deferred when the edits overlapped — [arXiv 2611.22075 HTML, §6.5](https://arxiv.org/html/2611.22075)
- An undo of `git_commit` by soft reset during a pending merge lost `MERGE_HEAD`, `MERGE_MSG` and `MERGE_MODE` in 2/2. A plain reset after a contributor's later commit removed that commit from the tip, and a tip guard deferred instead — [arXiv 2611.22075 HTML, §6.6](https://arxiv.org/html/2611.22075)
- Browser tab-close recovery depends on the browser and the editor type. A first-edit checkpoint does not restore the final draft — [arXiv 2611.22075 HTML, §6.7](https://arxiv.org/html/2611.22075)

### Inferences
(General systems knowledge. Not re-verified against fetched docs this session, so verify before quoting as fact.)
- **git tracked vs untracked vs ignored:** an edit to a tracked file that is committed or staged can be restored from the object store. An overwrite of an *untracked* or *ignored* file has no copy in git, and `git clean` and `git checkout -- <path>` destroy uncommitted work with no reflog entry. A harness that wants class 1 must snapshot first: write a blob with `git hash-object -w`, use `git stash create`, or work in a separate `git worktree`. That needs care for ignored files and merge state (see the paper's MERGE_HEAD result).
- **Copy-on-write snapshots** (ZFS, btrfs subvolume snapshots, APFS snapshots) give a cheap, consistent, point-in-time capture of a whole tree. They make a restore *possible*, but restoring the whole snapshot is the "whole-file restore" problem at tree scale. It erases every concurrent change. Per-file extraction plus a guard is safer.
- **overlayfs:** run the agent with the real tree as a read-only lower layer and writes going to a scratch upper layer. Then "undo" means discarding the upper layer, and "commit" means a reviewed merge of the upper layer into the lower. This turns every in-sandbox write into class 1 until promotion, and only the promotion step carries a class.
- **Why an unversioned overwrite carries residue:** concurrent writers (lost update). mtime changes that trigger build tools, file watchers and sync clients, which have already fired and acted. Mode, owner, ACL and xattr changes that a byte-only capture misses. Hard links: writing through one path changes every link, but a write-temp-then-rename "safe write" breaks the link and gives a new inode, so the restored file is not the same object. Open file descriptors and mmaps that point at the old inode.
- **Backup-before-overwrite** moves the capture condition from "maybe" to "confirmed". That is exactly the paper's "capture must be confirmed before the call" rule. It does not solve interleaving or observation residue.

### Gaps
- No vendor or kernel documentation for ZFS, btrfs, APFS or overlayfs was fetched this session, and no CoW snapshot paper was retrieved.
- No measured data was found on how often file watchers or sync clients (Dropbox, iCloud, IDE indexers) leave residue after a revert.

## Conditional undo: CAS, ETags, If-Match (turn silent residue into a detected conflict)

### Takeaway
Making the undo conditional on "the object is still in the state I left it in" is the main technique for interleaving residue. A lost update becomes an explicit conflict (HTTP 412, a 0-row `UPDATE`, a deferred git reset), which the workflow can escalate. S3 has supported `If-Match` on writes since November 2024. The reversibility paper measured that guarded undo keeps later work that naive undo destroys.

### Cited Findings
- S3 conditional writes: `If-Match` makes S3 compare the supplied ETag with the current one, and the write fails on a mismatch. When several conditional writes race, the first wins and the rest get 412 Precondition Failed. A 409 Conflict can also occur under concurrency and can be retried. `If-Match` needs both `s3:PutObject` and `s3:GetObject` — [AWS S3: conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)
- Conditional writes were announced in November 2024, at no extra charge, in all regions — [AWS What's New, Nov 2024](https://aws.amazon.com/about-aws/whats-new/2024/11/amazon-s3-functionality-conditional-writes)
- AWS describes building multi-writer applications on S3 with these native controls — [AWS Storage Blog](https://aws.amazon.com/blogs/storage/building-multi-writer-applications-on-amazon-s3-using-native-controls). Cloudflare R2 implements S3 conditional operations — [Cloudflare R2 docs](https://developers.cloudflare.com/r2/api/s3/conditional-operations/)
- Measured: an "unchanged-only" guard deferred the file undo and kept the later edit. The git tip guard deferred and kept the later commit. A SQLite reverse `UPDATE` keyed on the changed value matched zero rows and kept the later value — [arXiv 2611.22075 HTML](https://arxiv.org/html/2611.22075)
- autumn-harvest already uses this shape internally. The codec-rotation sweep writes with a compare-and-swap on the row's previous bytes, so it always loses to an erasure, and a lost CAS counts as unresolved — repository `CLAUDE.md` ("Codec key re-encryption", issue #948).

### Inferences
- **Effect on class:** CAS does not lower the class. It changes the *failure mode* of class 2 from silent data loss into a visible conflict. The undo then has three outcomes: restored, already restored or no-op, and conflict needing a merge or a human. The right compare token is a version or ETag, not a value, because value-equality is open to ABA.
- **Capture contract for agent writes:** record (target, prior bytes or reverse op, post-action version token). The undo runs only if the current version equals the post-action token. Otherwise try a three-way merge (base = prior, ours = post-action, theirs = current) and defer on overlap. This is what the paper measured as safe.
- For local files there is no atomic If-Match. The closest equivalents are comparing (inode, size, mtime, content hash) just before a rename-into-place, or holding an advisory lock. A small TOCTOU window remains.

### Gaps
- No fetched source covered HTTP `If-Match` semantics in RFC 9110, GCS `ifGenerationMatch`, or Azure Blob ETag conditions. These are well known but were not verified this session.

## How systems tell a caller whether an operation is reversible

### Takeaway
Reversibility is rarely machine-readable. It shows up as (1) declarative protection attributes on resources (CloudFormation `DeletionPolicy`, Terraform `prevent_destroy`, Azure locks, GCS soft-delete policy), (2) dry-run capability flags (Kubernetes `sideEffects`, Ansible check-mode support), and (3) prose such as "permanent" or "cannot be undone" in UI and help text (Slack). No common API-level "reversible: true" field was found. The 2026 agent-tool registry in arXiv 2611.22075 is an attempt to declare it externally.

### Cited Findings
- CloudFormation `DeletionPolicy` (Delete, Retain, Snapshot) and stack termination protection — [CloudFormation DeletionPolicy](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-attribute-deletionpolicy.html); [AWS Cloud Ops blog](https://aws.amazon.com/blogs/mt/aws-cloudformation-guardrails-protecting-your-stacks-and-ensuring-safer-updates); CDK enum [CfnDeletionPolicy](https://docs.aws.amazon.com/cdk/api/v2/docs/aws-cdk-lib.CfnDeletionPolicy.html)
- Azure resource locks: `CanNotDelete` (portal "Delete") allows read and modify but not delete. `ReadOnly` allows read only. Locks apply at subscription, resource group or resource scope, and a group lock covers resources created later — [Azure: lock resources](https://learn.microsoft.com/en-us/azure/azure-resource-manager/management/lock-resources); [ARM template: Microsoft.Authorization/locks](https://learn.microsoft.com/en-us/azure/templates/microsoft.authorization/locks)
- Terraform `prevent_destroy` — [Terraform lifecycle](https://developer.hashicorp.com/terraform/language/meta-arguments/lifecycle)
- GCS bucket soft-delete policy (retention seconds, 0 disables) as a queryable bucket property — [GCS soft delete](https://docs.cloud.google.com/storage/docs/soft-delete)
- Kubernetes webhook `sideEffects` enum (None, NoneOnDryRun, Some, Unknown) — [Kubernetes API reference](https://kubernetes.io/docs/reference/kubernetes-api/admissionregistration/validating-webhook-configuration-v1/)
- Slack states in help text that "Deleting a message is permanent" — [Slack help](https://slack.com/help/articles/202395258-Edit-or-delete-messages)
- A practitioner post argues that the reversibility difference "is not visible in the tool schema" and belongs in the tool contract — [tianpan.co](https://tianpan.co/blog/2026/05/17/undo-button-your-agent-assumes-exists) (search summary)
- The reversibility-classes paper's hook asks for approval on R2 to R4 and defaults unknown tools to R4 — [arXiv 2611.22075 HTML](https://arxiv.org/html/2611.22075)

### Inferences
- Two different questions need two different signals: "*can* this be undone?" (the class of the operation) and "is this resource *protected* from irreversible operations?" (locks and deletion policies). Protection attributes are guards. They push an irreversible operation to fail early instead of making it reversible.
- MCP tool annotations (for example a destructive hint) fit the "read-only hints map to R0" default in the paper. The paper treats such hints as untrusted unless backed by a trusted mapping. (MCP annotation semantics were not verified this session.)
- Design implication for autumn-harvest: put `{class, capture_spec, undo_op, guard_token, window}` on each agent tool. Default unknown tools to class 3. Let a confirmed capture lower the class per call and record the capture reference in history, mirroring the paper's audit rule.

### Gaps
- No fetched source covered GitHub's "This action cannot be undone" confirmations, the Google API `undelete` methods (for example Google Workspace Admin user undelete within its window), or GCP project deletion recovery windows. These are good candidates for a follow-up check.
- No API standard was found that exposes reversibility as a field across vendors.

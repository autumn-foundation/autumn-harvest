## Agent: demote an imported MCP pair whose definition drifts (issue #3057)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
section 5.1 of `docs/design/DESIGN-2972-4-mcp.md`.

**The recheck.** A server can change a definition after the operator
pinned it. The adapter `McpTool` now checks both pins again at each first
list and after each `notifications/tools/list_changed`.

- `McpTool::new` checks the pins of the listing that builds it. A restart
  builds the adapter again, so its first listing checks both digests, even
  when the server changed a definition with no notification.
- `ListChanges::session_started` counts a new session of the server as a
  change. A transport calls it, so the first listing of each session
  checks the pins again.
- After a notification the definitions are unknown, so the pair reads as
  `(External, Irreversible)` with no flag until the recheck.
  `McpTool::refresh` lists again and checks the pins. `McpTool::recheck`
  checks them against a listing. The tool-call activity checks a stale
  pair again before it reads the class of an opted-in call, and the send
  checks it again. So a notification for another tool raises no class.

**The demotion.** A diff demotes the pair until a new pin.

- `Demotions::demote` is the one call that demotes a pair. `McpTool::demote`
  calls it with the entry of the adapter. A demotion is keyed by the
  identity of the entry: server, tool and entry digest.
- A demoted pair reads as top on each path that reads its entry: the
  class, the `idempotent`, `retriable` and `reconciles` flags, and the
  trusted R basis. `McpTool::demotion` and `McpTool::pin_error` say why.
- A drift of the inverse demotes the pair too, and so does a forward or an
  inverse that the server no longer lists (`PinError::ForwardMissing`,
  `PinError::InverseMissing`).
- No listing lifts a demotion, a revert to the pinned definition included.
  An entry that pins the new definition has a new entry digest, so it
  applies. The old entry stays demoted.
- Each `McpImportClient` holds its demoted pairs, and its clones share
  them. `McpImportClient::with_demotions` shares one set between clients.
  No database table holds them (O26), so a restart forgets a demotion and
  checks both digests again.

**Determinism.** No `WorkflowEvent` variant, migration, patch id or SQL is
new. No stored shape changes. Only an activity reads the class of an
imported tool. A run that registers no imported tool records the same
bytes.

**Tests.** `mcp_import/tests.rs` covers the drift against `FakeServer`,
starting with `a_changed_definition_demotes_its_pair`. It also covers an
unrelated change, the drift or loss of the inverse and the loss of the
forward, a restart and a new session, a demotion that holds until a new
pin, the one call, and the recheck before a send.

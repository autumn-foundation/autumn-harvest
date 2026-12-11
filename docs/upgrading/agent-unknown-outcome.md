# Upgrading: agent tool calls with an unknown outcome

Phase 2 of issue #2972 lets the harness tell a tool call that changed
nothing from one whose outcome is unknown.
[`DESIGN-2972-2-unknown-outcome.md`](../design/DESIGN-2972-2-unknown-outcome.md)
holds the design. Each change of the phase that an app can see has its own
section here.

---

## 1. `ErrorKind::Refused` — API ADDITION

**What changed.** `ErrorKind` has a new value, `Refused` (`refused` in
serde). It means that the tool checked its input before it acted, and
changed nothing. It is not retryable. `AgentError::refused(message)` builds
one (issue #3012).

The built-in tools return it for an argument error:

| Tool | Refused errors |
|---|---|
| `memory` | An input that does not decode, an empty entry, an unknown block, an `old` text with no unique match, and an edit that does not fit. |
| The swarm tools | A call with no session or no workspace, and a missing input field. `SwarmError::Invalid`, `NoMain` and `NoItem` convert to it. |
| `run_code` | An input that does not decode. |
| `load_skill` and the workflow-run tools | A call of `execute`, which the harness never makes. |

`memory::apply_op` and `memory::apply_labelled_op` return it too, so an app
memory store that calls them returns it as well.

These stay `ErrorKind::Tool`:

- a workspace over its cap after the tool ran, which the model reads;
- a sandbox policy denial, `SandboxError::Denied`;
- `SwarmError::Contended`, `Workspace` and `Backend`;
- a memory store that cannot keep flow labels.

**Who is affected.** Code that matches `ErrorKind::Tool` on an error of a
built-in tool, of `apply_op` or of a swarm call. Match `Refused` as well.
`ErrorKind` is `#[non_exhaustive]`, so a `match` on it already has a
wildcard arm and still compiles.

**Stored errors.** A memory store keeps the error of a failed edit with its
key, so a retry fails the same way. A store row now holds the kind
`refused`. A build before this change reads a kind that it does not know
as `tool`. So during a rolling deploy an older worker reads a refused edit
as a `Tool` error. The message is the same.

**What the model reads.** The text of each error is the same. The model
reads the message, not the kind, so no recorded byte of a tool result
changes.

**What to do.** In your own tools, return `AgentError::refused` for an
input that the tool refuses before it acts. Return `ErrorKind::Tool` from a
call that may have acted. A later step of the phase reads a `Refused` error
of a built-in tool as a call that changed nothing.

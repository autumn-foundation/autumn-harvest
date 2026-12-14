## Agent: the operator manifest of imported MCP tools (issue #3054)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
sections 3, 5.1 and 6 of `docs/design/DESIGN-2972-4-mcp.md`.

**The manifest.** The new module `autumn_harvest_agent::mcp_import` holds
`Manifest`, keyed `(server, tool)`. It comes from operator config
(`Manifest::from_json`) or operator code (`Manifest::load` over a
`ManifestConfig`). No database table holds it (O26). An `EntryConfig`
holds the overrides of section 5.1: the scope and class, the flags
`idempotent`, `reconciles`, `retriable` and `trusts_refusal`, the key and
precondition params that the harness fills, and an optional
`InverseConfig` with the source of each target param. Each config type
refuses an unknown key, so a typo never becomes a grant.

**Refusals at load.** `Manifest::load` refuses the whole manifest on the
first bad entry, with a typed `Refusal`:

- a target param from a constant, from model text (`$.text`, `$.content`
  and the other `MODEL_TEXT_ROOTS`) or from any root other than `$.args`,
  `$.key` and `$.result` (R28);
- a free param: a `null` or empty source;
- a `$.result` target with no `requires_key_readback`, or with a readback
  but no forward key param;
- a `$.key` target when the forward sends no key;
- an inverse scope wider than the forward scope;
- a `Clean` grant, because MCP is never `Clean` (O25), and an unknown
  class;
- an empty name, a malformed digest, an inverse with no target param, one
  param named as both key and precondition, and two entries for one pair.

**Pins and digests.** Each entry pins `forward_digest` and
`inverse_digest`, each `sha256:` and the hex SHA-256 of a canonical
definition. `mcp_import::canonical` defines the form: RFC 8785 (JCS), with
keys sorted by UTF-16 code units, no whitespace, minimal string escapes
and ECMAScript number text. The module writes every form itself, so a new
`serde_json` version never moves a pin. `Entry::check_definitions` compares
live definitions with both pins. It also refuses an inverse whose schema
requires a param that no source fills. `Entry::entry_digest` hashes the
canonical text of the whole entry, with each default left out. So a
config that spells out a default pins the same entry, and a change of any
field gives a new digest.

**Determinism.** No `WorkflowEvent` variant, migration, patch id or SQL is
new. Nothing reads the manifest yet. The gate (#3056), drift (#3057),
waiver matching (#3058) and the recorded digest (#3061) consume it. A run
that registers no imported tool records the same bytes.

**Tests.** `mcp_import/tests.rs` covers each refusal, starting with
`the_manifest_refuses_a_constant_or_model_text_target`. It also covers the
lookup by pair, the canonical form against pinned texts and digests
computed with `sha256sum`, and the ECMAScript number text checked against
Node. A property test checks that each double reads back unchanged.

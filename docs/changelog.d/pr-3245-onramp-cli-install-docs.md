## Phase X.Y — Onramp: the docs install the `harvest` CLI, and every documented command parses

**What was wrong.** The guide and the runbooks tell the reader to run
`harvest ...`, but no page said how to install it. A reader with an app from
crates.io got `command not found`. The documented
`--include-dir crates/autumn-harvest-plugin/migrations/harvest` exists only in
a clone of this repository. Four documented commands named a subcommand or a
flag that the CLI does not have. Three of them were in runbooks or alert steps.

**What shipped.** Chapter 10 has an
[install section](../getting-started/10-operations.md#install-the-harvest-cli).
It also says why the CLI and the app must have the same version: the 0.11.0
CLI exits `0` from `harvest migrate status --check` while 13 migrations of
0.12.0 are pending. The rolling deploy order in the upgrade hub names the CLI
of N. The `--include-dir` blocks find the plugin crate with `cargo metadata`.
The four commands are correct.

**Guards.** `doc_commands` in the CLI crate parses each documented `harvest`
command in the README, `docs/` and `examples/`. The `doc-snippets` job runs
it, also on docs-only PRs. `cargo xtask dev clean-room-cli` runs the install,
`harvest new` and the migration blocks from an empty directory. It is a manual
harness, because it needs the released crates.

No runtime code changes. No migration and no new `WorkflowEvent` variant.

# Design records

A design record is the planning document for one issue or one feature. It
states the facts, the options, the decision and the acceptance criteria
before the code lands. Source comments, guides and guard tests cite these
files by path.

## Where a document goes

| Document | Home | Name |
|---|---|---|
| Design record for an issue | `docs/design/` | `DESIGN-<issue>.md` |
| Design record for a feature with no single issue | `docs/design/` | `DESIGN-<slug>.md` |
| Phase record of a design split by phase | `docs/design/` | `DESIGN-<issue>-<n>-<phase-slug>.md`, linked from its hub `DESIGN-<issue>.md` |
| Architecture decision | [`docs/adr/`](../adr/) | `NNNN-<slug>.md` |
| Implementation plan | [`docs/plans/`](../plans/) | `YYYY-MM-DD-<slug>.md` |
| R&D note, spike or preregistration | [`docs/rnd/`](../rnd/) | `YYYY-MM-DD-<slug>.md` |
| Changelog entry | [`docs/changelog.d/`](../changelog.d/README.md) | see its README |

Never write one of these at the repository root.
`cargo xtask audit root-files` ([`xtask/src/audit/root_files.rs`](../../xtask/src/audit/root_files.rs)) fails the `lint` job on a root
file that is not in its allow list.

## Links

Cite a design record by its repository path, for example
`docs/design/DESIGN-1971.md`. A Markdown link from a page in `docs/` is
relative to that page. A link from a design record to another page in
`docs/` starts with `../`.

## ADRs

[The ADR index](../adr/README.md) lists each ADR. An ADR records a
decision, and a design record holds its plan. For example,
[ADR 0016](../adr/0016-agent-refinement.md) records why agent refinement
is offline and operator-governed. `DESIGN-2383.md` holds its plan.
[ADR 0017](../adr/0017-inference-strategies.md) records why inference
strategies are workflows over durable child runs, scored by verifiers.
`DESIGN-2450.md` holds its plan.
[ADR 0023](../adr/0023-write-reversibility.md) records why a tool call
carries a reversibility class. [`DESIGN-2972.md`](DESIGN-2972.md) is the hub
of its plan. The phase records hang off the hub. Each one,
`DESIGN-2972-<n>-<slug>.md`, holds the plan of one phase.

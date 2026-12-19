## Bolt — a resident step sizes its re-park lists once (issue #3166)

A resident resume runs one step per result. Each step parks every
unresolved sibling again. The list of waits and the command buffer grew
one push at a time, and a `WorkflowCommand` is large, so each regrowth
copied every wait. `ResidentWorkflow::step` now sizes its lists to the
count of unresolved awaits, and `begin_resident_cycle` reserves the
command buffer before it pushes the waits. The commands do not change.

New bench `fan_out_drive_profile` (autumn-harvest-sqlite): -30.69% heap
bytes at N=400, -7.35% `Ir` at N=800. The resume is still quadratic, and
issue #3166 tracks that. See `docs/performance-resident-fan-out.md`.

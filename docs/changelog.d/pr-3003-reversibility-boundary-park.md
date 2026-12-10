## Agent: park a pivot-rule Ask with the boundary text under `Enforce` (issue #3003)

Part of epic #2972, phase 1 ("Shadow"). Under `Enforce` the pivot rule
must stop a call at the point of no return, and must tell the person what
an approval costs. A run under `Enforce` now parks that call. Its approval
opens the next unit. The harness still refuses an `Enforce` ceiling until
#3031, so only unit tests run this path. `Shadow` and `Off` do not change.

- **The boundary decision.** The new kernel function `boundary` holds
  exactly where the pivot rule asks: a C or a P call in a `Committed`
  unit, and each shared call in a `Breached` unit. Verus proves it.
- **The park.** Before the workflow acts on a decision, `park` reads the
  unit. A pivot-rule Ask turns an Allow into `RequireApproval`. The
  reason is the boundary text, for example "point of no return:
  approving ends unit 1, and its 2 earlier steps can no longer be
  undone". The text leads the reason of an app Ask, so the 256-byte reason
  cut keeps it. A Deny stays a Deny.
- **The notice.** `gated_call` carries the reason into `ParkedCall` as
  before. `ParkedCall` gains no field, so a recorded notice input from an
  older release decodes and keeps its bytes.
- **The approval.** Any approval, `Edit` included, opens unit `seq + 1`.
  An approval of a Local call is no boundary, so an `Edit` of a Local call
  keeps the unit. With no approval no unit ends: a reject, a timeout or an
  unreadable answer leaves the unit as it was.
- **The count.** A parked pivot-rule Ask counts once in `pivot_asks`, when
  the table and the app layers allow the call. The approval adds no second
  count.

No new `WorkflowEvent` variant, no new writer of `harvest_events`, no
migration and no SQL. The text comes from the unit state, which the
workflow rebuilds from recorded values on replay.

Tests: kernel and unit-state tests check the boundary decision over every
phase and role, the boundary text and the park of an app Ask and a Deny.
Workflow unit tests park a second pivot, open the next unit on its
approval, and keep the unit on an `Edit` of a Local call. A delivery test
decodes an old `ParkedCall`.

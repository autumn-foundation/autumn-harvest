## Fix: a Vantage trigger-now honours the concurrency policy (issue #2969)

A "Trigger now" in the Vantage schedules page started a run with no
per-key concurrency limit. The API trigger-now of the same schedule
resolved the limit. Commit `ea6c173c` added that resolution to the API
route only, and the UI path never got it.

`execute_schedule_trigger_ui` now resolves the policy through
`HandlerRegistry::concurrency_policy`, as the API trigger-now does. The run
takes the key from the schedule input, the declared limit and
`on_conflict`. An operator override of the limit wins (issue #2407).

No migration. No new `WorkflowEvent` variant. Test:
`ui_trigger_now_takes_the_concurrency_policy_and_its_override` in
`crates/autumn-harvest-plugin/tests/ui_integration.rs`.

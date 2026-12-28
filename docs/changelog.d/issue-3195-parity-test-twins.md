## Parity tests for both backends, and two fixes they found (issue #3195)

New Postgres tests mirror SQLite tests that had no Postgres twin: queue
routing from a webhook and a connector binding, cost hold timing,
retention batches inside a tenant pass, dead-letter redrive, 13 soft SLA
cases, schedule retry policy, queue, calendar skip and execution timeout,
the schedule preview and calendar routes, and the gates, workers and
update pages of Vantage. The shared conformance scenario for a mutex
acquire beside a timer now also checks the Postgres refusal. New SQLite
tests check a raise pass over a batch boundary and that each run list page
reads every slot file. The queue parity tests replay each finished run on
the core `WorkflowReplayer`.

The tests found two bugs:

- On Postgres, a calendar gave its exclusion dates in storage order.
  `load_exclusions_for_calendar` and `load_exclusions_for_calendars` now
  sort them, as SQLite does. `GET /harvest/calendars/{name}` shows them in
  order.
- In Vantage, a lift form for a gate that was gone or already lifted sent
  the browser to `/ui/admin/admin/gates`. It now goes back to the gates
  page.

`HarvestPlugin::concurrency_raise_settle_delay` is new. It sets the delay before the
settle passes of a concurrency raise. The default is unchanged. A test uses
a short delay to check that a run that starts late is raised.

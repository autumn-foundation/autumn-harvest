# Stored DAGs

A stored DAG is a DAG in a JSON document. A worker runs it without a new
build. The document wires activities: the order, the inputs, the
conditions, the retries and the gates. An activity is compiled Rust, or one
of the [built-in steps](#built-in-steps) that run SQL and HTTP with no new
code.

A stored DAG and a `#[dag]` function run on the same engine code,
`autumn_harvest::dag::run_unified_dag`. So every DAG feature works in both,
and a run of each replays the same way.

Design record: [`docs/design/DESIGN-3202.md`](design/DESIGN-3202.md).

## Turn it on

Stored DAGs need the `stored-dags` feature of `autumn-harvest`. For the
`SQLite` store, also turn on `stored-dags` in `autumn-harvest-sqlite`.

```toml
autumn-harvest = { version = "0.12", features = ["stored-dags"] }
autumn-harvest-sqlite = { version = "0.12", features = ["stored-dags"] }
```

The feature links Rhai. Rhai adds `Add` impls for `String`, so
`s + &other` with `other: String` stops compiling in your crate. Write
`s + other.as_str()` there. Without the feature, a `when` text on the
builder fails the build with `DagBuildError::InvalidCondition`.

## A document

```json
{
  "harvest_dag": 1,
  "name": "orders_nightly",
  "default_queue": "etl",
  "tasks": [
    {"activity": "fetch_orders", "retry": {"max_attempts": 5, "initial_interval": "2s"}, "timeout": "30s"},
    {"activity": "big_batch_alert", "upstream": ["fetch_orders"], "when": "fetch_orders.items.len() > 1000"},
    {"activity": "order_ids", "input_from": "fetch_orders"},
    {"activity": "enrich_order", "map_over": "order_ids", "map_failure": "collect_all"},
    {"activity": "load_orders", "input_from": "enrich_order", "compensate": "unload_orders"},
    {"signal_gate": {"signal": "approved", "timeout": "4h", "on_timeout": "continue"}, "upstream": ["load_orders"]},
    {"activity": "publish_report", "input_from": {"rows": "load_orders", "by": "approved"}}
  ]
}
```

### Top-level fields

| Field | Meaning |
|---|---|
| `harvest_dag` | The schema version. It must be `1`. |
| `name` | The DAG name. The store keys versions by it. |
| `default_queue` | The queue of each activity node that names no queue. Optional. |
| `tasks` | The nodes, from 1 to 1000. |
| `schedule` | The schedule of `harvest_stored_dag@<name>`. It applies when the version becomes active. Optional. See [A schedule in the document](#a-schedule-in-the-document). |

### Node fields

Each node is an activity node (`activity`), a mapped node (`activity` and
`map_over`) or a gate (`signal_gate`). The node name is the `id`, else the
activity name, or the signal name for a gate. Node names are unique in a
document.

| Field | Meaning |
|---|---|
| `id` | The node name, when it is not the activity name. Two nodes can then run one activity. See [Node ids](#node-ids). |
| `activity` | A registered activity name. |
| `map_over` | The node whose output array this node maps over. The activity runs once for each item. |
| `signal_gate` | `{"signal": "<name>", "timeout": "<duration>", "on_timeout": "fail" \| "continue"}`. The node waits for the signal. |
| `upstream` | The nodes that must end before this node starts. |
| `trigger_rule` | `all_success` (default), `all_done`, `one_success`, `one_failed`, `all_failed` or `manual`. |
| `when` | A condition over the upstream outputs. See [Conditions](#conditions). A false condition skips the node. |
| `with` | A static input with `{{ path }}` references. See [Input templates](#input-templates). It is the whole input, so it cannot go with `input_from` or `map_over`. |
| `input_from` | `"a"` gives the raw output of `a`. `["a", "b"]` gives `{"a": .., "b": ..}`. `{"x": "a"}` gives `{"x": ..}`. Without it, the activity gets the DAG input. Each named node is also an upstream. |
| `retry` | `{"max_attempts", "initial_interval", "backoff_coefficient", "max_interval", "non_retryable_errors", "jitter"}`. `jitter` is `none`, `full` (default), `equal` or `decorrelated`. |
| `timeout` | The start-to-close timeout of one attempt. |
| `queue` | The queue of this activity. |
| `map_failure` | `fail_fast` (default) or `collect_all`. Only on a mapped node. |
| `compensate` | The activity that undoes this node when the DAG fails. |

A duration is a whole number and one unit: `ms`, `s`, `m`, `h` or `d`,
for example `"250ms"` or `"4h"`. An unknown field refuses the document.

A gate takes only `upstream`, `trigger_rule` and `when`.

### Input templates

`with` gives a node a fixed input, with values from the DAG input and from
upstream outputs:

```json
{"id": "close_stale", "activity": "proxy",
 "when": "list_stale.ids.len() > 0",
 "with": {"method": "POST", "path": "/issues/close",
          "body": {"ids": "{{ list_stale.ids }}", "note": "closed after {{ input.days }} days"}}}
```

- `{{ input.a.b }}` reads the DAG input. `{{ <node>.a.b }}` reads the output
  of a node. A number segment reads an array item: `{{ list.items.0 }}`.
- Each node that a template names becomes an upstream of this node.
- A string that is one reference and nothing else takes the value with its
  JSON type. In other text, a string value goes in as it is, `null` or a
  missing value gives no text, and other values give their JSON text.
- A missing field gives `null`. It does not fail the run.
- A template has no functions, filters or loops. Object keys are not
  templates. A node name in a path cannot hold `.`, whitespace or `{`.

### Node ids

Give a node an `id` to run one activity in more than one node:

```json
{"harvest_dag": 1, "name": "sweep", "tasks": [
  {"id": "list_stale", "activity": "proxy"},
  {"id": "close_stale", "activity": "proxy", "input_from": "list_stale",
   "when": "list_stale.len() > 0"}
]}
```

The other fields, `when` and the merged input keys use the `id`. The node
dispatches the activity name `proxy@list_stale`. A worker that serves
`proxy` runs it, with the timeouts, caps and handler of `proxy`. History, the
run graph and retry-from-node show the full name, so each node stays apart.

The `@` mark splits the name, so an activity name and an `id` cannot hold
`@`. A gate has no `id`: its signal name is its node name.

A node shares the concurrency key, the cap overrides and the circuit
breaker of its activity. Four settings still match the whole dispatched name:
a pause, a rate limit, an adaptive limit and a retry budget on `proxy` do not
cover `proxy@list_stale` yet. Set them on the full name of each node.

## Conditions

`when` takes one [Rhai](https://rhai.rs) expression. Harvest pins Rhai to
one exact release (`dag_expr::ENGINE_VERSION`) and locks the engine, so a
recorded decision replays the same way.

- A name is the output of an upstream node. `fetch_orders.items[0].id`
  reads into it. A name that is not an upstream refuses the document. The
  map `upstream` holds every upstream output by name, also for a name that
  is not a Rhai identifier: `upstream["fetch-orders"]`.
- JSON maps to Rhai values: an object is a map, an array is an array,
  `null` is `()`, an integer is an `i64` and a decimal is an `f64`.
- Only an expression compiles. `if a { b } else { c }` is an expression and
  works. A `let`, a loop, a function definition or an `import` refuses the
  document.
- The engine has the core, string, array and map functions, such as
  `x.len()`, `s.contains(t)`, `s.starts_with(t)` and `"key" in map`. It has
  no clock, no math library, no `eval`, no `print` output, no I/O and no
  float `**`.
- An error, a passed cap or a result that is not a bool makes the condition
  false. A missing map field reads as `()`, so test it first with
  `"field" in fetch_orders`.
- Limits: 4096 bytes of text, a depth of 32, and 100,000 operations for each
  evaluation. A new string has at most 64 KiB, and a new array or map has at
  most 10,000 items.
- A new Rhai release that changes a meaning needs a new `harvest_dag`
  schema version. A test checks the pin.

## The upload check

`stored_dag::check_document(text, &catalog)` runs every check before a
store accepts a document:

1. It parses the document and refuses unknown fields.
2. It runs every check of `DagBuilder::build`: cycles, unknown references,
   bad conditions and compensator collisions.
3. It refuses an activity or a compensator that is not in the catalog.
   `ActivityCatalog::from_activity_infos` builds the catalog from the
   activities of a worker.
4. It runs the DAG linter. The warnings are in `CheckedDag::warnings`.

A store takes only a `CheckedDag`. So each stored version passed the check.

## The store

A stored version is immutable, and its key is the SHA-256 hash of its
canonical JSON. Each name has one active pointer. An activation is a
compare-and-swap on the pointer, and each move adds one row to the
activation log. A rollback is one more activation.

| Postgres (`stored_dag::store`) | `SQLite` (`SqliteDagStore`) |
|---|---|
| `publish_dag_definition` | `publish` |
| `activate_dag_definition` | `activate` |
| `active_dag_definition` | `active` |
| `active_dag_definitions` | `active_all` |
| `get_dag_definition` | `get` |
| `list_dag_definitions` | `list` |
| `dag_definition_activations` | `activations` |

`Expected::Any`, `Expected::Empty` and `Expected::Hash(h)` say what the
pointer must be before the move. Of two activations that expect the same
pointer, only one moves it. A Verus proof,
[`formal/verus/src/stored_dag.rs`](../formal/verus/src/stored_dag.rs),
checks the kernel.

## A run

Register `stored_dag::workflow_info()` once on each worker, with the
activities that the documents use. Then start the workflow
`harvest_stored_dag` with a `StoredDagStart`:

```rust,ignore
let row = store.active("orders_nightly")?.expect("an active version");
let input = row.start_input(json!({"day": "2026-12-27"}))?;
let exec = rt.start_workflow(STORED_DAG_WORKFLOW, input)?;
```

The start input holds the whole document and its hash. `WorkflowStarted`
records it, so the history pins the definition:

- A run keeps its version after a new activation. Only new starts change.
- A worker reads no store to run or to replay.
- A changed document with an old hash fails the run before any task.
- A worker keeps the built DAGs of recent runs in memory, up to 128 DAGs and
  1 MiB of documents. So a replay does not build its document again.

## Runs by name and schedules

A run can name a stored DAG instead of pinning a document. Start the
workflow type `harvest_stored_dag@<name>` with only the DAG input. The run
reads the active version of `<name>` first, through the activity
`harvest_stored_dag_resolve`. `ActivityCompleted` records the document, so
the run keeps that version and a replay reads no store.

So a schedule needs no document:

```rust,ignore
use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::stored_dag::stored_dag_workflow_type;

let schedule = WorkflowSchedule::new(
    stored_dag_workflow_type("sweep"),
    Schedule::Cron("0 3 * * *".to_string()),
)
.with_input(json!({"days": 30}));
```

Each fire runs the version that is active at that time. An activation
changes the next fire, with no restart and no schedule change. The REST
route `POST /admin/schedules/workflow` takes the same workflow type.

- Each name is its own workflow type. So it has its own schedule row, its own
  run list, and its own limits and overrides.
- One registered handler, `harvest_stored_dag`, serves every
  `harvest_stored_dag@<name>` type. A new name needs no registration.
- A name with no active version fails its run before any task.
- A pinned start of `harvest_stored_dag@<name>` must pin a document named
  `<name>`.
- The read and the tasks run on the queue of the run, unless the document
  sets `default_queue`.

Register the resolve activity, and put a `StoredDagSource` in the shared
state of the worker:

```rust,no_run
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

use autumn_harvest::stored_dag::{
    PgDagSource, StoredDagSource, resolve_activity_info, workflow_info,
};

# fn wire(pool: autumn_harvest::worker::DbPool) {
let mut state: HashMap<TypeId, Box<dyn Any + Send + Sync>> = HashMap::new();
state.insert(
    TypeId::of::<StoredDagSource>(),
    Box::new(StoredDagSource::new(PgDagSource::new(pool))),
);
let _registry = autumn_harvest::worker::HandlerRegistry::with_state(
    vec![workflow_info()],
    vec![resolve_activity_info()],
    Arc::new(state),
);
# }
```

On `SQLite`, the source is the store: `StoredDagSource::new(store)` for a
`SqliteDagStore`. Put it in `set_shared_state`, and register
`resolve_activity_info()` with `register_activity`.

## Built-in steps

Two generic activities let a document do I/O with no new compiled code.
Turn on `builtin-steps` (or `builtin-http`, which adds the plain HTTP
client) in `autumn-harvest`, and `builtin-steps` in `autumn-harvest-sqlite`
for the `SQLite` target.

| Activity | Does |
|---|---|
| `harvest_sql` | Runs one statement on a database that the worker names. |
| `harvest_http` | Sends one request to an endpoint that the worker names. |

The worker owns each connection string, base URL and credential. A
document names a database or an endpoint, and it gives the rest in `with:`.
So a person who can publish a document cannot reach a new host or read a
secret.

```rust,no_run
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

use autumn_harvest::builtin_steps::{self, BuiltinSteps, PostgresTarget};

let steps = BuiltinSteps::new()
    .sql("warehouse", PostgresTarget::new("postgres://reader@db/warehouse"));
let mut state: HashMap<TypeId, Box<dyn Any + Send + Sync>> = HashMap::new();
state.insert(TypeId::of::<BuiltinSteps>(), Box::new(steps));
let _registry = autumn_harvest::worker::HandlerRegistry::with_state(
    vec![autumn_harvest::stored_dag::workflow_info()],
    builtin_steps::activities(),
    Arc::new(state),
);
```

On `SQLite`, register `builtin_steps::activities()` with
`register_activity`, and put the same state in `set_shared_state`. A
`SQLite` file target is `autumn_harvest_sqlite::builtin_steps::SqliteTarget`.

A sweep that reads stale rows, deletes them and reports them:

```json
{
  "harvest_dag": 1,
  "name": "cart_sweep",
  "tasks": [
    {"id": "stale", "activity": "harvest_sql",
     "with": {"database": "shop",
              "statement": "SELECT id FROM carts WHERE age_days > $1::int",
              "params": ["{{ input.days }}"]}},
    {"id": "purge", "activity": "harvest_sql", "upstream": ["stale"],
     "when": "stale.row_count > 0",
     "with": {"database": "shop", "mode": "execute",
              "statement": "DELETE FROM carts WHERE age_days > $1::int",
              "params": ["{{ input.days }}"]}},
    {"id": "notify", "activity": "harvest_http",
     "with": {"endpoint": "hooks", "method": "POST", "path": "/sweeps",
              "body": {"purged": "{{ purge.rows_affected }}"}}}
  ]
}
```

### `harvest_sql`

| Field | Meaning |
|---|---|
| `database` | The database name in `BuiltinSteps`. |
| `statement` | One statement. Postgres takes `$1`, `SQLite` takes `?1`. |
| `params` | JSON values. Postgres binds each as text, so cast in the statement (`$1::int`). `SQLite` binds numbers and booleans by type. |
| `mode` | `query` (the default) or `execute`. |
| `max_rows` | The most rows of a query, 1 to 10000. The default is 1000. |

`query` mode runs read-only and returns
`{"row_count", "truncated", "rows"}`. Each row is a JSON object. `execute`
mode runs only on a target with `allow_writes()`, and returns
`{"rows_affected"}`. A failure after an `execute` statement went out does
not retry, because the write can have happened.

### `harvest_http`

| Field | Meaning |
|---|---|
| `endpoint` | The endpoint name in `BuiltinSteps`. |
| `method` | `GET` (the default), `HEAD`, `POST`, `PUT`, `PATCH` or `DELETE`. The endpoint lists the methods it allows. |
| `path` | A path below the base URL. It starts with `/`, and it has no `..`, `?` or `#`. |
| `query` | Query pairs. A null value is left out. |
| `headers` | Extra headers. A step cannot set `authorization`, `cookie`, `host`, a `proxy-` header, a framing header, or a header that the endpoint sets. |
| `body` | A JSON body. `GET` and `HEAD` have none. |
| `ok_status` | Statuses that also count as success, for example `[404]`. |
| `idempotent` | Lets a `POST` or `PATCH` retry like a `PUT`. |

The output is `{"status", "headers", "body"}`. A JSON body stays JSON.
`set-cookie` is left out. The transport follows no redirect. `GET`, `HEAD`,
`PUT` and `DELETE` retry on a lost connection, a timeout and a 5xx. `POST`
and `PATCH` retry only when the request did not go out, or on a 408 or a
429. A `Retry-After` in seconds sets the wait.

An endpoint takes any `HttpTransport`. `ReqwestTransport` is the plain
client. A gateway, for example a San Mateo proxy, can be a transport.

## Publish over REST

The plugin serves the store over its management API. Turn on the
`stored-dags` feature of `autumn-harvest-plugin`. It turns on the same
feature in `autumn-harvest`, and in `autumn-harvest-sqlite` when the
`sqlite` feature is on.

```toml
autumn-harvest-plugin = { version = "0.12", features = ["stored-dags"] }
```

With the feature, the plugin registers the trampoline workflow, the resolve
activity and a `StoredDagSource`. An app that puts its own source in the
builder state keeps it. The plugin records the activities of the builder.
An upload that names another activity fails the check.

| Route | Job |
|---|---|
| `GET /stored-dags` | The active version of each name. |
| `POST /stored-dags/check` | Checks a document and returns its hash. Stores nothing. |
| `POST /stored-dags` | Publishes a document. With `"activate": true`, also activates it. |
| `GET /stored-dags/{name}` | The versions of a name. |
| `GET /stored-dags/{name}/versions/{hash}` | One version and its document. |
| `GET /stored-dags/{name}/activations` | The activation log. |
| `POST /stored-dags/{name}/activate` | Moves the pointer to `hash`. |
| `POST /stored-dags/{name}/rollback` | Moves the pointer back to the version before the last move. |

An activation needs `expected_active`: the hash that must be active, or
`null` for a name with no active version. A stale value gives 409, and an
unknown hash gives 404. A document that fails the check gives 422.

The three writes are in `audit::ADMIN_SCOPE_ROUTES`. Only an admin token or
the admin role reaches them, because a version can run SQL and HTTP steps.
Each write adds an audit row: `stored_dag.publish`, `stored_dag.activate` or
`stored_dag.rollback`. The reads need the read scope.

```sh
curl -X POST "$HARVEST/stored-dags" -H "Authorization: Bearer $ADMIN" \
  -H 'Content-Type: application/json' \
  -d '{"document": '"$(cat sweep.json)"', "activate": true, "expected_active": null}'
```

The next run of `harvest_stored_dag@sweep`, and the next fire of its
schedule, runs the new version. No worker restarts.

## Publish with the CLI

`harvest dag` calls the same routes. A document file is JSON or YAML, and
`-` reads stdin. The command sends the document as JSON.

```sh
harvest dag check sweep.yaml                  # the check and the hash, no write
harvest dag publish sweep.yaml --activate     # publish, then make it active
harvest dag published                         # the active version of each name
harvest dag versions sweep
harvest dag show sweep                        # the active document
harvest dag show sweep <hash>
harvest dag activations sweep
harvest dag activate sweep <hash>
harvest dag rollback sweep
harvest dag run sweep --input-json '{"day": "2026-12-30"}'
```

An activation is a compare-and-swap. Without `--expected`, `publish
--activate` and `activate` read the active version first and send it. A
409 then says that another operator moved the pointer in between. Give
`--expected <hash>`, or `--expected none` for a name with no active
version, to make the command send one request.

`harvest dag run` starts `harvest_stored_dag@<name>`. The run reads the
active version when it starts.

### A schedule in the document

A document can carry the schedule of its name. So one publish adds a cron job:

```yaml
harvest_dag: 1
name: sweep
schedule:
  cron: "0 3 * * *"
  timezone: Europe/Berlin
  input: {days: 30}
tasks:
  - ...
```

```sh
harvest dag publish sweep.yaml --activate
```

| Field | Meaning |
|---|---|
| `cron` | A cron expression, or `interval:<seconds>`. Required. |
| `timezone` | An IANA zone for the cron. Defaults to `UTC`. An interval takes no zone. |
| `input` | The input of each run. Defaults to `{}`. |

- The check refuses a schedule that the schedule routes refuse.
- The schedule applies when the version becomes active: a publish with
  `activate`, an activation, or a rollback. A publish without `activate`
  changes no schedule.
- The write goes through the create path of `POST /admin/schedules/workflow`.
  So it has the same checks and its own `schedule.create` audit row.
- A version without `schedule` leaves the schedule of its name as it is. A
  schedule that you set with the schedule routes stays.
- Two activations can run at the same time. After each schedule write, the
  route reads the active version again. When another version is active, it
  writes the schedule of that version. So the schedule ends with the settings
  of the active version.
- The answer of the write has the schedule entry under `schedule`.
- If the schedule write fails, the version stays active. The answer is 502,
  with `committed: true` and the reason. Set the schedule with the schedule
  routes, or activate the version again.

## Publish from Vantage

With the `stored-dags` feature, Vantage has a **Stored DAGs** page at
`ui/stored-dags`. Paste a JSON or YAML document and press **Check**. The
check page shows the hash, the warnings and the graph, and writes nothing.
**Publish** stores the version, and activates it when the box is checked.
The page of each name lists its versions, with an activate button for each
one, a rollback button and the activation log.

The page of a name also has a schedule form. It creates a schedule of
`harvest_stored_dag@<name>` from a cron expression, a timezone and the run
input. So a new cron job needs no build, no restart and no script.

The forms use the write and the audit of the API routes, with the source
`ui`. They need an admin. See [Vantage UI](vantage-ui.md#stored-dags--stored-dags).

## A worked example

[`examples/stored-dag-sweep`](../examples/stored-dag-sweep/) is a deploy with
no workflow or activity of its own. It registers `harvest_sql` and one
database. Its acceptance test starts the binary once. Then it adds a cart
sweep with one `harvest dag publish`, because the document has a
`schedule`. It adds a session sweep with the Vantage forms. Both jobs run in the same process.

## From a `#[dag]`

`StoredDagDocument::from_dag_info(&info)` exports a compiled DAG. The
export refuses a `.condition(..)` closure, because a closure has no text.
Write the condition with `.when("<expression>")` on the builder instead.
`.when` takes the same language as a stored document.

## What is not here yet

- Functions or loops in a template. A template only reads values.
- Signed documents and the retirement of old versions.
- WASM activities and WASM workflows.
- A San Mateo transport for `harvest_http`.

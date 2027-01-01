# stored-dag-sweep

A Harvest deploy that takes new cron jobs with no build and no restart.

The binary has no workflow and no activity of its own. It registers the
built-in `harvest_sql` step and names one database, `shop`. Each job is a
stored DAG document in [`jobs/`](jobs/). You build and deploy the binary once.
After that, a new job is one document, with its schedule inside.

## Start the deploy

Run from the workspace root, against a local Postgres:

```bash
AUTUMN_MANIFEST_DIR=examples/stored-dag-sweep AUTUMN_PROFILE=dev \
  AUTUMN_DATABASE__URL=postgres://sweep:sweep@localhost:5432/sweep \
  cargo run -p stored-dag-sweep
```

`SHOP_DATABASE_URL` names the `shop` database. Without it, `shop` is the
Harvest database. Make a table for the first job:

```sql
CREATE TABLE carts (id int PRIMARY KEY, age_days int NOT NULL);
INSERT INTO carts VALUES (1, 45), (2, 90), (3, 2);
```

## Add a job with the CLI

```bash
export HARVEST_URL=http://localhost:3000/api/harvest
harvest dag check examples/stored-dag-sweep/jobs/cart_sweep.yaml
harvest dag publish examples/stored-dag-sweep/jobs/cart_sweep.yaml --activate
```

The document has a `schedule` key. So the activation also sets the cron of
`harvest_stored_dag@cart_sweep`. No second command is needed.

At 03:00 UTC each day, the job reads the carts older than 30 days. When it
finds some, it deletes them. To change the job, edit the file and publish
it again. The next run reads the new active version. `harvest dag rollback`
moves back to the last version.

## Add a job in Vantage

1. Open `http://localhost:3000/api/harvest/ui/stored-dags`.
2. Paste [`jobs/session_sweep.yaml`](jobs/session_sweep.yaml), and select
   **Check**. The page shows the steps, the graph and any warnings.
3. Select **Activate**, then **Publish**.
4. On the page of `session_sweep`, fill in the **Schedule** form: an
   expression, a timezone and the run input. Select **Create schedule**.

Both paths write an audit row. Publish, activate, rollback and schedule
need an admin outside the `dev` profile.

## What the deploy owns

A document names a database. It cannot give a connection string. So a
person who can publish a document reaches only the databases that
`src/main.rs` names, and writes only where the target has `allow_writes()`.

## The acceptance test

`tests/acceptance.rs` builds the binary once and starts it on a free port.
Then it adds the cart job through the `harvest` CLI and the session job
through the Vantage forms. It waits until each job deletes its old rows, and
checks that the process never restarted.

```bash
HARVEST_TEST_DATABASE_URL=postgres://postgres@localhost:5432/postgres \
  cargo test -p stored-dag-sweep
```

Without `HARVEST_TEST_DATABASE_URL`, the test starts a Postgres 16
container.

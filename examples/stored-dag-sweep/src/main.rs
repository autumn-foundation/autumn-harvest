//! A Harvest deploy that takes new cron jobs with no build.
//!
//! The binary has no workflow and no activity of its own. It registers the
//! built-in `harvest_sql` step and names one database, `shop`. Each job is a
//! stored DAG document: publish it with `harvest dag publish`, or upload it
//! in Vantage. A document with a `schedule` key sets its cron when it
//! becomes active. The running process takes the job at once.
//!
//! Run it against a local Postgres with:
//!
//! ```text
//! AUTUMN_MANIFEST_DIR=examples/stored-dag-sweep AUTUMN_PROFILE=dev \
//!   cargo run -p stored-dag-sweep
//! ```
//!
//! `SHOP_DATABASE_URL` names the `shop` database. Without it, `shop` is the
//! Harvest database itself.

use autumn_harvest::builtin_steps::{self, BuiltinSteps, PostgresTarget};
use autumn_harvest::prelude::WorkerConfig;
use autumn_harvest_plugin::HarvestPlugin;

/// The database that the documents name.
const SHOP: &str = "shop";

/// The connection string of `shop`. The deploy owns it, so a document can
/// reach only the databases that the deploy names.
fn shop_url() -> String {
    std::env::var("SHOP_DATABASE_URL")
        .or_else(|_| std::env::var("AUTUMN_DATABASE__URL"))
        .unwrap_or_else(|_| "postgres://sweep:sweep@localhost:5432/sweep".to_owned())
}

/// The built-in steps of the deploy: `shop`, with writes allowed.
fn steps() -> BuiltinSteps {
    BuiltinSteps::new().sql(SHOP, PostgresTarget::new(shop_url()).allow_writes())
}

/// The Harvest plugin of the deploy.
fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .activities(builtin_steps::activities())
        .state(steps())
        .worker(WorkerConfig::default())
        .api("/api/harvest")
}

#[autumn_web::main]
async fn main() {
    Box::pin(autumn_web::app().plugin(plugin()).run()).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_deploy_names_only_the_shop_database() {
        let steps = steps();
        assert_eq!(steps.databases().collect::<Vec<_>>(), vec![SHOP]);
        assert_eq!(steps.endpoints().count(), 0);
    }

    #[test]
    fn the_deploy_registers_the_builtin_sql_step() {
        let names: Vec<String> = builtin_steps::activities()
            .into_iter()
            .map(|info| info.name.to_string())
            .collect();
        assert!(names.iter().any(|name| name == "harvest_sql"), "{names:?}");
    }

    #[test]
    fn each_job_document_compiles() {
        for text in [
            include_str!("../jobs/cart_sweep.yaml"),
            include_str!("../jobs/session_sweep.yaml"),
        ] {
            let value: serde_json::Value = serde_saphyr::from_str(text).expect("the YAML parses");
            let document =
                autumn_harvest::stored_dag::StoredDagDocument::from_json(&value.to_string())
                    .expect("the document parses");
            document.compile().expect("the document compiles");
        }
    }
}

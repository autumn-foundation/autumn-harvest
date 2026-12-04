//! Prints the outage blast radius of a small ETL DAG.

use autumn_harvest::dag::DagBuilder;
use autumn_harvest::policy::TriggerRule;
use dag_blast_radius::DagBlastRadius;

const fn extract() {}
const fn transform() {}
const fn load() {}
const fn alert_oncall() {}
const fn report() {}

fn main() {
    let mut b = DagBuilder::new();
    let e = b.activity(extract);
    let t = b.activity(transform).upstream(&e);
    let l = b.activity(load).upstream(&t);
    let _ = b
        .activity(alert_oncall)
        .upstream(&t)
        .trigger_rule(TriggerRule::OneFailed);
    let _ = b
        .activity(report)
        .upstream(&l)
        .trigger_rule(TriggerRule::AllDone);
    let dag = b.build().expect("the example DAG has no cycle");
    let names: Vec<&str> = dag
        .tasks()
        .iter()
        .map(|t| t.activity_name.as_str())
        .collect();
    let list = |tasks: &[usize]| -> String {
        tasks
            .iter()
            .map(|&i| names[i])
            .collect::<Vec<_>>()
            .join(", ")
    };

    for outage in &DagBlastRadius::analyze(&dag).outages {
        println!(
            "{}: loses {} [{}], activates [{}]",
            outage.activity,
            outage.blast_radius(),
            list(&outage.lost),
            list(&outage.activated),
        );
    }
}

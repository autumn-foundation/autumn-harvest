use autumn_harvest::prelude::*;

// Issue #3064: a workflow declares one of the three known classes. The wire
// value `unknown` only names a class that a binary cannot read, so a workflow
// cannot declare it.
#[workflow(mcp, reversibility = "unknown")]
async fn bad_reversibility_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

fn main() {}

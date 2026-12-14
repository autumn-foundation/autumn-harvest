use autumn_harvest::prelude::*;

// Issue #3064: a second `reversibility` would silently replace the first, so
// the macro refuses it.
#[workflow(mcp, reversibility = "residue", reversibility = "clean")]
async fn duplicate_hint_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

fn main() {}

use autumn_harvest::prelude::*;

// Issue #3064: `additive_only` is a flag. It takes no value or a boolean
// literal, never a string.
#[workflow(mcp, additive_only = "yes")]
async fn bad_hint_flag_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

fn main() {}

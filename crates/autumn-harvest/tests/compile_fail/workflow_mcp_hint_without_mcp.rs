use autumn_harvest::prelude::*;

// Issue #3064: an MCP export hint describes the `start_{wf}` tool. A workflow
// that is not exposed over MCP has no such tool, so the macro refuses the
// hint. An unused hint would read as a class that nothing publishes.
#[workflow(idempotent, mcp = false)]
async fn hint_without_mcp_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

fn main() {}

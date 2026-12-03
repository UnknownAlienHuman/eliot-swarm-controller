//! Print the admission reducer's lifecycle rows for the architecture check.

fn main() -> serde_json::Result<()> {
    let rows = eliot_core::task_execution_transition_table();
    println!("{}", serde_json::to_string_pretty(&rows)?);
    Ok(())
}

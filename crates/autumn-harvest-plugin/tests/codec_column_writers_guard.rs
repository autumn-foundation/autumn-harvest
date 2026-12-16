//! A route must store a payload through the codec-aware writer (issue #2043).
//!
//! The plain variants store the payload as the identity codec writes it. A
//! route that calls one leaves the column in clear, and the rotation sweep
//! never encrypts a value written in clear. The core crate pins its own
//! sources in the same way. This test pins every file of `api/` and `ui/`.

/// Every file of one module directory under `src/`, joined in path order.
///
/// A route that moves to a new file of the module stays in scope.
fn module_source(module: &str) -> String {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join(module);
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .expect("read the module directory")
        .map(|entry| entry.expect("read a module directory entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
        .collect();
    files.sort();
    files
        .iter()
        .map(|path| std::fs::read_to_string(path).expect("read a module source file"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn routes_call_the_codec_aware_column_writers() {
    let api = module_source("api");
    let ui = module_source("ui");
    for (file, source) in [("api/", api.as_str()), ("ui/", ui.as_str())] {
        for plain in [
            "throttle::reserve_or_defer(",
            "throttle::reserve_or_defer_or_shed(",
            "debounce::admit_debounced_start(",
            "batch::submit_batch_job(",
            "event_batch::admit_batched_start(",
            "execution::rerun_workflow_execution(",
            "::register_workflow_schedules(",
            "::update_workflow_schedule(",
            "::record_cross_shard_child(",
        ] {
            assert!(
                !source.contains(plain),
                "{file} calls `{plain}`. Use the `_with_codecs` variant."
            );
        }
    }
}

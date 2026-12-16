//! Red-phase tests for `det_check` — deterministic workflow guardrails.
//!
//! These tests drive the design and must all pass after the green phase.
//! Run with:
//!   cargo test -p autumn-harvest --test `det_check_tests` --no-default-features

use autumn_harvest::det_check::{DetSeverity, check_dir, check_paths, check_source};

// ── helpers ────────────────────────────────────────────────────────────────

/// Wrap an expression in a minimal `#[workflow]` function body.
fn wf(body: &str) -> String {
    format!(
        "#[workflow]\nasync fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {{\n    {body}\n    Ok(())\n}}\n"
    )
}

/// Wrap an expression in a `#[activity]` function body (must NOT be flagged).
fn act(body: &str) -> String {
    format!(
        "#[activity(start_to_close = \"30s\")]\nasync fn test_act(_ctx: &ActivityContext) -> Result<(), String> {{\n    {body}\n    Ok(())\n}}\n"
    )
}

// ── DET001: wall-clock time ────────────────────────────────────────────────

#[test]
fn det001_flags_system_time_now() {
    let src = wf("let _t = std::time::SystemTime::now();");
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET001"),
        "expected DET001 finding, got: {report:?}"
    );
}

#[test]
fn det001_flags_instant_now() {
    let src = wf("let _t = std::time::Instant::now();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET001"));
}

#[test]
fn det001_flags_chrono_utc_now() {
    let src = wf("let _t = chrono::Utc::now();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET001"));
}

#[test]
fn det001_flags_chrono_local_now() {
    let src = wf("let _t = chrono::Local::now();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET001"));
}

#[test]
fn det001_flags_each_jiff_clock_read() {
    for call in [
        "jiff::Timestamp::now()",
        "Timestamp::now()",
        "jiff::ZonedDateTime::now()",
        "jiff::Zoned::now()",
    ] {
        let src = wf(&format!("let _t = {call};"));
        let report = check_source(&src, "test.rs");
        assert!(
            report.findings.iter().any(|f| f.rule_id == "DET001"),
            "{call}"
        );
    }
}

#[test]
fn det001_is_hard_blocker() {
    let src = wf("let _t = std::time::SystemTime::now();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap();
    assert!(
        matches!(finding.severity, DetSeverity::Error),
        "DET001 must be Error severity"
    );
}

// ── DET002: randomness ─────────────────────────────────────────────────────

#[test]
fn det002_flags_rand_random() {
    let src = wf("let _n: u64 = rand::random();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET002"));
}

#[test]
fn det002_flags_thread_rng() {
    let src = wf("let _rng = rand::thread_rng();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET002"));
}

#[test]
fn det002_flags_os_rng() {
    let src = wf("let _rng = rand::rngs::OsRng;");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET002"));
}

#[test]
fn det002_is_hard_blocker() {
    let src = wf("let _n: u64 = rand::random();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET002")
        .unwrap();
    assert!(matches!(finding.severity, DetSeverity::Error));
}

// ── DET003: UUID generation ────────────────────────────────────────────────

#[test]
fn det003_flags_uuid_new_v4() {
    let src = wf("let _id = uuid::Uuid::new_v4();");
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET003"),
        "expected DET003, got: {report:?}"
    );
}

#[test]
fn det003_flags_uuid_new_v7() {
    let src = wf("let _id = Uuid::new_v7(ts);");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET003"));
}

#[test]
fn det003_flags_uuid_now_v7() {
    let src = wf("let _id = Uuid::now_v7();");
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET003"),
        "Uuid::now_v7() uses current system time and must be flagged as DET003"
    );
}

#[test]
fn det003_is_hard_blocker() {
    let src = wf("let _id = uuid::Uuid::new_v4();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET003")
        .unwrap();
    assert!(matches!(finding.severity, DetSeverity::Error));
}

// ── DET004: environment reads ──────────────────────────────────────────────

#[test]
fn det004_flags_env_var() {
    let src = wf("let _v = std::env::var(\"KEY\").unwrap();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET004"));
}

#[test]
fn det004_flags_env_var_shorthand() {
    let src = wf("let _v = env::var(\"KEY\").unwrap();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET004"));
}

#[test]
fn det004_flags_env_args() {
    let src = wf("let _a = std::env::args().collect::<Vec<_>>();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET004"));
}

#[test]
fn det004_is_hard_blocker() {
    let src = wf("let _v = std::env::var(\"KEY\").unwrap();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET004")
        .unwrap();
    assert!(matches!(finding.severity, DetSeverity::Error));
}

// ── DET005: process-state reads ────────────────────────────────────────────

#[test]
fn det005_flags_process_id() {
    let src = wf("let _pid = std::process::id();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET005"));
}

#[test]
fn det005_is_warning_not_error() {
    let src = wf("let _pid = std::process::id();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET005")
        .unwrap();
    assert!(
        matches!(finding.severity, DetSeverity::Warning),
        "DET005 should be Warning severity, not Error"
    );
}

// ── DET006: direct sleep ───────────────────────────────────────────────────

#[test]
fn det006_flags_tokio_sleep() {
    let src = wf("tokio::time::sleep(std::time::Duration::from_secs(1)).await;");
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET006"),
        "expected DET006 finding, got: {report:?}"
    );
}

#[test]
fn det006_flags_thread_sleep() {
    let src = wf("std::thread::sleep(std::time::Duration::from_secs(1));");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET006"));
}

#[test]
fn det006_is_hard_blocker() {
    let src = wf("tokio::time::sleep(std::time::Duration::from_secs(1)).await;");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET006")
        .unwrap();
    assert!(matches!(finding.severity, DetSeverity::Error));
}

// ── DET007: background task spawning ──────────────────────────────────────

#[test]
fn det007_flags_tokio_spawn() {
    let src = wf("tokio::spawn(async { println!(\"oops\"); });");
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET007"),
        "expected DET007 finding, got: {report:?}"
    );
}

#[test]
fn det007_flags_thread_spawn() {
    let src = wf("std::thread::spawn(|| println!(\"oops\"));");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET007"));
}

#[test]
fn det007_flags_spawn_blocking() {
    let src = wf("tokio::task::spawn_blocking(|| heavy_work()).await.unwrap();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET007"));
}

#[test]
fn det007_is_hard_blocker() {
    let src = wf("tokio::spawn(async { });");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET007")
        .unwrap();
    assert!(matches!(finding.severity, DetSeverity::Error));
}

// ── DET008: direct I/O ────────────────────────────────────────────────────

#[test]
fn det008_flags_std_fs_read() {
    let src = wf("let _data = std::fs::read(\"/etc/passwd\").unwrap();");
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET008"),
        "expected DET008 finding, got: {report:?}"
    );
}

#[test]
fn det008_flags_std_fs_write() {
    let src = wf("std::fs::write(\"/tmp/out\", b\"data\").unwrap();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET008"));
}

#[test]
fn det008_flags_file_open() {
    let src = wf("let _f = std::fs::File::open(\"/etc/hosts\").unwrap();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET008"));
}

#[test]
fn det008_flags_reqwest() {
    let src = wf("let _resp = reqwest::get(\"http://example.com\").await.unwrap();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET008"));
}

#[test]
fn det008_flags_tcp_stream() {
    let src = wf("let _conn = std::net::TcpStream::connect(\"127.0.0.1:8080\").unwrap();");
    let report = check_source(&src, "test.rs");
    assert!(report.findings.iter().any(|f| f.rule_id == "DET008"));
}

#[test]
fn det008_is_hard_blocker() {
    let src = wf("let _data = std::fs::read(\"/etc/passwd\").unwrap();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET008")
        .unwrap();
    assert!(matches!(finding.severity, DetSeverity::Error));
}

// ── clean code produces no findings ───────────────────────────────────────

#[test]
fn clean_workflow_has_no_findings() {
    let src = wf(r#"
    let result = ctx.execute_activity_raw("my_act", serde_json::json!({}), "default").await?;
    ctx.timer("pause", 30).await?;
"#);
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.is_empty(),
        "clean workflow should have no findings, got: {report:?}"
    );
}

#[test]
fn activity_bodies_are_not_flagged() {
    // Direct I/O is fine inside an activity — the checker must NOT flag it
    let src = act("let _data = std::fs::read(\"/tmp/data\").unwrap();");
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.is_empty(),
        "activity bodies must not be flagged, got: {report:?}"
    );
}

#[test]
fn non_annotated_functions_are_not_flagged() {
    let src = "async fn helper() { let _ = std::time::SystemTime::now(); }\n";
    let report = check_source(src, "test.rs");
    assert!(
        report.findings.is_empty(),
        "non-workflow functions must not be flagged, got: {report:?}"
    );
}

#[test]
fn workflow_body_extraction_ignores_braces_inside_string_and_char_literals() {
    let src = r#"
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _string_marker = "}";
    let _char_marker = '}';
    let _t = std::time::SystemTime::now();
    Ok(())
}
"#;
    let report = check_source(src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET001"),
        "literal braces must not truncate workflow body scanning, got: {report:?}"
    );
}

// ── finding metadata ───────────────────────────────────────────────────────

#[test]
fn finding_carries_workflow_name() {
    let src = wf("let _t = std::time::SystemTime::now();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap();
    assert_eq!(
        finding.workflow_name.as_deref(),
        Some("test_wf"),
        "finding must carry the workflow function name"
    );
}

#[test]
fn finding_carries_source_location() {
    let src = wf("let _t = std::time::SystemTime::now();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap();
    let loc = finding
        .location
        .as_ref()
        .expect("finding must have a source location");
    assert_eq!(loc.file, "test.rs");
    assert!(loc.line > 0, "line must be non-zero");
}

#[test]
fn finding_carries_alternative() {
    let src = wf("let _t = std::time::SystemTime::now();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap();
    assert!(
        !finding.alternative.is_empty(),
        "finding must carry a non-empty alternative suggestion"
    );
}

#[test]
fn finding_carries_message() {
    let src = wf("let _t = std::time::SystemTime::now();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap();
    assert_ne!(finding.message, "");
}

// ── report aggregation ─────────────────────────────────────────────────────

#[test]
fn report_has_hard_blockers_when_error_findings_exist() {
    let src = wf("let _t = std::time::SystemTime::now();");
    let report = check_source(&src, "test.rs");
    assert!(report.has_hard_blockers());
}

#[test]
fn report_passes_when_only_warnings_exist() {
    let src = wf("let _pid = std::process::id();");
    let report = check_source(&src, "test.rs");
    // DET005 is a Warning, not an Error, so it must not be a hard blocker
    assert!(
        !report.has_hard_blockers(),
        "warnings alone must not block CI"
    );
}

#[test]
fn report_passes_for_clean_workflow() {
    let src = wf("ctx.timer(\"t\", 10).await?;");
    let report = check_source(&src, "test.rs");
    assert!(!report.has_hard_blockers());
}

// ── suppression mechanism ──────────────────────────────────────────────────

#[test]
fn suppressed_finding_is_not_a_hard_blocker() {
    let src = r#"
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    // harvest-suppress: DET001 "recorded in signal payload"
    let _t = std::time::SystemTime::now();
    Ok(())
}
"#;
    let report = check_source(src, "test.rs");
    assert!(
        !report.has_hard_blockers(),
        "suppressed DET001 must not be a hard blocker"
    );
}

#[test]
fn same_line_suppression_is_not_a_hard_blocker() {
    let src = r#"
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _t = std::time::SystemTime::now(); // harvest-suppress: DET001 "recorded in signal payload"
    Ok(())
}
"#;
    let report = check_source(src, "test.rs");
    assert!(
        !report.has_hard_blockers(),
        "same-line harvest-suppress comment must suppress DET001, got: {report:?}"
    );
    assert_eq!(report.suppressions.len(), 1);
    assert_eq!(report.suppressions[0].rule_id, "DET001");
}

#[test]
fn suppression_requires_reason_string() {
    // Suppression without a quoted reason is not valid and does NOT suppress
    let src = r"
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    // harvest-suppress: DET001
    let _t = std::time::SystemTime::now();
    Ok(())
}
";
    let report = check_source(src, "test.rs");
    assert!(
        report.has_hard_blockers(),
        "suppression without a reason must not suppress the finding"
    );
}

/// A blank reason must not suppress, on either comment form (issue #2314).
#[test]
fn suppression_rejects_a_whitespace_only_reason() {
    for blank in [" ", "   ", "\t"] {
        let same_line = wf(&format!(
            "let _id = uuid::Uuid::new_v4(); // harvest-suppress: DET003 \"{blank}\""
        ));
        let prev_line = wf(&format!(
            "// harvest-suppress: DET003 \"{blank}\"\n    let _id = uuid::Uuid::new_v4();"
        ));
        for src in [same_line, prev_line] {
            let report = check_source(&src, "test.rs");
            assert!(
                report.has_hard_blockers(),
                "{blank:?} suppressed: {report:?}"
            );
            assert!(report.suppressions.is_empty(), "{blank:?}: {report:?}");
        }
    }
}

#[test]
fn suppression_is_reported_in_output() {
    let src = r#"
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    // harvest-suppress: DET001 "recorded in signal payload"
    let _t = std::time::SystemTime::now();
    Ok(())
}
"#;
    let report = check_source(src, "test.rs");
    assert!(
        !report.suppressions.is_empty(),
        "active suppressions must appear in report output"
    );
    assert_eq!(report.suppressions[0].rule_id, "DET001");
    assert_ne!(report.suppressions[0].reason, "");
}

#[test]
fn suppression_only_applies_to_its_rule_id() {
    // Suppress DET001 but DET003 is also present — DET003 must still block
    let src = r#"
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    // harvest-suppress: DET001 "known safe"
    let _t = std::time::SystemTime::now();
    let _id = uuid::Uuid::new_v4();
    Ok(())
}
"#;
    let report = check_source(src, "test.rs");
    assert!(
        report.has_hard_blockers(),
        "DET003 is not suppressed and must still block"
    );
}

// ── multiple violations ────────────────────────────────────────────────────

#[test]
fn multiple_violations_are_all_reported() {
    let src = wf(r"
    let _t = std::time::SystemTime::now();
    let _n: u64 = rand::random();
    let _id = uuid::Uuid::new_v4();
");
    let report = check_source(&src, "test.rs");
    let rule_ids: Vec<&str> = report.findings.iter().map(|f| f.rule_id).collect();
    assert!(rule_ids.contains(&"DET001"), "DET001 must be reported");
    assert!(rule_ids.contains(&"DET002"), "DET002 must be reported");
    assert!(rule_ids.contains(&"DET003"), "DET003 must be reported");
}

// ── examples pass with zero hard blockers ─────────────────────────────────

#[test]
fn quickstart_example_has_no_hard_blockers() {
    let src = include_str!("../../../../examples/quickstart/src/main.rs");
    let report = check_source(src, "examples/quickstart/src/main.rs");
    assert!(
        !report.has_hard_blockers(),
        "quickstart example must pass with zero hard blockers, findings: {report:?}"
    );
}

#[test]
fn standalone_runner_workflows_have_no_hard_blockers() {
    let src = include_str!("../../../../examples/standalone-runner/src/workflows.rs");
    let report = check_source(src, "examples/standalone-runner/src/workflows.rs");
    assert!(
        !report.has_hard_blockers(),
        "standalone-runner workflows must pass with zero hard blockers, findings: {report:?}"
    );
}

#[test]
fn billing_example_workflows_have_no_hard_blockers() {
    let src = include_str!("../../../../examples/billing-autumn-web/src/workflows.rs");
    let report = check_source(src, "examples/billing-autumn-web/src/workflows.rs");
    assert!(
        !report.has_hard_blockers(),
        "billing example workflows must pass with zero hard blockers, findings: {report:?}"
    );
}

// ── single-line workflow body ──────────────────────────────────────────────

#[test]
fn single_line_workflow_body_is_scanned() {
    // Compact single-line form: `fn wf() { stmt }` — body after `{` must be checked.
    let src = "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> { let _ = std::time::SystemTime::now(); Ok(()) }\n";
    let report = check_source(src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET001"),
        "single-line workflow body must be scanned, got: {report:?}"
    );
}

// ── string literal false-positive guard ───────────────────────────────────

#[test]
fn string_literal_not_flagged_as_violation() {
    // A string value that happens to contain a rule pattern must not cause a finding.
    let src = wf(r#"let msg = "std::fs::read is documented here";"#);
    let report = check_source(&src, "test.rs");
    assert!(
        !report.has_hard_blockers(),
        "pattern inside string literal must not cause a hard blocker, got: {report:?}"
    );
}

// ── same-line suppression ──────────────────────────────────────────────────

#[test]
fn same_line_suppression_works() {
    // Suppression comment placed on the SAME line as the violation (trailing comment).
    let src = "#[workflow]\nasync fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let _t = std::time::SystemTime::now(); // harvest-suppress: DET001 \"same-line reason\"\n    Ok(())\n}\n";
    let report = check_source(src, "test.rs");
    assert!(
        !report.has_hard_blockers(),
        "same-line suppression must suppress the finding"
    );
    assert!(
        !report.suppressions.is_empty(),
        "same-line suppression must appear in report.suppressions"
    );
}

#[test]
fn inline_suppression_does_not_carry_to_next_line() {
    // A trailing `// harvest-suppress:` on line N must NOT suppress a violation
    // on line N+1 — it is scoped to the same line only.
    let src = wf(
        "let _a = std::time::SystemTime::now(); // harvest-suppress: DET001 \"first\"\n    let _b = std::time::SystemTime::now();",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.has_hard_blockers(),
        "second SystemTime::now() on the next line must still be a hard blocker"
    );
    assert!(
        !report.suppressions.is_empty(),
        "the first line's inline suppression must still be recorded"
    );
}

// ── block comment handling ────────────────────────────────────────────────

#[test]
fn block_comment_brace_does_not_end_body_early() {
    // A `}` inside `/* */` must not terminate workflow body extraction early.
    let src = wf("let x = /* } */ 5;\n    let _ = std::time::SystemTime::now();");
    let report = check_source(&src, "test.rs");
    assert!(
        report.has_hard_blockers(),
        "violation after a block-comment `}}` must still be flagged"
    );
}

#[test]
fn block_comment_pattern_is_not_flagged() {
    // A DET pattern inside `/* */` must not produce a finding.
    let src = wf("let x = /* std::fs::read */ 5;");
    let report = check_source(&src, "test.rs");
    assert!(
        !report.has_hard_blockers(),
        "DET pattern inside block comment must not be flagged"
    );
}

// ── regression fixtures ────────────────────────────────────────────────────
// These fixtures each embed exactly one violation of the target rule.
// They serve as regression tests: if the rule is removed or its ID changes,
// these fail, proving the catalog is complete.

#[test]
fn regression_det001_wall_clock() {
    let report = check_source(
        "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let _ = chrono::Utc::now();\n    Ok(())\n}\n",
        "fixtures/det001.rs",
    );
    assert!(report.findings.iter().any(|f| f.rule_id == "DET001"));
}

#[test]
fn regression_det002_randomness() {
    let report = check_source(
        "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let _ = rand::random::<u64>();\n    Ok(())\n}\n",
        "fixtures/det002.rs",
    );
    assert!(report.findings.iter().any(|f| f.rule_id == "DET002"));
}

#[test]
fn regression_det003_uuid() {
    let report = check_source(
        "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let _ = Uuid::new_v4();\n    Ok(())\n}\n",
        "fixtures/det003.rs",
    );
    assert!(report.findings.iter().any(|f| f.rule_id == "DET003"));
}

#[test]
fn regression_det004_env_read() {
    let report = check_source(
        "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let _ = std::env::var(\"X\");\n    Ok(())\n}\n",
        "fixtures/det004.rs",
    );
    assert!(report.findings.iter().any(|f| f.rule_id == "DET004"));
}

#[test]
fn regression_det005_process_read() {
    let report = check_source(
        "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let _ = std::process::id();\n    Ok(())\n}\n",
        "fixtures/det005.rs",
    );
    assert!(report.findings.iter().any(|f| f.rule_id == "DET005"));
}

#[test]
fn regression_det006_direct_sleep() {
    let report = check_source(
        "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    tokio::time::sleep(std::time::Duration::from_secs(1)).await;\n    Ok(())\n}\n",
        "fixtures/det006.rs",
    );
    assert!(report.findings.iter().any(|f| f.rule_id == "DET006"));
}

#[test]
fn regression_det007_task_spawn() {
    let report = check_source(
        "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    tokio::spawn(async {});\n    Ok(())\n}\n",
        "fixtures/det007.rs",
    );
    assert!(report.findings.iter().any(|f| f.rule_id == "DET007"));
}

#[test]
fn regression_det008_direct_io() {
    let report = check_source(
        "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let _ = std::fs::read(\"/tmp/x\");\n    Ok(())\n}\n",
        "fixtures/det008.rs",
    );
    assert!(report.findings.iter().any(|f| f.rule_id == "DET008"));
}

// ── DET010: HashMap/HashSet iteration order (issue #785) ──────────────────
//
// NOTE on the rule ID: issue #785's text proposed "DET/HVG010". HVG010 was
// already permanently assigned to SelectMacro (issue #600), and DET009 was the
// det_check maximum. So this rule ships as DET010 in det_check and as HVG011 in
// the guardrail catalog / macro lint.

#[test]
fn det010_flags_hashmap_loop_with_command_as_error() {
    let src = wf(
        "let mut m: HashMap<String, u64> = HashMap::new();\n    for (k, v) in &m {\n        ctx.execute_activity_raw(\"debit\", serde_json::json!(k), \"default\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET010")
        .unwrap_or_else(|| panic!("expected DET010 finding, got: {report:?}"));
    assert!(
        matches!(finding.severity, DetSeverity::Error),
        "command-emitting HashMap loop must be Error, got: {finding:?}"
    );
    assert!(report.has_hard_blockers());
}

#[test]
fn det010_pure_computation_hashmap_loop_is_warning() {
    let src = wf(
        "let mut m: HashMap<String, u64> = HashMap::new();\n    let mut total = 0u64;\n    for (_k, v) in &m {\n        total += v;\n    }",
    );
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET010")
        .unwrap_or_else(|| panic!("expected DET010 warning finding, got: {report:?}"));
    assert!(
        matches!(finding.severity, DetSeverity::Warning),
        "command-free HashMap loop must be Warning, got: {finding:?}"
    );
    assert!(
        !report.has_hard_blockers(),
        "a command-free loop must not be a hard blocker"
    );
}

#[test]
fn det010_flags_hashset_loop_with_command() {
    let src = wf(
        "let mut s: HashSet<String> = HashSet::new();\n    for item in &s {\n        ctx.spawn_child_workflow_raw(\"child\", serde_json::json!(item)).await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET010")
        .unwrap_or_else(|| panic!("expected DET010 for HashSet, got: {report:?}"));
    assert!(matches!(finding.severity, DetSeverity::Error));
}

#[test]
fn det010_flags_hashset_new_inferred_binding() {
    // Binding hash-typed via the initializer only (no type annotation).
    let src = wf(
        "let mut s = HashSet::new();\n    s.insert(1u64);\n    for item in s.iter() {\n        ctx.timer(\"t\", *item).await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET010"),
        "HashSet::new() initializer must mark the binding, got: {report:?}"
    );
}

#[test]
fn det010_flags_iter_method_forms() {
    for method in ["iter()", "keys()", "values()", "drain()", "into_iter()"] {
        let src = wf(&format!(
            "let mut m: HashMap<String, u64> = HashMap::new();\n    for x in m.{method} {{\n        ctx.execute_activity_raw(\"a\", serde_json::json!(x), \"q\").await?;\n    }}"
        ));
        let report = check_source(&src, "test.rs");
        assert!(
            report.findings.iter().any(|f| f.rule_id == "DET010"),
            "`for x in m.{method}` must be flagged, got: {report:?}"
        );
    }
}

#[test]
fn det010_flags_mut_borrow_form() {
    let src = wf(
        "let mut m: HashMap<String, u64> = HashMap::new();\n    for (_k, v) in &mut m {\n        ctx.side_effect(\"se\", || *v).await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET010"),
        "`for .. in &mut m` must be flagged, got: {report:?}"
    );
}

#[test]
fn det010_flags_collect_turbofish_binding() {
    let src = wf(
        "let m = items.into_iter().collect::<HashMap<String, u64>>();\n    for (k, _v) in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET010"),
        ".collect::<HashMap<..>>() binding must be tracked, got: {report:?}"
    );
}

#[test]
fn det010_shadowing_with_vec_untracks_the_ident() {
    // Last binding wins: re-binding `m` as a Vec must clear the hash mark.
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    let m: Vec<u64> = m.values().copied().collect();\n    for v in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(v), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "a later non-hash binding of the same ident must untrack it, got: {report:?}"
    );
}

#[test]
fn det010_never_flags_ordered_collections() {
    for binding in [
        "let m: BTreeMap<String, u64> = BTreeMap::new();",
        "let m: BTreeSet<String> = BTreeSet::new();",
        "let m: Vec<String> = Vec::new();",
        "let m: IndexMap<String, u64> = IndexMap::new();",
        "let m = [1u64, 2, 3];",
    ] {
        let src = wf(&format!(
            "{binding}\n    for x in &m {{\n        ctx.execute_activity_raw(\"a\", serde_json::json!(x), \"q\").await?;\n    }}"
        ));
        let report = check_source(&src, "test.rs");
        assert!(
            !report.findings.iter().any(|f| f.rule_id == "DET010"),
            "ordered collection `{binding}` must never be flagged, got: {report:?}"
        );
    }
}

#[test]
fn det010_sorted_keys_vec_is_never_flagged() {
    // The recommended remediation itself must pass: collect keys, sort, iterate.
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    let mut keys: Vec<String> = m.keys().cloned().collect();\n    keys.sort();\n    for k in keys {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "sorted-keys Vec iteration must never be flagged, got: {report:?}"
    );
}

#[test]
fn det010_longer_iterator_chain_is_not_flagged() {
    // Chains past a single method call are deliberately out of scope — this is
    // how "already-sorted iterators are never flagged" holds.
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    for k in m.keys().sorted() {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "multi-call iterator chain must not be flagged, got: {report:?}"
    );
}

#[test]
fn det010_function_parameter_map_is_not_flagged() {
    // Only locally `let`-bound hash collections are tracked (explicit
    // syntactic boundary from issue #785) — parameters are never flagged.
    let src = "#[workflow]\nasync fn test_wf(ctx: &WorkflowContext, map: HashMap<String, u64>) -> Result<(), String> {\n    for (k, _v) in &map {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }\n    Ok(())\n}\n";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "function-parameter map must not be flagged, got: {report:?}"
    );
}

#[test]
fn det010_suppression_is_honored_and_reported() {
    let src = "#[workflow]\nasync fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let m: HashMap<String, u64> = HashMap::new();\n    // harvest-suppress: DET010 \"single entry map; order cannot matter\"\n    for (k, _v) in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }\n    Ok(())\n}\n";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "suppressed DET010 must not produce a finding, got: {report:?}"
    );
    assert!(
        report
            .suppressions
            .iter()
            .any(|s| s.rule_id == "DET010" && !s.reason.is_empty()),
        "DET010 suppression must be echoed into report.suppressions, got: {report:?}"
    );
}

#[test]
fn det010_activity_bodies_are_never_flagged() {
    let src = act(
        "let m: HashMap<String, u64> = HashMap::new();\n    for (k, _v) in &m {\n        println!(\"{k}\");\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "activity bodies must never be flagged for DET010, got: {report:?}"
    );
}

// ── DET010 review hardening (PR #970) ──────────────────────────────────────

// P1-B: positional binding parser — word-containment false positives.

#[test]
fn det010_vec_of_hashmap_annotation_is_not_flagged() {
    let src = wf(
        "let v: Vec<HashMap<String, u64>> = Vec::new();\n    for m in &v {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(m), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "Vec<HashMap<..>> annotation must not track the binding, got: {report:?}"
    );
}

#[test]
fn det010_option_hashmap_annotation_is_not_flagged() {
    let src = wf(
        "let m: Option<HashMap<String, u64>> = None;\n    for x in &m {\n        let _ = x;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "Option<HashMap<..>> annotation must not track the binding, got: {report:?}"
    );
}

#[test]
fn det010_generic_call_turbofish_is_not_flagged() {
    let src = wf(
        "let ids = load_ids::<HashMap<String, u64>>();\n    for x in &ids {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(x), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "a generic call turbofish mentioning HashMap must not track the binding, got: {report:?}"
    );
}

// P1-C: depth-scoped binding eviction + for-pattern masking.

#[test]
fn det010_inner_block_hash_binding_does_not_leak() {
    let src = wf(
        "let m: Vec<u64> = Vec::new();\n    {\n        let m: HashMap<String, u64> = HashMap::new();\n        let _ = m.len();\n    }\n    for v in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(v), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "an inner-block hash binding must not leak past block exit, got: {report:?}"
    );
}

#[test]
fn det010_for_loop_pattern_masks_tracked_ident() {
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    let lists: Vec<Vec<u64>> = Vec::new();\n    for m in &lists {\n        for x in m {\n            ctx.execute_activity_raw(\"a\", serde_json::json!(x), \"q\").await?;\n        }\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "a for-loop pattern binding must mask the tracked ident for the body extent, got: {report:?}"
    );
}

#[test]
fn det010_for_loop_pattern_mask_is_restored_after_the_loop() {
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    let lists: Vec<Vec<u64>> = Vec::new();\n    for m in &lists {\n        let _ = m;\n    }\n    for (k, _v) in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    let det010: Vec<_> = report
        .findings
        .iter()
        .filter(|f| f.rule_id == "DET010")
        .collect();
    assert_eq!(
        det010.len(),
        1,
        "the outer hash binding must fire again after the masking loop closes, got: {report:?}"
    );
    assert!(matches!(det010[0].severity, DetSeverity::Error));
}

#[test]
fn det010_match_arm_shadow_residual_over_flag_is_documented() {
    // RESIDUAL LIMITATION (documented, PR #970): the line-based det_check pass
    // cannot mask match-arm (or closure-param) pattern bindings. So a tracked
    // ident re-bound by `Some(m) =>` is still over-flagged inside the arm. The
    // syn-based macro lint is scope-exact for this shape; suppress with
    // `// harvest-suppress: DET010 "..."` when intended. This test pins the
    // residual behavior so it is explicit, not accidental.
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    match resolve() {\n        Some(m) => {\n            for item in &m {\n                ctx.execute_activity_raw(\"a\", serde_json::json!(item), \"q\").await?;\n            }\n        }\n        None => {}\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET010"),
        "pinned residual: match-arm pattern shadowing is over-flagged by the line-based pass"
    );
}

// P2-B: HVG011 suppression alias (AC5).

#[test]
fn det010_hvg011_alias_suppression_suppresses_and_echoes() {
    let src = "#[workflow]\nasync fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let m: HashMap<String, u64> = HashMap::new();\n    // harvest-suppress: HVG011 \"single entry map; order cannot matter\"\n    for (k, _v) in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }\n    Ok(())\n}\n";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "HVG011-spelled suppression must suppress the DET010 finding, got: {report:?}"
    );
    assert!(
        report
            .suppressions
            .iter()
            .any(|s| s.rule_id == "HVG011" && !s.reason.is_empty()),
        "the HVG011 alias must be echoed with the id the author wrote, got: {report:?}"
    );
}

// P2-C: fallible collect turbofish.

#[test]
fn det010_collect_result_turbofish_is_tracked() {
    let src = wf(
        "let m = items.into_iter().collect::<Result<HashMap<String, u64>, String>>()?;\n    for (k, _v) in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET010"),
        ".collect::<Result<HashMap<..>, E>>()? must be tracked, got: {report:?}"
    );
}

// P2-D: multi-line `let` statements.

#[test]
fn det010_multiline_let_initializer_is_tracked() {
    let src = wf(
        "let m =\n        items.into_iter().collect::<HashMap<String, u64>>();\n    for (k, _v) in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET010"),
        "a multi-line `let m =` / `..collect::<HashMap<..>>();` binding must be tracked, got: {report:?}"
    );
}

#[test]
fn det010_multiline_let_annotation_is_tracked() {
    let src = wf(
        "let m:\n        HashMap<String, u64> = HashMap::new();\n    for (k, _v) in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET010"),
        "a multi-line `let m:` / `HashMap<..> = ..;` binding must be tracked, got: {report:?}"
    );
}

#[test]
fn det010_multiline_for_header_is_a_documented_miss() {
    // DOCUMENTED LIMITATION (PR #970): the line-based pass misses a `for`
    // header split across lines (`for (k, v) in` / `&m`). The syn-based macro
    // lint catches this shape. Pinned so the miss is explicit.
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    for (k, v) in\n        &m\n    {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET010"),
        "pinned limitation: multi-line for header is not detected by det_check"
    );
}

// P2-F.3: ctx.race() is a command marker.

#[test]
fn det010_race_in_loop_body_is_error() {
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    for (k, _v) in &m {\n        let _ = ctx.race().activity_raw(\"a\", serde_json::json!(k), \"q\").run().await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET010")
        .unwrap_or_else(|| panic!("expected DET010, got: {report:?}"));
    assert!(
        matches!(finding.severity, DetSeverity::Error),
        "ctx.race() in the loop body must make the finding an Error, got: {finding:?}"
    );
}

// P3.2: severity scan starts at the `for` token.

#[test]
fn det010_same_line_preceding_command_does_not_inflate_severity() {
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    ctx.timer(\"t\", 1).await?; for (_k, v) in &m { let _ = v; }",
    );
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET010")
        .unwrap_or_else(|| panic!("expected DET010, got: {report:?}"));
    assert!(
        matches!(finding.severity, DetSeverity::Warning),
        "a command BEFORE the `for` on the same line must not make an empty loop an Error, got: {finding:?}"
    );
}

#[test]
fn det010_enclosing_same_line_brace_does_not_extend_body_scan() {
    // An enclosing `{` before the `for` must not inflate depth and drag the
    // body scan past the loop's own close into following (outside) lines.
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    if cond { for x in &m { let _ = x; }\n        ctx.execute_activity_raw(\"a\", serde_json::json!(1), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET010")
        .unwrap_or_else(|| panic!("expected DET010, got: {report:?}"));
    assert!(
        matches!(finding.severity, DetSeverity::Warning),
        "a command outside the loop but inside an enclosing same-line block must not inflate severity, got: {finding:?}"
    );
}

// P3.3: test-matrix pins.

#[test]
fn det010_hashmap_from_binding_is_tracked() {
    let src = wf(
        "let m = HashMap::from([(\"a\", 1u64)]);\n    for (k, _v) in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET010"),
        "HashMap::from([..]) binding must be tracked, got: {report:?}"
    );
}

#[test]
fn det010_hashmap_default_binding_is_tracked() {
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::default();\n    for (k, _v) in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET010"),
        "HashMap::default() binding must be tracked, got: {report:?}"
    );
}

#[test]
fn det010_flags_remaining_iter_method_forms() {
    for method in ["iter_mut()", "values_mut()", "into_keys()", "into_values()"] {
        let src = wf(&format!(
            "let mut m: HashMap<String, u64> = HashMap::new();\n    for x in m.{method} {{\n        ctx.execute_activity_raw(\"a\", serde_json::json!(1), \"q\").await?;\n    }}"
        ));
        let report = check_source(&src, "test.rs");
        assert!(
            report.findings.iter().any(|f| f.rule_id == "DET010"),
            "`for x in m.{method}` must be flagged, got: {report:?}"
        );
    }
}

#[test]
fn det010_collect_hashset_turbofish_is_tracked() {
    let src = wf(
        "let s = items.into_iter().collect::<HashSet<String>>();\n    for x in &s {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(x), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET010"),
        ".collect::<HashSet<..>>() binding must be tracked, got: {report:?}"
    );
}

#[test]
fn det010_fan_out_helper_in_loop_body_is_error() {
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    for (_k, v) in &m {\n        let _ = ctx.execute_activity_fan_out(&info(), vec![v]).await;\n    }",
    );
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET010")
        .unwrap_or_else(|| panic!("expected DET010, got: {report:?}"));
    assert!(matches!(finding.severity, DetSeverity::Error));
}

#[test]
fn det010_side_effect_in_loop_body_is_error() {
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    for (_k, v) in &m {\n        let _ = ctx.side_effect(\"draw\", || *v);\n    }",
    );
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET010")
        .unwrap_or_else(|| panic!("expected DET010, got: {report:?}"));
    assert!(matches!(finding.severity, DetSeverity::Error));
}

#[test]
fn det010_execute_local_activity_in_loop_body_is_error() {
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    for (k, _v) in &m {\n        ctx.execute_local_activity_raw(\"a\", serde_json::json!(k)).await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET010")
        .unwrap_or_else(|| panic!("expected DET010, got: {report:?}"));
    assert!(matches!(finding.severity, DetSeverity::Error));
}

// P3.5: committed self-scan (AC7). The <5s success metric holds comfortably
// (~100ms observed) but is deliberately not asserted — CI timing is flaky.

#[test]
fn det010_self_scan_of_harvest_src_is_clean() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let report = autumn_harvest::det_check::check_dir(&dir).expect("src dir must be readable");
    let det010: Vec<_> = report
        .findings
        .iter()
        .filter(|f| f.rule_id == "DET010")
        .collect();
    assert!(
        det010.is_empty(),
        "AC7: crates/autumn-harvest/src must have zero DET010 findings, got: {det010:?}"
    );
}

#[test]
fn det010_finding_carries_metadata() {
    let src = wf(
        "let m: HashMap<String, u64> = HashMap::new();\n    for (k, _v) in &m {\n        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await?;\n    }",
    );
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET010")
        .expect("DET010 finding");
    assert_eq!(finding.workflow_name.as_deref(), Some("test_wf"));
    let loc = finding.location.as_ref().expect("location");
    assert_eq!(loc.file, "test.rs");
    assert!(loc.line > 0);
    assert_ne!(finding.message, "");
    assert!(
        finding.alternative.contains("BTreeMap") || finding.alternative.contains("sort"),
        "alternative must point at BTreeMap or sorted-Vec remediation, got: {}",
        finding.alternative
    );
}

// ── DET011: select! / futures select combinators (issue #799) ─────────────
//
// The det_check twin of guardrail HVG010 (SelectMacro, issue #600). HVG010 is
// the compile-time / catalog id; det_check surfaces the same hazard as DET011
// (DET010 was the prior det_check maximum). Catches BOTH the select MACROS
// (`tokio::select!`, `futures::select!`, `select_biased!`) and the distinctive
// futures combinator FUNCTIONS (`futures::future::select(`, `select_all(`,
// `select_ok(`, `try_select(`). Racing ctx-managed awaitables is always a
// determinism hazard, so DET011 is an Error (no command-aware downgrade).

#[test]
fn det011_flags_tokio_select_macro_as_error() {
    let src = wf(
        "tokio::select! {\n        _ = ctx.timer(\"t\", 60) => {}\n        _ = ctx.wait_for_signal(\"s\") => {}\n    }",
    );
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET011")
        .unwrap_or_else(|| panic!("expected DET011 finding, got: {report:?}"));
    assert!(
        matches!(finding.severity, DetSeverity::Error),
        "select! in a workflow must be an Error, got: {finding:?}"
    );
    assert!(report.has_hard_blockers());
}

#[test]
fn det011_flags_futures_select_macro() {
    let src = wf(
        "futures::select! {\n        a = fut_a.fuse() => {}\n        b = fut_b.fuse() => {}\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET011"),
        "futures::select! must be flagged, got: {report:?}"
    );
}

#[test]
fn det011_flags_select_biased_macro() {
    let src = wf(
        "select_biased! {\n        a = fut_a.fuse() => {}\n        b = fut_b.fuse() => {}\n    }",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET011"),
        "select_biased! must be flagged, got: {report:?}"
    );
}

#[test]
fn det011_select_macro_is_flagged_exactly_once_no_double_count() {
    // A line with a single `tokio::select!` must yield exactly ONE DET011
    // finding. The `select!` and `select_biased!` macro patterns must not both
    // fire on the same line (#980). The engine dedupes per-rule-per-line via
    // `continue 'rules`. This confirms that the boundary guard added no second
    // match.
    for macro_call in [
        "tokio::select! { _ = a => {} }",
        "futures::select! { _ = a => {} }",
        "select! { _ = a => {} }",
        "select_biased! { _ = a => {} }",
    ] {
        let src = wf(macro_call);
        let report = check_source(&src, "test.rs");
        assert_eq!(
            report
                .findings
                .iter()
                .filter(|f| f.rule_id == "DET011")
                .count(),
            1,
            "`{macro_call}` must be flagged exactly once, got: {report:?}"
        );
    }
}

#[test]
fn det011_does_not_flag_macros_whose_name_merely_ends_in_select() {
    // An unrelated macro whose name merely ENDS in `select!` / `select_biased!`
    // must NOT be flagged. The backward path walk absorbs the leading ident
    // bytes into a non-matching path (`sql_select` / `my_select`). That keeps
    // det_check in agreement with the compile-time HVG010 guardrail, which
    // matches macro paths exactly and accepts these (#980).
    for call in [
        "sql_select! { columns }",
        "let _ = my_select!();",
        "let _ = foo_select_biased!();",
    ] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert!(
            !report.findings.iter().any(|f| f.rule_id == "DET011"),
            "`{call}` must NOT be flagged for DET011, got: {report:?}"
        );
    }
}

#[test]
fn det011_does_not_flag_qualified_non_select_macros() {
    // #980 (the qualified-macro-path false positive): a `select!` /
    // `select_biased!` macro under an UNRELATED root path must NOT be flagged.
    // The earlier ident-boundary-only check false-positived on any `::` prefix.
    // The byte before `select!` is `:`, which is not an identifier byte. The
    // full-path match resolves these to paths outside the allowed set. The
    // compile-time HVG010 `visit_macro` leaves them un-flagged the same way.
    for call in [
        "crate::ui::select! { columns }",
        "let _ = my::select_biased! { a };",
        "foo::bar::select! { x }",
        "x::select! { y }",
    ] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert!(
            !report.findings.iter().any(|f| f.rule_id == "DET011"),
            "qualified non-select macro `{call}` must NOT be flagged for DET011, got: {report:?}"
        );
    }
}

#[test]
fn det011_flags_absolute_path_select_macro() {
    // An absolute-path select macro normalizes to `tokio::select` (the single
    // optional leading `::` is stripped, mirroring `visit_macro`'s
    // `path_to_string` ignoring `leading_colon`) and IS flagged, exactly once.
    let src = wf("::tokio::select! { _ = a => {} }");
    let report = check_source(&src, "test.rs");
    let count = report
        .findings
        .iter()
        .filter(|f| f.rule_id == "DET011")
        .count();
    assert_eq!(
        count, 1,
        "`::tokio::select!` must be flagged exactly once (normalized to tokio::select), got: {report:?}"
    );
}

#[test]
fn det011_flags_qualified_future_select_combinator() {
    let src = wf("let _ = futures::future::select(a, b).await;");
    let report = check_source(&src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET011"),
        "futures::future::select(..) combinator must be flagged, got: {report:?}"
    );
}

#[test]
fn det011_flags_short_form_future_select_combinator() {
    // The `use futures::future; future::select(a, b)` short form must be flagged
    // too. The AST macro visitor recognizes `future::select` (#980). A qualified
    // call emits exactly one DET011 finding, even though the short-form pattern
    // is a suffix of it. The engine emits at most one finding per rule per line.
    let src = wf("let _ = future::select(a, b).await;");
    let report = check_source(&src, "test.rs");
    assert_eq!(
        report
            .findings
            .iter()
            .filter(|f| f.rule_id == "DET011")
            .count(),
        1,
        "short-form `future::select(..)` must be flagged exactly once, got: {report:?}"
    );

    let qualified = wf("let _ = futures::future::select(a, b).await;");
    let qreport = check_source(&qualified, "test.rs");
    assert_eq!(
        qreport
            .findings
            .iter()
            .filter(|f| f.rule_id == "DET011")
            .count(),
        1,
        "qualified `futures::future::select(..)` must be flagged exactly once (no double-count), got: {qreport:?}"
    );
}

#[test]
fn det011_does_not_flag_method_or_suffix_forms_of_future_select() {
    // A `.select()` method call and a module whose name merely ends in `future`
    // must NOT be flagged for the `future::select(` pattern. The call-position
    // boundary guard excludes a preceding `.` or identifier char (#980).
    for call in [
        "let _ = x.select();",
        "let _ = builder.select(cols);",
        "let _ = my_future::select(a, b);",
    ] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert!(
            !report.findings.iter().any(|f| f.rule_id == "DET011"),
            "`{call}` must NOT be flagged, got: {report:?}"
        );
    }
}

#[test]
fn det011_flags_bare_distinctive_combinators() {
    for call in ["select_all(v)", "select_ok(v)", "try_select(a, b)"] {
        let src = wf(&format!("let _ = {call}.await;"));
        let report = check_source(&src, "test.rs");
        assert!(
            report.findings.iter().any(|f| f.rule_id == "DET011"),
            "bare `{call}` must be flagged, got: {report:?}"
        );
    }
}

#[test]
fn det011_does_not_flag_qualified_non_futures_combinator_paths() {
    // A qualified call whose full path is outside the futures allowed set must
    // NOT be flagged. det_check now extracts the FULL path ending at the call.
    // It matches that path exactly against the same set as the macro lint's
    // `is_select_combinator_path`. So a same-tail-name helper under a different
    // root is rejected exactly as the compile-time HVG010 guardrail rejects it
    // (#980).
    for call in [
        "let _ = crate::future::select(a, b).await;",
        "let _ = my_dsl::select_all(v);",
        "let _ = foo::try_select(a, b);",
        "let _ = bar::future::select_ok(v);",
    ] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert!(
            !report.findings.iter().any(|f| f.rule_id == "DET011"),
            "qualified non-futures path `{call}` must NOT be flagged, got: {report:?}"
        );
    }
}

#[test]
fn det011_flags_futures_qualified_and_short_form_combinators() {
    // The `futures`-anchored qualified forms and their `future::…` short forms
    // for every distinctive name must all be flagged (#980). Bare
    // `select(` remains unflagged (deliberately not in the allowed set).
    for call in [
        "let _ = futures::future::select(a, b).await;",
        "let _ = future::select(a, b).await;",
        "let _ = futures::future::select_all(v).await;",
        "let _ = future::select_all(v).await;",
        "let _ = futures::future::select_ok(v).await;",
        "let _ = future::select_ok(v).await;",
        "let _ = futures::future::try_select(a, b).await;",
        "let _ = future::try_select(a, b).await;",
    ] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert_eq!(
            report
                .findings
                .iter()
                .filter(|f| f.rule_id == "DET011")
                .count(),
            1,
            "futures combinator `{call}` must be flagged exactly once, got: {report:?}"
        );
    }
    // Bare `select(...)` is deliberately NOT flagged.
    let src = wf("let _ = select(a, b).await;");
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET011"),
        "bare `select(..)` must NOT be flagged, got: {report:?}"
    );
}

#[test]
fn det011_flags_turbofished_combinator_calls() {
    // A turbofish (and defensive whitespace) between the combinator name and the
    // call `(` must NOT hide the call from det_check. The syn-based HVG010 macro
    // lint strips path arguments before matching and DOES hard-block these
    // forms. det_check must too. Otherwise the text pre-check green-lights code
    // that the compile-time guardrail rejects (#980). Each is exactly one DET011
    // finding.
    for call in [
        "let _ = futures::future::select::<_, _>(a, b).await;",
        "let _ = future::select_all::<Vec<_>>(v).await;",
        "let _ = select_all::<Vec<_>>(v).await;",
        "let _ = try_select::<_,_>(a, b).await;",
        "let _ = select_ok::<Vec<Box<T>>>(v).await;",
        "let _ = future::select ::<_, _> (a, b).await;",
    ] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert_eq!(
            report
                .findings
                .iter()
                .filter(|f| f.rule_id == "DET011")
                .count(),
            1,
            "turbofished combinator `{call}` must be flagged exactly once, got: {report:?}"
        );
    }
}

#[test]
fn det011_does_not_flag_turbofished_non_futures_or_method_forms() {
    // The turbofish tolerance must NOT loosen path precision. A qualified call
    // under a non-futures root, or a method call, stays unflagged even WITH a
    // turbofish. This mirrors the macro lint's exact-path matching. Bare
    // `select` has no allowed form (turbofished or not) and stays unflagged.
    for call in [
        "let _ = crate::future::select::<_,_>(a, b).await;",
        "let _ = my_dsl::select_all::<T>(v);",
        "let _ = foo::try_select::<_, _>(a, b);",
        "let _ = bar::future::select_ok::<T>(v);",
        "let _ = x.select_all::<T>();",
        "let _ = q.try_select::<_,_>(a, b);",
        "let _ = select::<_,_>(a, b).await;",
    ] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert!(
            !report.findings.iter().any(|f| f.rule_id == "DET011"),
            "turbofished form `{call}` must NOT be flagged, got: {report:?}"
        );
    }
    // A macro whose name merely ends in `select` is still not a combinator,
    // regardless of any turbofish elsewhere on the line.
    for call in ["sql_select! { foo }", "my_select!(a, b)"] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert!(
            !report.findings.iter().any(|f| f.rule_id == "DET011"),
            "suffix macro `{call}` must NOT be flagged, got: {report:?}"
        );
    }
}

#[test]
fn det011_flags_absolute_futures_combinator_paths() {
    // An absolute path (leading `::`) must be flagged exactly like its relative
    // form. The syn-based HVG010 macro lint's `path_to_string` ignores
    // `leading_colon`, so `::futures::future::select(a, b)` hard-blocks at
    // compile time. det_check must match it too (#980). Turbofished absolute
    // forms are covered too. Each is exactly one DET011 finding.
    for call in [
        "let _ = ::futures::future::select(a, b).await;",
        "let _ = ::futures::future::select_all::<Vec<_>>(v).await;",
    ] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert_eq!(
            report
                .findings
                .iter()
                .filter(|f| f.rule_id == "DET011")
                .count(),
            1,
            "absolute-path combinator `{call}` must be flagged exactly once, got: {report:?}"
        );
    }
}

#[test]
fn det011_does_not_flag_absolute_non_futures_combinator_paths() {
    // Stripping the leading `::` must NOT make a non-futures absolute path
    // match. Normalizing `::my_dsl::select_all` yields `my_dsl::select_all`. It
    // is not an allowed combinator path, so it stays unflagged. This mirrors the
    // macro lint's exact-path matching.
    for call in [
        "let _ = ::my_dsl::select_all(v);",
        "let _ = ::crate::future::select(a, b).await;",
    ] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert!(
            !report.findings.iter().any(|f| f.rule_id == "DET011"),
            "absolute non-futures path `{call}` must NOT be flagged, got: {report:?}"
        );
    }
}

#[test]
fn det011_does_not_flag_method_call_forms_of_combinators() {
    // Method calls (`.select_all()`, `.try_select(..)`) are NOT the futures
    // free-function combinators. They must not be flagged. This mirrors the
    // structural exclusion of method-call receivers in the AST visitor (#799).
    for call in [
        "let _ = x.select_all();",
        "let _ = q.try_select(a, b);",
        "let _ = builder.select_ok(cols);",
    ] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert!(
            !report.findings.iter().any(|f| f.rule_id == "DET011"),
            "method-call form `{call}` must NOT be flagged, got: {report:?}"
        );
    }
    // A free-function call and the qualified plain-select combinator MUST still
    // be flagged.
    for call in [
        "let _ = select_all(v).await;",
        "let _ = futures::future::select(a, b).await;",
    ] {
        let src = wf(call);
        let report = check_source(&src, "test.rs");
        assert!(
            report.findings.iter().any(|f| f.rule_id == "DET011"),
            "free-function combinator `{call}` must be flagged, got: {report:?}"
        );
    }
}

#[test]
fn det011_does_not_flag_unrelated_code() {
    // A clean workflow using the sanctioned alternatives — zero DET011.
    let src = wf(
        "ctx.execute_activity_raw(\"a\", serde_json::json!(1), \"q\").await?;\n    let _ = ctx.race().activity_raw(\"b\", serde_json::json!(2), \"q\");",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET011"),
        "clean workflow must not be flagged, got: {report:?}"
    );
}

#[test]
fn det011_suppression_is_honored_and_reported() {
    let src = "#[workflow]\nasync fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {\n    // harvest-suppress: DET011 \"replay fixture proves this biased select is safe\"\n    let _ = futures::future::select(a, b).await;\n    Ok(())\n}\n";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET011"),
        "suppressed DET011 must not produce a finding, got: {report:?}"
    );
    assert!(
        report
            .suppressions
            .iter()
            .any(|s| s.rule_id == "DET011" && !s.reason.is_empty()),
        "DET011 suppression must be echoed into report.suppressions, got: {report:?}"
    );
}

#[test]
fn det011_activity_bodies_are_never_flagged() {
    // AC6: select! and the futures combinators inside an #[activity] body are
    // never flagged — activities may race freely.
    let src = act(
        "tokio::select! {\n        _ = std::future::ready(()) => {}\n    }\n    let _ = futures::future::select(a, b).await;",
    );
    let report = check_source(&src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET011"),
        "activity bodies must never be flagged for DET011, got: {report:?}"
    );
}

#[test]
fn det011_finding_carries_metadata_and_names_race_alternative() {
    let src = wf("let _ = futures::future::select(a, b).await;");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET011")
        .expect("DET011 finding");
    assert_eq!(finding.workflow_name.as_deref(), Some("test_wf"));
    let loc = finding.location.as_ref().expect("location");
    assert_eq!(loc.file, "test.rs");
    assert!(loc.line > 0);
    assert_ne!(finding.message, "");
    assert!(
        finding.alternative.contains("ctx.race()"),
        "alternative must point at ctx.race(), got: {}",
        finding.alternative
    );
}

#[test]
fn det011_self_scan_of_harvest_src_is_clean() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let report = autumn_harvest::det_check::check_dir(&dir).expect("src dir must be readable");
    let det011: Vec<_> = report
        .findings
        .iter()
        .filter(|f| f.rule_id == "DET011")
        .collect();
    assert!(
        det011.is_empty(),
        "crates/autumn-harvest/src must have zero DET011 findings, got: {det011:?}"
    );
}

// ── Transitive reachability (issue #778, one first-party hop) ──────────────
//
// A `#[workflow]` body may call a first-party helper that holds a hard-blocker
// call. That call must be flagged, naming both the offending site and the
// workflow entry point. The boundary mirrors #386: activity callees, method
// calls, and two-hop chains are NOT covered.

#[test]
fn transitive_same_file_flags_helper_violation() {
    let src = "\
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _t = bad_time_helper();
    Ok(())
}

fn bad_time_helper() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a Utc::now() inside a first-party helper called from a workflow must be flagged, got: {report:?}"
    );
    assert!(report.has_hard_blockers());
}

#[test]
fn transitive_two_hop_is_not_flagged() {
    // workflow -> helper_a (clean) -> helper_b (violation): one hop only, so
    // helper_b must NOT be reached.
    let src = "\
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    helper_a();
    Ok(())
}

fn helper_a() {
    helper_b();
}

fn helper_b() {
    let _ = chrono::Utc::now();
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a two-hop violation must NOT be flagged (one hop only), got: {report:?}"
    );
}

#[test]
fn transitive_activity_callee_is_not_flagged() {
    // A workflow calling an #[activity] free function whose body reads the clock
    // must NOT be flagged — activities may be non-deterministic by design.
    let src = "\
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _ = do_side_effect();
    Ok(())
}

#[activity(start_to_close = \"30s\")]
async fn do_side_effect() -> Result<i64, String> {
    Ok(chrono::Utc::now().timestamp())
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "an #[activity] callee must never be scanned via reachability, got: {report:?}"
    );
}

#[test]
fn transitive_method_call_helper_is_not_resolved() {
    // `x.helper()` is a method call; even though a free `helper` with a violation
    // exists, the method call must NOT resolve to it.
    let src = "\
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _ = thing.helper();
    Ok(())
}

fn helper() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a method call must not resolve to a same-named free helper, got: {report:?}"
    );
}

#[test]
fn transitive_clean_helper_produces_no_finding() {
    let src = "\
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _ = pure_helper(2);
    Ok(())
}

fn pure_helper(x: i64) -> i64 {
    x * 2
}
";
    let report = check_source(src, "test.rs");
    assert!(
        report.findings.is_empty(),
        "a violation-free helper must produce no finding, got: {report:?}"
    );
}

#[test]
fn transitive_cross_file_via_check_dir_is_not_resolved_same_module_only() {
    // BOUNDARY (issue #778): the workflow lives in file A and calls a
    // first-party helper defined in file B. Reaching it requires a `use` import
    // the line-based scanner cannot see. Under same-module-only resolution the
    // cross-file helper is deliberately NOT resolved. That is a documented safe
    // false-negative. Cross-module name resolution flagged innocent code under a
    // same-named helper, and never resolving cross-module ends that family of
    // false positives for a CI gate. #386 is body-only and also misses these
    // transitive skips; the backstop is runtime replay (`WorkflowReplayer` / live
    // `HistoryMatcher`) plus manual review, not #386.
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("a.rs"),
        "\
#[workflow]
async fn cross_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _ = shared_time();
    Ok(())
}
",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("b.rs"),
        "\
pub fn shared_time() -> i64 {
    chrono::Utc::now().timestamp()
}
",
    )
    .unwrap();

    let report = autumn_harvest::det_check::check_dir(dir.path()).expect("check_dir");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a cross-file helper must NOT be resolved (same-module-only); documented \
         safe false-negative, got: {report:?}"
    );
}

// ── Success metric: 14-workflow fixture (7 classes x {direct, one-hop}) ────

/// Builds a single source containing, for each of 7 hard-blocker rule classes,
/// a direct-in-body workflow, a transitive (helper-reachable) workflow, and the
/// offending helper.
fn fourteen_workflow_fixture() -> String {
    use std::fmt::Write as _;
    // (violation-expression, rule_id)
    let classes = [
        ("let _ = chrono::Utc::now();", "DET001"),
        ("let _: u64 = rand::random();", "DET002"),
        ("let _ = uuid::Uuid::new_v4();", "DET003"),
        ("let _ = std::env::var(\"X\");", "DET004"),
        (
            "tokio::time::sleep(std::time::Duration::from_secs(1)).await;",
            "DET006",
        ),
        ("tokio::spawn(async {});", "DET007"),
        ("let _ = std::fs::read(\"/tmp/x\");", "DET008"),
    ];
    let mut src = String::new();
    for (i, (violation, _)) in classes.iter().enumerate() {
        // direct-in-body workflow
        let _ = write!(
            src,
            "#[workflow]\nasync fn wf_direct_{i}(ctx: &WorkflowContext) -> Result<(), String> {{\n    {violation}\n    Ok(())\n}}\n\n"
        );
        // transitive workflow (calls the helper)
        let _ = write!(
            src,
            "#[workflow]\nasync fn wf_via_{i}(ctx: &WorkflowContext) -> Result<(), String> {{\n    bad_helper_{i}();\n    Ok(())\n}}\n\n"
        );
        // offending helper
        let _ = write!(src, "fn bad_helper_{i}() {{\n    {violation}\n}}\n\n");
    }
    src
}

#[test]
fn fourteen_fixture_flags_all_direct_and_transitive() {
    let src = fourteen_workflow_fixture();
    let report = check_source(&src, "fixture.rs");
    let expected = [
        "DET001", "DET002", "DET003", "DET004", "DET006", "DET007", "DET008",
    ];

    for rule in expected {
        let count = report.findings.iter().filter(|f| f.rule_id == rule).count();
        assert_eq!(
            count, 2,
            "{rule} must be flagged exactly twice (direct + transitive), got {count}: {report:?}"
        );
    }

    // Exactly 14 findings, no false positives on the fixture.
    let total = report
        .findings
        .iter()
        .filter(|f| expected.contains(&f.rule_id))
        .count();
    assert_eq!(total, 14, "expected 14 findings, got: {report:?}");
    assert_eq!(
        report.findings.len(),
        14,
        "fixture must produce zero false-positive findings beyond the 14 expected, got: {report:?}"
    );

    // The 7 helper-reachable (transitive) violations must be exactly the ones
    // the macro lint + body scanner miss — 100% via_helper coverage.
    let transitive = report
        .findings
        .iter()
        .filter(|f| f.via_helper.is_some())
        .count();
    let direct = report
        .findings
        .iter()
        .filter(|f| f.via_helper.is_none())
        .count();
    assert_eq!(
        transitive, 7,
        "all 7 transitive violations must be flagged, got: {report:?}"
    );
    assert_eq!(
        direct, 7,
        "all 7 direct violations must be flagged, got: {report:?}"
    );
}

// ── Finding metadata: via_helper, column, serde (issue #778) ──────────────

#[test]
fn transitive_finding_names_helper_and_entry_point() {
    let src = "\
#[workflow]
async fn entry_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _t = bad_time_helper();
    Ok(())
}

fn bad_time_helper() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .expect("DET001 finding");
    assert_eq!(
        finding.workflow_name.as_deref(),
        Some("entry_wf"),
        "a transitive finding names the workflow entry point"
    );
    assert_eq!(
        finding.via_helper.as_deref(),
        Some("bad_time_helper"),
        "a transitive finding names the offending helper"
    );
    // The location must be inside the helper, not the workflow body.
    let loc = finding.location.as_ref().expect("location");
    assert_eq!(
        loc.line, 8,
        "location must be the offending line in the helper"
    );
}

#[test]
fn direct_finding_has_no_via_helper() {
    let src = wf("let _t = std::time::SystemTime::now();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap();
    assert!(
        finding.via_helper.is_none(),
        "a direct-in-body finding must not carry via_helper"
    );
}

#[test]
fn finding_carries_column() {
    // The pattern `SystemTime::now()` starts at a positive column.
    let src = wf("let _t = std::time::SystemTime::now();");
    let report = check_source(&src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap();
    let loc = finding.location.as_ref().expect("location");
    assert!(loc.col > 0, "column must be > 0, got: {}", loc.col);
}

#[test]
fn report_serializes_to_json() {
    let src = "\
#[workflow]
async fn entry_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _t = bad_time_helper();
    // harvest-suppress: DET003 \"seed comes from input\"
    let _id = uuid::Uuid::new_v4();
    Ok(())
}

fn bad_time_helper() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    let json =
        autumn_harvest::serde_json::to_string(&report).expect("report must serialize to JSON");
    let value: autumn_harvest::serde_json::Value =
        autumn_harvest::serde_json::from_str(&json).expect("JSON must parse");

    let findings = value["findings"].as_array().expect("findings array");
    assert_ne!(findings.len(), 0);
    let det001 = findings
        .iter()
        .find(|f| f["rule_id"] == "DET001")
        .expect("DET001 in JSON");
    assert_eq!(det001["severity"], "error", "severity serializes lowercase");
    assert!(det001["location"]["col"].as_u64().unwrap() > 0);
    assert_eq!(det001["via_helper"], "bad_time_helper");

    // A suppression is echoed into the machine-readable output.
    let sups = value["suppressions"]
        .as_array()
        .expect("suppressions array");
    assert!(sups.iter().any(|s| s["rule_id"] == "DET003"));
}

// ── Review hardening (#778): compile_fail exclusion + zero-FP shadowing ─────

/// A minimal `#[workflow]` whose body reads the wall clock (DET001 hard
/// blocker). It stays a single-line `\n`-escaped literal. The scanner then
/// fully strips this module-level const (file brace-depth 0) and does not lex
/// its content as code. A bare `det-check .` self-scan must stay clean. The
/// line-based lexer does not track cross-line string literals.
const WF_UTC: &str = "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\n    let _ = chrono::Utc::now();\n    Ok(())\n}\n";

// AC8: a bare repo-root scan must exclude the deliberately-broken
// `compile_fail/` trybuild fixtures. They are not real workflow source. They
// carry committed `.stderr` snapshots that must not be edited.
#[test]
fn check_dir_excludes_compile_fail_fixtures() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cf = dir.path().join("compile_fail");
    std::fs::create_dir_all(&cf).unwrap();
    std::fs::write(cf.join("bad.rs"), WF_UTC).unwrap();
    let real = dir.path().join("real");
    std::fs::create_dir_all(&real).unwrap();
    std::fs::write(real.join("wf.rs"), WF_UTC).unwrap();

    let report = check_dir(dir.path()).expect("check_dir");
    let det001: Vec<_> = report
        .findings
        .iter()
        .filter(|f| f.rule_id == "DET001")
        .collect();
    assert_eq!(
        det001.len(),
        1,
        "only real/ must be scanned; compile_fail/ must be excluded, got: {report:?}"
    );
    let file = &det001[0].location.as_ref().unwrap().file;
    assert!(
        file.contains("real"),
        "finding must be from real/, got: {file}"
    );
    assert!(
        !file.contains("compile_fail"),
        "compile_fail/ must be excluded, got: {file}"
    );
}

// `check_dir` must also skip `target/` and hidden (`.`) directories.
#[test]
fn check_dir_skips_target_and_hidden_dirs() {
    let dir = tempfile::tempdir().expect("tempdir");
    for sub in ["target", ".hidden"] {
        let d = dir.path().join(sub);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("gen.rs"), WF_UTC).unwrap();
    }
    let real = dir.path().join("real");
    std::fs::create_dir_all(&real).unwrap();
    std::fs::write(real.join("wf.rs"), WF_UTC).unwrap();

    let report = check_dir(dir.path()).expect("check_dir");
    let det001: Vec<_> = report
        .findings
        .iter()
        .filter(|f| f.rule_id == "DET001")
        .collect();
    assert_eq!(
        det001.len(),
        1,
        "target/ and .hidden/ must be skipped; only real/ scanned, got: {report:?}"
    );
    assert!(det001[0].location.as_ref().unwrap().file.contains("real"));
}

// Zero false positives: a call bound to a fn-pointer PARAMETER of the same name
// must NOT resolve to a same-named first-party free helper. #386 excludes
// function pointers. Reproducer A.
#[test]
fn fn_pointer_param_call_is_not_resolved_to_free_helper() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext, transform: fn(i64) -> i64) -> Result<(), String> {
    let _ = transform(5);
    Ok(())
}

fn transform(n: i64) -> i64 {
    chrono::Utc::now().timestamp() + n
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a fn-pointer parameter call must not resolve to a same-named free helper, got: {report:?}"
    );
}

// Zero false positives: a call bound to a LOCAL closure of the same name must
// NOT resolve to a same-named first-party free helper. #386 excludes
// closures. Reproducer B.
#[test]
fn local_closure_call_is_not_resolved_to_free_helper() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    let compute = |x: i64| x + 1;
    let _ = compute(5);
    Ok(())
}

fn compute(n: i64) -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a local closure call must not resolve to a same-named free helper, got: {report:?}"
    );
}

// Zero-FP guard: shadowing must NOT suppress a genuinely-reached helper of a
// DIFFERENT name. A real transitive violation is still flagged when the
// workflow also binds unrelated locals/params.
#[test]
fn shadowing_does_not_suppress_a_genuinely_reached_helper() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext, transform: fn(i64) -> i64) -> Result<(), String> {
    let compute = |x: i64| x + 1;
    let _ = transform(compute(1));
    let _ = bad_time();
    Ok(())
}

fn bad_time() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| panic!("bad_time() must still be flagged, got: {report:?}"));
    assert_eq!(finding.via_helper.as_deref(), Some("bad_time"));
}

// ── Source-order shadow tracking (issue #778) ──────────────────────────────

// Rust resolves a call that PRECEDES a later same-name `let` binding to the
// FREE helper, because the binding is not yet in scope. The whole-body shadow
// set wrongly suppressed it. Source-order tracking restores the genuine
// transitive violation. AC4 coverage.
#[test]
fn pre_shadow_call_resolves_to_free_helper_not_the_later_binding() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _ = bad();
    let bad = |x: i64| x + 1;
    let _ = bad(5);
    Ok(())
}

fn bad() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!("the pre-shadow bad() call must resolve to the free helper, got: {report:?}")
        });
    assert_eq!(finding.via_helper.as_deref(), Some("bad"));
}

// Documented safe-direction residual FN. Source-order tracking is not full
// scope-awareness. A shadow bound in an inner/sibling block that CLOSED before
// an outer call still suppresses that call. Rust would resolve the outer call
// to the free helper. So this is an accepted false-negative, never a
// false-positive. Pinned so the residual is explicit.
#[test]
fn block_confined_shadow_before_call_is_a_documented_false_negative() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    { let bad = 5; let _ = bad; }
    let _ = bad();
    Ok(())
}

fn bad() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "documented safe-direction FN: an already-closed inner-block shadow \
         before the call still suppresses it (source-order, not scope-aware), got: {report:?}"
    );
}

// ── Column-aware same-line `let` shadow (issue #778) ───────────────────────

// A same-line `let helper = ...; helper();` binds the local BEFORE the call, so
// Rust resolves the call to the local closure. A same-named free helper has a
// violation. Line-granular source-order tracking kept flagging this, because
// the binding and the call share a line. Column-awareness fixes the FP: the
// call comes after the binding's `;` → NO finding.
#[test]
fn same_line_let_binding_before_call_is_suppressed() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    let helper = || 0; helper();
    Ok(())
}

fn helper() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a same-line `let helper = ...; helper();` binds before the call, so the \
         call resolves to the local closure, not the free helper, got: {report:?}"
    );
}

// The inverse: a same-line call that PRECEDES its `let bad` binding is not yet
// in scope. Rust resolves it to the free `fn bad`, a genuine violation. Column
// awareness must NOT over-suppress a pre-shadow call on the same line as its
// later binding. It stays flagged.
#[test]
fn same_line_call_before_let_binding_is_still_flagged() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _ = bad(); let bad = || 0;
    Ok(())
}

fn bad() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!(
                "a same-line call BEFORE its `let bad` binding must resolve to the \
                 free helper (binding not yet in scope), got: {report:?}"
            )
        });
    assert_eq!(finding.via_helper.as_deref(), Some("bad"));
}

// A same-line self-referencing `let bad = bad();` — the RHS call runs before the
// binding is in scope, so it resolves to the free `fn bad`. Column-awareness
// (the RHS call precedes the statement-terminating `;`) must keep this flagged
// rather than introducing a new false-negative.
#[test]
fn same_line_self_referencing_let_rhs_call_is_still_flagged() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    let bad = bad();
    Ok(())
}

fn bad() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!("the RHS `bad()` of `let bad = bad();` must resolve to the free helper, got: {report:?}")
        });
    assert_eq!(finding.via_helper.as_deref(), Some("bad"));
}

// ── check_paths — cross-path index, dedup, symlinks, non-UTF8 ───────────────

// BOUNDARY (issue #778): the changed-files CI pattern `det-check
// f1.rs f2.rs` passes each file as a SEPARATE argument. `check_paths` still
// collects them into a single shared index. The dedup / symlink / non-UTF-8
// robustness tests below rely on it. But bare helper calls resolve
// same-module ONLY. So a cross-file transitive helper is NOT resolved, a
// documented safe false-negative. Cross-module name resolution
// flagged innocent code under a same-named helper. Never resolving cross-module
// ends that family of false positives. For a CI gate a false positive on
// innocent code is the worse outcome.
#[test]
fn check_paths_cross_file_helper_is_not_resolved_same_module_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = dir.path().join("a.rs");
    let b = dir.path().join("b.rs");
    std::fs::write(
        &a,
        "\
#[workflow]
async fn cross_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _ = shared_time();
    Ok(())
}
",
    )
    .unwrap();
    std::fs::write(
        &b,
        "\
pub fn shared_time() -> i64 {
    chrono::Utc::now().timestamp()
}
",
    )
    .unwrap();

    let report = check_paths(&[a.as_path(), b.as_path()]).expect("check_paths");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a cross-file helper across two FILE args must NOT be resolved \
         (same-module-only); documented safe false-negative, got: {report:?}"
    );
}

// Overlapping arguments must not double-count: the same file passed twice, or a
// directory plus a file inside it, yields exactly one finding.
#[test]
fn check_paths_dedups_overlapping_args() {
    let dir = tempfile::tempdir().expect("tempdir");
    let f = dir.path().join("wf.rs");
    std::fs::write(&f, WF_UTC).unwrap();

    let same_twice = check_paths(&[f.as_path(), f.as_path()]).expect("check_paths");
    assert_eq!(
        same_twice
            .findings
            .iter()
            .filter(|x| x.rule_id == "DET001")
            .count(),
        1,
        "the same file passed twice must yield one finding, got: {same_twice:?}"
    );

    let dir_and_file = check_paths(&[dir.path(), f.as_path()]).expect("check_paths");
    assert_eq!(
        dir_and_file
            .findings
            .iter()
            .filter(|x| x.rule_id == "DET001")
            .count(),
        1,
        "a directory plus a file inside it must yield one finding, got: {dir_and_file:?}"
    );
}

// A directory symlink (here self-referential) must NOT be descended: the scan
// must terminate and the real file must be scanned exactly once.
#[cfg(unix)]
#[test]
fn check_paths_does_not_follow_directory_symlinks() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("real.rs"), WF_UTC).unwrap();
    // A self-referential directory symlink would recurse forever if followed.
    std::os::unix::fs::symlink(dir.path(), dir.path().join("loop")).unwrap();

    let report = check_paths(&[dir.path()]).expect("scan must complete without following the loop");
    assert_eq!(
        report
            .findings
            .iter()
            .filter(|f| f.rule_id == "DET001")
            .count(),
        1,
        "the symlinked dir must not be descended (real.rs scanned once), got: {report:?}"
    );
}

// A symlink passed as a TOP-LEVEL path argument (a file symlink) must NOT be
// followed — mirroring the nested no-follow behavior. Following it would lint the
// target file, which may live outside the requested tree (issue #778).
#[cfg(unix)]
#[test]
fn check_paths_does_not_follow_a_top_level_symlink_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let real = dir.path().join("real.rs");
    std::fs::write(&real, WF_UTC).unwrap();
    let link = dir.path().join("link.rs");
    std::os::unix::fs::symlink(&real, &link).unwrap();

    let report = check_paths(&[link.as_path()]).expect("scan must complete");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a top-level symlink FILE arg must be skipped, not followed to its \
         target (which may be out of tree), got: {report:?}"
    );
}

// A symlink to a DIRECTORY passed as a top-level path argument must NOT be
// walked. Following it could pull out-of-tree contents into the report. That
// contradicts the documented no-follow behavior (issue #778).
#[cfg(unix)]
#[test]
fn check_paths_does_not_follow_a_top_level_symlink_dir() {
    let root = tempfile::tempdir().expect("tempdir");
    let realdir = root.path().join("realdir");
    std::fs::create_dir(&realdir).unwrap();
    std::fs::write(realdir.join("wf.rs"), WF_UTC).unwrap();
    let linkdir = root.path().join("linkdir");
    std::os::unix::fs::symlink(&realdir, &linkdir).unwrap();

    let report = check_paths(&[linkdir.as_path()]).expect("scan must complete");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a top-level symlink DIR arg must be skipped, not walked into \
         out-of-tree contents, got: {report:?}"
    );
}

// Regression: real (non-symlink) file and directory arguments must still be
// scanned/walked normally after the top-level symlink guard.
#[test]
fn check_paths_still_scans_real_file_and_dir_args() {
    let dir = tempfile::tempdir().expect("tempdir");
    let f = dir.path().join("wf.rs");
    std::fs::write(&f, WF_UTC).unwrap();
    let file_report = check_paths(&[f.as_path()]).expect("check_paths");
    assert_eq!(
        file_report
            .findings
            .iter()
            .filter(|x| x.rule_id == "DET001")
            .count(),
        1,
        "a real file arg must still be scanned, got: {file_report:?}"
    );

    let subdir = tempfile::tempdir().expect("tempdir");
    std::fs::write(subdir.path().join("wf.rs"), WF_UTC).unwrap();
    let dir_report = check_paths(&[subdir.path()]).expect("check_paths");
    assert_eq!(
        dir_report
            .findings
            .iter()
            .filter(|x| x.rule_id == "DET001")
            .count(),
        1,
        "a real dir arg must still be walked, got: {dir_report:?}"
    );
}

// A walk skips a non-UTF-8 `.rs` file with a warning. It must not abort the
// whole scan, and the clean file is still analyzed.
#[test]
fn check_paths_skips_non_utf8_file_and_continues() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("clean.rs"), WF_UTC).unwrap();
    std::fs::write(dir.path().join("bad.rs"), [0xff, 0xfe, 0x00, 0x80]).unwrap();

    let report = check_paths(&[dir.path()]).expect("scan must complete despite a non-UTF8 file");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET001"),
        "the clean file must still be analyzed, got: {report:?}"
    );
}

// A missing top-level path argument is a real usage error (surfaced), distinct
// from a per-file read error mid-walk (skipped).
#[test]
fn check_paths_errors_on_a_missing_top_level_path() {
    let result = check_paths(&[std::path::Path::new("/nonexistent/definitely/not/here.rs")]);
    assert!(
        result.is_err(),
        "a missing top-level path must surface a read error"
    );
}

// ── Additional coverage — transitive structural rule, exacts ────────────────

// A STRUCTURAL rule (DET010) reached through a first-party helper must be
// attributed with `via_helper`. This proves that the full rule set, not just
// the substring classes, applies to reachable helper bodies.
#[test]
fn transitive_helper_det010_is_flagged_via_helper() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    fan_out_all(ctx).await;
    Ok(())
}

async fn fan_out_all(ctx: &WorkflowContext) {
    let m: HashMap<String, u64> = HashMap::new();
    for (k, _v) in &m {
        ctx.execute_activity_raw(\"a\", serde_json::json!(k), \"q\").await;
    }
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET010")
        .unwrap_or_else(|| panic!("expected a transitive DET010 finding, got: {report:?}"));
    assert_eq!(finding.workflow_name.as_deref(), Some("wf"));
    assert_eq!(finding.via_helper.as_deref(), Some("fan_out_all"));
    assert!(matches!(finding.severity, DetSeverity::Error));
}

// Exact column: `Timestamp::now()` in `let _t = jiff::Timestamp::now();` starts at
// column 18 (after `let _t = chrono::`).
#[test]
fn finding_column_is_exact() {
    let src = "#[workflow]\nasync fn wf(ctx: &WorkflowContext) -> Result<(), String> {\nlet _t = chrono::Utc::now();\nOk(())\n}\n";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap();
    let loc = finding.location.as_ref().expect("location");
    assert_eq!(loc.line, 3, "the violation is on line 3");
    assert_eq!(
        loc.col, 18,
        "`Utc::now()` starts at column 18, got: {}",
        loc.col
    );
}

// One bad helper reached by TWO workflows yields two findings with DISTINCT
// workflow_name, both attributed to the same helper.
#[test]
fn one_bad_helper_reached_by_two_workflows_yields_two_findings() {
    let src = "\
#[workflow]
async fn wf_a(ctx: &WorkflowContext) -> Result<(), String> {
    bad();
    Ok(())
}

#[workflow]
async fn wf_b(ctx: &WorkflowContext) -> Result<(), String> {
    bad();
    Ok(())
}

fn bad() {
    let _ = chrono::Utc::now();
}
";
    let report = check_source(src, "test.rs");
    let det001: Vec<_> = report
        .findings
        .iter()
        .filter(|f| f.rule_id == "DET001")
        .collect();
    assert_eq!(
        det001.len(),
        2,
        "one helper, two entry points, got: {report:?}"
    );
    let names: std::collections::HashSet<_> = det001
        .iter()
        .filter_map(|f| f.workflow_name.as_deref())
        .collect();
    assert!(
        names.contains("wf_a") && names.contains("wf_b"),
        "both entry workflows must be named, got: {names:?}"
    );
    assert!(
        det001
            .iter()
            .all(|f| f.via_helper.as_deref() == Some("bad")),
        "both findings must be attributed to the helper, got: {report:?}"
    );
}

// A `harvest-suppress` comment INSIDE a transitively-reached helper body is
// honored, and echoed into `suppressions` with the helper location.
#[test]
fn suppression_inside_transitive_helper_is_honored() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    helper();
    Ok(())
}

fn helper() {
    // harvest-suppress: DET001 \"seed comes from input\"
    let _ = chrono::Utc::now();
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a suppression inside the reached helper must suppress the finding, got: {report:?}"
    );
    let sup = report
        .suppressions
        .iter()
        .find(|s| s.rule_id == "DET001")
        .unwrap_or_else(|| panic!("suppression must be echoed, got: {report:?}"));
    assert_ne!(sup.reason, "");
    // Location is inside the helper (line 9 of this fixture).
    assert_eq!(
        sup.location.line, 9,
        "suppression location is in the helper"
    );
}

// ── module-scoped workflows (issue #778) ───────────────────────────────────
// A `#[workflow]` declared inside a Rust module (`mod name { … }`, including
// nested modules) is a valid entry point. It MUST be scanned for direct and
// one-hop transitive violations, exactly like a top-level workflow. The #386
// method-exclusion boundary (impl/trait method bodies are not free helpers)
// must remain intact.

#[test]
fn module_scoped_workflow_direct_violation_is_flagged() {
    let src = "\
mod workflows {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn nested(ctx: &WorkflowContext) -> Result<(), String> {
        let _ = chrono::Utc::now();
        Ok(())
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a direct violation inside a module-scoped #[workflow] must be flagged, got: {report:?}"
    );
    assert!(report.has_hard_blockers());
}

#[test]
fn module_scoped_workflow_transitive_helper_violation_is_flagged() {
    let src = "\
mod workflows {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn nested(ctx: &WorkflowContext) -> Result<(), String> {
        stamp();
        Ok(())
    }
    fn stamp() {
        let _ = chrono::Utc::now();
    }
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!(
                "transitive violation in a module-scoped helper must be flagged, got: {report:?}"
            )
        });
    assert_eq!(
        finding.via_helper.as_deref(),
        Some("stamp"),
        "the finding must be attributed to the module-scope helper via `via_helper`, got: {report:?}"
    );
}

#[test]
fn module_scoped_activity_violation_is_not_flagged() {
    // NEGATIVE guard: a module-nested #[activity] may read the clock — its body
    // must never be scanned, at any nesting.
    let src = "\
mod acts {
    use autumn_harvest::prelude::*;
    #[activity(start_to_close = \"30s\")]
    pub async fn nested_act(_ctx: &ActivityContext) -> Result<(), String> {
        let _ = chrono::Utc::now();
        Ok(())
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a module-nested #[activity] must never be scanned, got: {report:?}"
    );
}

#[test]
fn impl_method_callee_is_not_resolved_as_helper() {
    // NEGATIVE guard (#386 boundary): a `#[workflow]` calling an inherent /
    // associated METHOD whose body reads the clock must NOT be flagged. Methods
    // inside `impl` blocks are not free-function helpers. They are never indexed
    // or resolved. Covers both `self.foo()` and `Type::foo()` dispatch.
    let src = "\
#[workflow]
async fn test_wf(ctx: &WorkflowContext) -> Result<(), String> {
    let clock = Clock;
    let _ = clock.stamp();
    let _ = Clock::stamp_assoc();
    Ok(())
}

struct Clock;

impl Clock {
    fn stamp(&self) -> i64 {
        chrono::Utc::now().timestamp()
    }
    fn stamp_assoc() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "an impl-method callee must never be indexed or resolved as a free helper, got: {report:?}"
    );
}

#[test]
fn nested_module_workflow_direct_violation_is_flagged() {
    // A workflow two module levels deep must still be scanned.
    let src = "\
mod a {
    mod b {
        use autumn_harvest::prelude::*;
        #[workflow]
        pub async fn deep(ctx: &WorkflowContext) -> Result<(), String> {
            let _ = chrono::Utc::now();
            Ok(())
        }
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a workflow nested two modules deep must be flagged, got: {report:?}"
    );
}

#[test]
fn module_scoped_det010_hashmap_iteration_is_flagged() {
    // The bespoke DET010 pass shares the same body-extraction path, so a
    // module-scoped workflow's HashMap-iteration hazard must also be caught.
    let src = "\
mod workflows {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn nested(ctx: &WorkflowContext) -> Result<(), String> {
        let mut m: HashMap<String, u64> = HashMap::new();
        for x in m.iter() {
            ctx.execute_activity_raw(\"a\", serde_json::json!(1), \"q\").await?;
        }
        Ok(())
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        report.findings.iter().any(|f| f.rule_id == "DET010"),
        "a module-scoped workflow's DET010 hazard must be flagged, got: {report:?}"
    );
}

// ── scope-aware same-name helper resolution (issue #778) ───────────────────
//
// When two plain free helpers share an identifier, the caller's own same-module
// sibling is the Rust-correct resolution target. A same-file-but-different-module
// definition is NOT preferred. A bare call in a child module does not reach a
// parent/sibling-module helper without a `use`, and this text-level analysis
// cannot see a `use`. So that case, like any other undisambiguable one, is
// skipped: a safe false-negative, never a false-positive.

#[test]
fn same_module_helper_resolves_over_unrelated_same_name() {
    // A workflow in `mod a` calling a bare `stamp()` must resolve to its OWN
    // module sibling `a::stamp`, which reads the clock. An unrelated `b::stamp`
    // of the same name exists. Rust resolves the bare call the same way. The old
    // code marked the shared name globally ambiguous. It skipped the reachable
    // hard-blocker in `a::stamp` (false negative).
    let src = "\
mod a {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        let _ = stamp();
        Ok(())
    }
    fn stamp() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
mod b {
    fn stamp() -> String {
        String::new()
    }
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!(
                "the same-module sibling `a::stamp` must resolve and flag DET001, got: {report:?}"
            )
        });
    assert_eq!(
        finding.via_helper.as_deref(),
        Some("stamp"),
        "the finding must be attributed to the caller's in-scope `stamp`, got: {report:?}"
    );
    assert_eq!(finding.workflow_name.as_deref(), Some("wf"));
}

#[test]
fn same_file_different_module_helper_is_not_resolved() {
    // FALSE-POSITIVE fix (issue #778): a workflow in a child module does a bare
    // `helper()`. Its real target is a `use`-imported helper from ANOTHER file
    // (`crate::pure::helper`, clean). An UNRELATED `fn helper()` at the
    // workflow file's root reads the clock. A bare call in `mod inner` does NOT
    // resolve to a parent-module (file-root) helper without a `use`. This
    // text-level analysis cannot see the `use`. So the call is ambiguous and
    // skipped. Resolving it to the root helper's hard-blocker would be a false
    // positive that could fail CI on innocent code.
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("a.rs"),
        "\
mod inner {
    use autumn_harvest::prelude::*;
    use crate::pure::helper;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        let _ = helper();
        Ok(())
    }
}
fn helper() -> i64 {
    chrono::Utc::now().timestamp()
}
",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pure.rs"),
        "\
pub fn helper() -> i64 {
    0
}
",
    )
    .unwrap();

    let report = check_dir(dir.path()).expect("check_dir");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a same-file-but-different-module `helper` must NOT be resolved (the real \
         target is a `use`-imported helper); the root helper's violation is not \
         reachable from the workflow, got: {report:?}"
    );
}

#[test]
fn aliased_import_bare_call_is_not_resolved_to_root_helper_same_module_only() {
    // FALSE-POSITIVE fix (issue #778): a workflow in `mod inner` does a bare
    // `helper()`. Its real target is an ALIASED `use`-imported helper from
    // ANOTHER file (`use crate::pure_helper as helper;`, clean). An UNRELATED
    // `fn helper()` at the workflow file's root reads the clock. It is the ONLY
    // definition of the name `helper` in the tree. So the old globally-unique
    // (`[only]`) branch resolved the bare call cross-module to that root
    // violation. That false positive would fail CI on innocent aliased-import
    // code. Under same-module-only resolution, the root `helper` (module "") is
    // NOT in the caller's own module (`inner`). So it is ambiguous, and the
    // aliased call is NOT resolved. The line-based scanner cannot see the
    // `use ... as helper;` alias, so no cross-module resolution is safe here.
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("a.rs"),
        "\
mod inner {
    use autumn_harvest::prelude::*;
    use crate::pure_helper as helper;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        let _ = helper();
        Ok(())
    }
}
fn helper() -> i64 {
    chrono::Utc::now().timestamp()
}
",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pure.rs"),
        "\
pub fn pure_helper() -> i64 {
    0
}
",
    )
    .unwrap();

    let report = check_dir(dir.path()).expect("check_dir");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "an aliased-import bare call `helper()` must NOT be resolved to an unrelated \
         root `fn helper` (globally-unique but cross-module); same-module-only \
         resolution treats it as ambiguous, got: {report:?}"
    );
}

#[test]
fn genuinely_ambiguous_same_name_helper_is_skipped() {
    // Rule 4 (safe-FN boundary): two `stamp` helpers live in two unrelated
    // modules. The workflow lives in a THIRD module with no same-module/same-file
    // `stamp` to disambiguate its bare call. The call is skipped (a safe
    // false-negative), never resolved to an arbitrary candidate.
    let src = "\
mod a {
    fn stamp() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
mod b {
    fn stamp() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
mod c {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        let _ = stamp();
        Ok(())
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a genuinely-ambiguous bare call must be conservatively skipped, got: {report:?}"
    );
}

#[test]
fn same_name_impl_method_is_not_resolved_via_method_call() {
    // NEGATIVE guard: a `stamp` free helper (clean) coexists with an impl method
    // `stamp(&self)` that reads the clock. A workflow calling `obj.stamp()` (a
    // METHOD call) must never resolve to either. The method is not indexed (#386
    // boundary), and the method-call `.` before-guard excludes it.
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    let obj = Clock;
    let _ = obj.stamp();
    Ok(())
}

fn stamp() -> i64 {
    0
}

struct Clock;

impl Clock {
    fn stamp(&self) -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "an impl method reached via `obj.stamp()` must never be resolved, got: {report:?}"
    );
}

// ── turbofish call form (issue #778) ───────────────────────────────────────
// A generic first-party helper called with a turbofish (`helper::<T>()`) must
// still have its body scanned. The byte after the ident is `:`, not `(`. So the
// call-paren matcher skips an optional `::<…>` segment before it requires `(`.

#[test]
fn turbofish_helper_call_is_resolved() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _: i64 = bad::<u64>();
    Ok(())
}

fn bad<T>() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!("a turbofish free-fn call `bad::<u64>()` must resolve and flag, got: {report:?}")
        });
    assert_eq!(finding.via_helper.as_deref(), Some("bad"));
}

#[test]
fn nested_generic_turbofish_helper_call_is_resolved() {
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    let _: i64 = bad::<Vec<u8>>();
    Ok(())
}

fn bad<T>() -> i64 {
    chrono::Utc::now().timestamp()
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!(
                "a nested-generic turbofish call `bad::<Vec<u8>>()` must resolve, got: {report:?}"
            )
        });
    assert_eq!(finding.via_helper.as_deref(), Some("bad"));
}

#[test]
fn method_and_assoc_turbofish_are_not_resolved() {
    // NEGATIVE guard: a METHOD turbofish (`x.method::<T>()`) and an ASSOCIATED
    // turbofish (`Type::assoc::<T>()`) must never resolve to a free helper. The
    // `.`/`:` before-guard still excludes both, turbofish or not. The `method`
    // and `assoc` free helpers read the clock. They prove that the qualified and
    // method call forms do NOT reach them.
    let src = "\
#[workflow]
async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
    let x = Holder;
    let _ = x.method::<u64>();
    let _ = Type::assoc::<u64>();
    Ok(())
}

fn method<T>() -> i64 {
    chrono::Utc::now().timestamp()
}

fn assoc<T>() -> i64 {
    chrono::Utc::now().timestamp()
}

struct Holder;
impl Holder {
    fn method<T>(&self) -> i64 {
        0
    }
}

struct Type;
impl Type {
    fn assoc<T>() -> i64 {
        0
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "method/associated turbofish calls must never resolve to a free helper, got: {report:?}"
    );
}

// ── raw-identifier function names (issue #778) ─────────────────────────────
//
// A workflow named with a raw identifier (`async fn r#gen(...)` — `gen` is a
// reserved keyword in edition 2024) must still have its body scanned. The old
// fn-name parser stopped at `r`, and the tail sanity check rejected the line.
// So an `r#`-named workflow's body was never scanned (false negative).

#[test]
fn raw_ident_workflow_body_is_scanned() {
    let src = "\
#[workflow]
async fn r#gen(ctx: &WorkflowContext) -> Result<(), String> {
    let _ = chrono::Utc::now();
    Ok(())
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!("a raw-identifier `r#gen` workflow body must be scanned, got: {report:?}")
        });
    assert_eq!(finding.workflow_name.as_deref(), Some("r#gen"));
}

// ── Block-local `use` imports shadow a same-module helper (issue #778) ──────
//
// Even under same-module-only resolution, a `use` INSIDE the workflow body
// rebinds a name to an import. Rust resolves the bare call to that import. So
// the same-module resolver must not walk a sibling helper of the same name.
// The old code false-positived on this innocent (clean) code and exits 1 in CI.

#[test]
fn block_local_use_import_shadows_same_module_helper() {
    // The exact repro: a body-local `use crate::pure::helper;` shadows the
    // same-module `fn helper`; `helper()` resolves to the clean import → NO DET001.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        use crate::pure::helper;
        let _ = helper();
        Ok(())
    }
    fn helper() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a block-local `use crate::pure::helper;` shadows the same-module `helper`; \
         Rust resolves the call to the clean import, so no DET001 FP, got: {report:?}"
    );
}

#[test]
fn block_local_use_alias_shadows_same_module_helper() {
    // `use path::orig as helper;` rebinds `helper` to a clean import → NO DET001.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        use crate::pure::real as helper;
        let _ = helper();
        Ok(())
    }
    fn helper() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a block-local `use ... as helper;` alias shadows the same-module `helper`, got: {report:?}"
    );
}

#[test]
fn block_local_use_group_shadows_same_module_helper() {
    // Grouped `use path::{helper, other}` binds `helper` (and `other`) → NO DET001.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        use crate::pure::{helper, other as _};
        let _ = helper();
        Ok(())
    }
    fn helper() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a block-local grouped `use path::{{helper, ..}}` shadows the same-module `helper`, got: {report:?}"
    );
}

#[test]
fn block_use_shadows_a_call_before_the_use_statement() {
    // A Rust block `use` item is in scope for the ENTIRE enclosing block,
    // whatever its textual position. So a bare `helper()` call that PRECEDES
    // the block `use crate::pure::helper;` still resolves to the import, not
    // the same-module `fn helper`. Source-order suppression wrongly kept
    // flagging this. Whole-body `use` shadowing fixes the FP → NO DET001.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        let _ = helper();
        use crate::pure::helper;
        Ok(())
    }
    fn helper() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a block-local `use crate::pure::helper;` shadows the same-module `helper` \
         across the WHOLE body (Rust block-item scope), including a call that \
         precedes the `use`, so no DET001 FP, got: {report:?}"
    );
}

#[test]
fn block_glob_use_shadows_a_call_before_the_glob() {
    // A body-local glob `use crate::pure::*;` suppresses same-module resolution
    // across the WHOLE body. That includes a call that precedes the glob
    // (block-item scope, safe-direction) → NO DET001.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        let _ = helper();
        use crate::pure::*;
        Ok(())
    }
    fn helper() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a body-local glob `use crate::pure::*;` conservatively suppresses a \
         same-module call that precedes it (whole-body, safe-direction), got: {report:?}"
    );
}

#[test]
fn same_module_call_without_block_local_use_is_still_resolved() {
    // REGRESSION guard (block-local `use` shadowing must not over-suppress): a
    // genuine same-module call with NO block-local `use helper` must still
    // resolve and flag. Same-module-only resolution must survive.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        let _ = helper();
        Ok(())
    }
    fn helper() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!(
                "a genuine same-module helper call with NO block-local `use` must still \
                 be flagged (r5 same-module resolution preserved), got: {report:?}"
            )
        });
    assert_eq!(finding.via_helper.as_deref(), Some("helper"));
    assert_eq!(finding.workflow_name.as_deref(), Some("wf"));
}

#[test]
fn module_level_use_is_not_treated_as_a_body_shadow() {
    // A module/file-level `use ...::*;` / `use path;` (OUTSIDE the fn body) must
    // NOT suppress an unrelated same-module call — only body-local `use` shadows.
    // The common top-of-file prelude-glob case is unaffected by construction.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    use std::collections::*;
    use std::fmt::Debug;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        let _ = helper();
        Ok(())
    }
    fn helper() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!(
                "a module/file-level `use ...::*;`/`use path;` (outside the fn body) must \
                 NOT suppress a same-module helper call, got: {report:?}"
            )
        });
    assert_eq!(finding.via_helper.as_deref(), Some("helper"));
}

#[test]
fn block_local_glob_use_conservatively_suppresses_later_same_module_calls() {
    // A body-local glob `use crate::pure::*;` names no specific binding. So it
    // counts as shadowing every same-module call AFTER it in the body. That is
    // safe-direction over-suppression, never a false positive.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        use crate::pure::*;
        let _ = helper();
        Ok(())
    }
    fn helper() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a body-local glob `use crate::pure::*;` conservatively suppresses a later \
         same-module call (safe-direction), got: {report:?}"
    );
}

// ── Nested `fn` declarations are not calls (issue #778) ────────────────────
//
// A nested `fn helper() {}` DECLARATION inside a workflow body must not be
// mis-collected as a CALL to a same-module `fn helper`. The `fn` keyword
// precedes the declaration token `helper(`, so it is a definition, not a call.

#[test]
fn fn_declaration_in_body_is_not_collected_as_a_call() {
    // A nested `fn helper() {}` in the body (a DECLARATION, never called) plus a
    // same-module `fn helper()` reading the clock. RED before the fix: the
    // declaration's `helper(` token counted as a call. It resolved to the
    // same-module helper → spurious DET001 that could fail innocent CI.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        fn helper() {}
        Ok(())
    }
    fn helper() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a nested `fn helper() {{}}` DECLARATION must not be collected as a call to \
         a same-module `fn helper` (Codex r10 FP), got: {report:?}"
    );
}

#[test]
fn body_local_fn_shadows_the_module_helper_on_a_real_call() {
    // The body DEFINES a clean nested `fn helper() {}` AND makes a genuine call
    // `helper()`. Rust resolves the call to the body-local nested fn (which
    // shadows the module item), so the same-module `fn helper` reading the clock
    // must NOT be flagged. RED before the fix: the call resolved to the module
    // helper.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        fn helper() {}
        helper();
        Ok(())
    }
    fn helper() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a body-local `fn helper() {{}}` shadows the module `helper`, so a genuine \
         `helper()` call resolves to the nested fn, not the module helper (Codex r10), \
         got: {report:?}"
    );
}

#[test]
fn same_module_call_without_body_local_fn_is_still_flagged() {
    // REGRESSION guard (the nested-`fn` fix must not over-suppress): a genuine
    // same-module `helper()` call with NO body-local `fn helper` / `use helper`
    // must still resolve and flag.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        helper();
        Ok(())
    }
    fn helper() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!(
                "a genuine same-module `helper()` call with NO body-local `fn helper` \
                 must still be flagged, got: {report:?}"
            )
        });
    assert_eq!(finding.via_helper.as_deref(), Some("helper"));
    assert_eq!(finding.workflow_name.as_deref(), Some("wf"));
}

// ── Issue #778: recognize raw identifiers in the CALL tokenizer.
// The def index stores a `fn r#gen` def under the key `r#gen`. A call tokenizer
// that splits `r#gen()` into `r`/`gen` never matches the def. A reachable hard
// blocker in a raw-ident helper is then silently missed (false negative).

#[test]
fn raw_ident_helper_call_is_resolved_and_flagged() {
    // A same-module `fn r#gen()` reading the clock, called via `r#gen()`, must be
    // resolved (one hop) and flagged DET001 — completing raw-ident support on the
    // call side. RED before FIX F: `r#gen(` tokenized as `r`/`gen`, no match.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext) -> Result<(), String> {
        let _ = r#gen();
        Ok(())
    }
    fn r#gen() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    let finding = report
        .findings
        .iter()
        .find(|f| f.rule_id == "DET001")
        .unwrap_or_else(|| {
            panic!("a raw-identifier `r#gen()` helper call must be resolved and flagged, got: {report:?}")
        });
    assert_eq!(finding.via_helper.as_deref(), Some("r#gen"));
    assert_eq!(finding.workflow_name.as_deref(), Some("wf"));
}

#[test]
fn raw_ident_method_call_is_not_resolved() {
    // NEGATIVE: a raw-identifier METHOD call `x.r#gen()` must NOT resolve to
    // the free helper `r#gen`. The `.`/`:` before-guard still applies after the
    // tokenizer re-attaches the `r#` prefix.
    let src = "\
mod m {
    use autumn_harvest::prelude::*;
    #[workflow]
    pub async fn wf(ctx: &WorkflowContext, x: Thing) -> Result<(), String> {
        let _ = x.r#gen();
        Ok(())
    }
    fn r#gen() -> i64 {
        chrono::Utc::now().timestamp()
    }
}
";
    let report = check_source(src, "test.rs");
    assert!(
        !report.findings.iter().any(|f| f.rule_id == "DET001"),
        "a raw-identifier METHOD call `x.r#gen()` must NOT be resolved to the free \
         helper `r#gen` (the `.` before-guard still applies), got: {report:?}"
    );
}

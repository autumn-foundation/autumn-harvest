//! The CLI applies the operator TLS key exchange policy (issue #2866).
//!
//! The plugin reads `AUTUMN_HARVEST_TLS__KEY_EXCHANGE` from its config. The
//! standalone CLI has no plugin config, so it reads the variable itself.

use std::process::Command;

/// A command that runs fully in the process and fails on missing files.
fn schema_check(policy: &str) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_harvest"))
        .args([
            "schema",
            "check",
            "--baseline",
            "/nonexistent/baseline.json",
            "--current",
            "/nonexistent/current.json",
        ])
        .env(autumn_harvest::pq_tls::POLICY_ENV, policy)
        .output()
        .expect("the harvest binary must run")
}

/// An unknown policy must stop the CLI. A silent fall back to the default
/// would let classical TLS through for an operator who asked for require-pq.
#[test]
fn an_unknown_policy_stops_the_cli() {
    let out = schema_check("required");
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("AUTUMN_HARVEST_TLS__KEY_EXCHANGE") && stderr.contains("require-pq"),
        "{stderr}"
    );
}

/// A known policy passes the check, so the command runs as usual.
#[test]
fn a_known_policy_lets_the_command_run() {
    let out = schema_check("require-pq");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !stderr.contains("AUTUMN_HARVEST_TLS__KEY_EXCHANGE"),
        "{stderr}"
    );
}

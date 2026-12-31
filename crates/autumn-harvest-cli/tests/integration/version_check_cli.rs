//! The `harvest` binary warns when it is older than the app.

use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::process::{Command, Output};

/// Runs the binary in `dir`, against a database port that refuses.
fn harvest(dir: &std::path::Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_harvest"))
        .current_dir(dir)
        .env_remove("HARVEST_URL")
        .env("HARVEST_DATABASE_URL", "postgres://a@127.0.0.1:9/a")
        .args(args)
        .output()
        .expect("run harvest")
}

fn lock(version: &str) -> String {
    format!("[[package]]\nname = \"autumn-harvest\"\nversion = \"{version}\"\n")
}

#[test]
fn migrate_warns_on_stderr_when_the_lock_file_is_newer() {
    let app = tempfile::tempdir().expect("temp dir");
    for args in [&["migrate", "status", "--check"][..], &["migrate", "run"]] {
        std::fs::write(app.path().join("Cargo.lock"), lock("999.0.0")).expect("write");
        let output = harvest(app.path(), args);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("warning: this harvest CLI is") && stderr.contains("999.0.0"),
            "{args:?}: {stderr}"
        );
        assert!(!String::from_utf8_lossy(&output.stdout).contains("warning"));

        std::fs::write(app.path().join("Cargo.lock"), lock("0.1.0")).expect("write");
        let output = harvest(app.path(), args);
        assert!(!String::from_utf8_lossy(&output.stderr).contains("warning: this harvest CLI"));
    }
}

#[test]
fn preflight_warns_when_the_server_is_newer_and_keeps_its_exit_code() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("address"));
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let mut request = Vec::new();
        let mut chunk = [0_u8; 1024];
        while !request.windows(4).any(|end| end == b"\r\n\r\n") {
            let read = stream.read(&mut chunk).expect("read");
            assert!(read > 0, "the client closed the request early");
            request.extend_from_slice(&chunk[..read]);
        }
        let body = r#"{"overall_status":"pass","version":{"version":"999.0.0"},"checks":[]}"#;
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
        .expect("write");
    });
    let dir = tempfile::tempdir().expect("temp dir");
    let output = harvest(dir.path(), &["--base-url", &url, "preflight"]);
    server.join().expect("server thread");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(
        stderr.contains("the app uses autumn-harvest 999.0.0"),
        "{stderr}"
    );
}

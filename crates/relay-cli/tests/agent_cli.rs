use std::{process::Output, sync::Arc};

use relay_core::{Database, Options};
use serde_json::{Value, json};

async fn invoke(args: &[&str], credential: Option<&str>) -> Output {
    let mut process = tokio::process::Command::new(env!("CARGO_BIN_EXE_relaydb"));
    process.args(args).env_remove("RELAYDB_API_KEY");
    if let Some(credential) = credential {
        process.env("RELAYDB_API_KEY", credential);
    }
    process.output().await.unwrap()
}

fn jsonl(output: &[u8]) -> Value {
    let output = std::str::from_utf8(output).unwrap();
    assert_eq!(output.lines().count(), 1);
    serde_json::from_str(output).unwrap()
}

#[tokio::test]
async fn remote_cli_uses_structured_output_and_authorized_scope() {
    let directory = tempfile::tempdir().unwrap();
    let database = Arc::new(
        Database::open(Options::new(directory.path()))
            .await
            .unwrap(),
    );
    let (_, key) = database.provision_tenant("cli-test".into()).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let serve = tokio::spawn(relay_server::serve(listener, database.clone(), 32, async {
        let _ = stopped.await;
    }));
    let capabilities = invoke(
        &["--output", "jsonl", "--url", &origin, "capabilities"],
        Some(&key),
    )
    .await;
    assert!(
        capabilities.status.success(),
        "{}",
        String::from_utf8_lossy(&capabilities.stderr)
    );
    assert_eq!(jsonl(&capabilities.stdout)["backend"], "sqlite");
    let missing = invoke(&["--url", &origin, "health"], None).await;
    assert_eq!(missing.status.code(), Some(3));
    assert!(missing.stdout.is_empty());
    assert_eq!(
        jsonl(&missing.stderr)["error"]["code"],
        "INVALID_CREDENTIAL"
    );

    let scoped = invoke(
        &[
            "--output",
            "jsonl",
            "--url",
            &origin,
            "credential-scope",
            "--scope",
            "documents:read",
        ],
        Some(&key),
    )
    .await;
    assert!(
        scoped.status.success(),
        "{}",
        String::from_utf8_lossy(&scoped.stderr)
    );
    let scoped = jsonl(&scoped.stdout);
    let token = scoped["access_token"].as_str().unwrap();
    let lookup = invoke(
        &[
            "--output",
            "jsonl",
            "--url",
            &origin,
            "documents",
            "get",
            "--args",
            r#"{"collection":"notes","id":"one"}"#,
        ],
        Some(token),
    )
    .await;
    assert!(
        lookup.status.success(),
        "{}",
        String::from_utf8_lossy(&lookup.stderr)
    );
    assert!(jsonl(&lookup.stdout)["result"].is_null());
    let invalid = invoke(
        &["--url", &origin, "documents", "mutate", "--args", "{}"],
        Some(token),
    )
    .await;
    assert_eq!(invalid.status.code(), Some(3));
    assert_eq!(jsonl(&invalid.stderr)["error"]["code"], "FORBIDDEN");

    let dry = invoke(
        &[
            "--output",
            "jsonl",
            "--url",
            &origin,
            "documents",
            "mutate",
            "--args",
            "{}",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert!(dry.status.success());
    assert_eq!(
        jsonl(&dry.stdout),
        json!({"dry_run":true,"tool":"relaydb_v1_record_mutate","arguments":{}})
    );
    stop.send(()).unwrap();
    serve.await.unwrap().unwrap();
    Arc::try_unwrap(database)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn cli_deadline_does_not_wait_for_blocked_stdin_on_exit() {
    use std::{process::Stdio, time::Duration};

    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_relaydb"))
        .args([
            "--timeout-ms",
            "80",
            "--non-interactive",
            "call",
            "relaydb_v1_info",
            "--stdin",
        ])
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pipe = child.stdin.take().unwrap();
    // Allow for cold process startup while parallel CI jobs are compiling.
    let output = tokio::time::timeout(Duration::from_secs(15), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    drop(pipe);
    assert_eq!(output.status.code(), Some(5));
    assert_eq!(jsonl(&output.stderr)["error"]["code"], "DEADLINE_EXCEEDED");
}

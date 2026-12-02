use serde_json::Value;
use std::{
    io::Write,
    process::{Command, Output, Stdio},
};

fn run(args: &[&str], key: Option<&str>, input: Option<&str>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_relaydb"));
    command
        .args(args)
        .env_remove("RELAYDB_URL")
        .env_remove("RELAYDB_API_KEY")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(key) = key {
        command.env("RELAYDB_API_KEY", key);
    }
    let mut child = command.spawn().unwrap();
    if let Some(input) = input {
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
    }
    child.wait_with_output().unwrap()
}

fn success(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn relayql_capability_and_authentication() {
    let report = success(run(&["relayql-capabilities"], None, None));
    assert_eq!(report["enabled"], cfg!(feature = "relayql"));
    let query = r#"SELECT SUM(amount) FROM notes WHERE category = "utility""#;
    if !cfg!(feature = "relayql") {
        let denied = run(&["relayql", query], None, None);
        assert!(!denied.status.success());
        let stderr: Value = serde_json::from_slice(&denied.stderr).unwrap();
        assert_eq!(stderr["error"]["code"], "UNSUPPORTED_CAPABILITY");
        return;
    }
    assert_eq!(report["version"], 1);
    let root = tempfile::tempdir().unwrap();
    let local = [
        "--data-dir",
        root.path().to_str().unwrap(),
        #[cfg(all(not(feature = "sqlite-backend"), feature = "native-storage"))]
        "--native-storage",
    ];
    let invoke = |extra: &[&str], key, input| run(&[local.as_slice(), extra].concat(), key, input);
    success(invoke(&["init"], None, None));
    let created = success(invoke(&["tenant-create", "relayql-fixture"], None, None));
    let scoped = success(invoke(
        &[
            "credential-issue",
            "relayql-fixture",
            "default",
            "--role",
            "reader",
            "--collection",
            "other",
        ],
        None,
        None,
    ));
    let key = created["api_key"].as_str();
    success(invoke(
        &["transact"],
        key,
        Some(
            r#"[{"op":"insert","collection":"notes","document":{"id":"m","body":{"category":"utility","amount":12}}}]"#,
        ),
    ));
    let result = success(invoke(&["relayql", query], key, None));
    assert_eq!(result["values"]["sum"], 12.0);
    assert!(
        !invoke(&["relayql", query], scoped["api_key"].as_str(), None)
            .status
            .success()
    );
}

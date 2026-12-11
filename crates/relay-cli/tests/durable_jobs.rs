use std::io::Write;
use std::process::{Command, Output, Stdio};

use serde_json::{Value, json};

fn run(args: &[&str], credential: Option<&str>, input: Option<Value>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_relaydb"));
    command
        .args(args)
        .env_remove("RELAYDB_URL")
        .env_remove("RELAYDB_API_KEY")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(credential) = credential {
        command.env("RELAYDB_API_KEY", credential);
    }
    let mut child = command.spawn().unwrap();
    if let Some(input) = input {
        serde_json::to_writer(child.stdin.as_mut().unwrap(), &input).unwrap();
        child.stdin.as_mut().unwrap().flush().unwrap();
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
fn local_capabilities_follow_the_jobs_build_flag() {
    let report = success(run(&["jobs-capabilities"], None, None));
    assert_eq!(report["durable_jobs"], cfg!(feature = "durable-jobs"));
    assert_eq!(report["agent_inbox"], cfg!(feature = "agent-inbox"));
    assert_eq!(
        report["durable_workflows"],
        cfg!(feature = "durable-workflows")
    );
    assert_eq!(
        report["workflow_runtime"],
        cfg!(feature = "workflow-runtime")
    );
    if cfg!(feature = "durable-jobs") {
        assert_eq!(report["limits"]["experimental"], true);
        assert_eq!(report["limits"]["max_batch_size"], 8);
        assert_eq!(report["limits"]["max_batch_request_bytes"], 40_960);
        assert_eq!(
            report["limits"]["workflows"]["max_steps"].as_u64(),
            cfg!(feature = "durable-workflows").then_some(8)
        );
        return;
    }
    let denied = run(
        &["jobs", "notes"],
        None,
        Some(json!({"op": "list", "limit": 1})),
    );
    assert!(!denied.status.success());
    let reply: Value = serde_json::from_slice(&denied.stderr).unwrap();
    assert_eq!(reply["error"]["code"], "UNSUPPORTED_CAPABILITY");
}

#[cfg(feature = "durable-jobs")]
#[test]
fn local_inbox_gate_and_registered_agent_scope() {
    let root = tempfile::tempdir().unwrap();
    let args = [
        "--data-dir",
        root.path().to_str().unwrap(),
        #[cfg(all(not(feature = "sqlite-backend"), feature = "native-storage"))]
        "--native-storage",
    ];
    let invoke = |more: &[&str], key, request| {
        let command = [args.as_slice(), more].concat();
        run(&command, key, request)
    };
    success(invoke(&["init", "--shards", "1"], None, None));
    let tenant = success(invoke(&["tenant-create", "scope"], None, None));
    let inbox =
        json!({"op":"agent_inbox","request":{"op":"list","task_id":"f".repeat(64),"limit":1}});
    let denied = invoke(
        &["jobs", "notes"],
        tenant["api_key"].as_str(),
        Some(inbox.clone()),
    );
    assert!(!denied.status.success());
    let reply: Value = serde_json::from_slice(&denied.stderr).unwrap();
    if !cfg!(feature = "agent-inbox") {
        assert_eq!(reply["error"]["code"], "UNSUPPORTED_CAPABILITY");
        return;
    }
    assert_eq!(reply["error"]["code"], "FORBIDDEN");
    let agent = success(invoke(
        &["agent-identity", "create", "scope", "default"],
        None,
        None,
    ));
    let key = success(invoke(
        &[
            "agent-identity",
            "issue",
            "scope",
            "default",
            agent["id"].as_str().unwrap(),
            "--role",
            "reader",
            "--collection",
            "notes",
        ],
        None,
        None,
    ));
    let page = success(invoke(
        &["jobs", "notes"],
        key["api_key"].as_str(),
        Some(inbox),
    ));
    assert_eq!(page["kind"], "agent_inbox");
    assert_eq!(page["result"]["messages"], json!([]));
}

#[cfg(feature = "durable-jobs")]
#[test]
fn local_jobs_require_authorized_writer_and_run_built_in_handler() {
    let root = tempfile::tempdir().unwrap();
    let args = [
        "--data-dir",
        root.path().to_str().unwrap(),
        #[cfg(all(not(feature = "sqlite-backend"), feature = "native-storage"))]
        "--native-storage",
    ];
    let invoke = |more: &[&str], key, request| {
        let command = [args.as_slice(), more].concat();
        run(&command, key, request)
    };
    success(invoke(&["init", "--shards", "1"], None, None));
    let owner = success(invoke(&["tenant-create", "scope"], None, None));
    let scoped = success(invoke(
        &[
            "credential-issue",
            "scope",
            "default",
            "--role",
            "reader",
            "--collection",
            "notes",
        ],
        None,
        None,
    ));
    let request = json!({"op": "enqueue","spec": {
        "idempotency_key": "job-1",
        "task": {"kind": "verify", "payload": {"test": true}},
    }});
    let denied = invoke(
        &["jobs", "notes"],
        scoped["api_key"].as_str(),
        Some(request.clone()),
    );
    assert_eq!(denied.status.code(), Some(3));
    let reply: Value = serde_json::from_slice(&denied.stderr).unwrap();
    assert_eq!(reply["error"]["code"], "FORBIDDEN");
    let key = owner["api_key"].as_str();
    let admitted = success(invoke(&["jobs", "notes"], key, Some(request)));
    let worked = success(invoke(
        &["jobs", "notes"],
        key,
        Some(json!({
            "op": "run_once", "worker_id": "fixture", "claim_key": "claim-1",
        })),
    ));
    assert_eq!(admitted["job"]["id"], worked["job"]["id"]);
    assert_eq!(worked["job"]["state"], "completed");
    let specs = (0..8)
        .map(|index| {
            json!({
                "idempotency_key": format!("batch-{index}"),
                "task": {"kind": "verify", "payload": "x".repeat(4000)}
            })
        })
        .collect::<Vec<_>>();
    let enqueued = success(invoke(
        &["jobs", "notes"],
        key,
        Some(json!({"op": "enqueue_many", "specs": specs})),
    ));
    assert_eq!(enqueued["jobs"].as_array().unwrap().len(), 8);
    let leased = success(invoke(
        &["jobs", "notes"],
        key,
        Some(
            json!({"op": "claim_many", "worker_id": "fixture", "claim_key": "batch-claim", "lease_ms": 30000, "limit": 8}),
        ),
    ));
    let completions = leased["jobs"].as_array().unwrap().iter().map(|job| {
        json!({"id": job["id"], "generation": job["lease"]["generation"], "result": {"verified": true}})
    }).collect::<Vec<_>>();
    assert_eq!(completions.len(), 8);
    let completed = success(invoke(
        &["jobs", "notes"],
        key,
        Some(json!({"op": "complete_many", "completions": completions})),
    ));
    assert!(
        completed["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|job| job["state"] == "completed")
    );

    let request = json!({"op": "workflow_enqueue", "spec": {
        "idempotency_key": "workflow-1", "steps": [{
            "key": "verify", "task": {"kind": "verify", "payload": {"x": 1}},
        }],
    }});
    let workflow = invoke(&["jobs", "notes"], key, Some(request.clone()));
    if !cfg!(feature = "durable-workflows") {
        let reply: Value = serde_json::from_slice(&workflow.stderr).unwrap();
        assert_eq!(reply["error"]["code"], "UNSUPPORTED_CAPABILITY");
        return;
    }
    let workflow = success(workflow);
    let denied = invoke(
        &["jobs", "notes"],
        scoped["api_key"].as_str(),
        Some(request),
    );
    let reply: Value = serde_json::from_slice(&denied.stderr).unwrap();
    assert_eq!(reply["error"]["code"], "FORBIDDEN");
    let completed = success(invoke(
        &["jobs", "notes"],
        key,
        Some(json!({"op": "run_once", "worker_id": "fixture", "claim_key": "workflow-task"})),
    ));
    assert_eq!(
        completed["job"]["id"],
        workflow["workflow"]["steps"][0]["job_id"]
    );
    let advanced = success(invoke(
        &["jobs", "notes"],
        key,
        Some(json!({"op": "workflow_advance", "id": workflow["workflow"]["id"]})),
    ));
    assert_eq!(advanced["workflow"]["state"], "completed");
    let observed = invoke(
        &["jobs", "notes"],
        key,
        Some(json!({"op":"workflow_enqueue_observed","spec":{
            "idempotency_key":"observed", "steps":[
                {"key":"verify", "task":{"kind":"verify","payload":true}}
            ]
        }})),
    );
    if cfg!(feature = "workflow-runtime") {
        assert_eq!(success(observed)["workflow"]["state"], "running");
    } else {
        let reply: Value = serde_json::from_slice(&observed.stderr).unwrap();
        assert_eq!(reply["error"]["code"], "UNSUPPORTED_CAPABILITY");
    }
}

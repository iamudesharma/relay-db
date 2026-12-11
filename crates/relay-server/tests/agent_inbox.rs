use relay_core::{Database, Options, Role};
use reqwest::Client;
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{net::TcpListener, sync::oneshot};

async fn request(client: &Client, url: &str, key: &str, op: &str, request: Value) -> (u16, Value) {
    let response = client
        .post(format!("{url}/v1/command"))
        .bearer_auth(key)
        .json(&json!({"version":1,"request_id":"inbox-fixture","command":{
            "op":"durable_workflow","collection":"app","request":{"op":op,"request":request}
        }}))
        .send()
        .await
        .unwrap();
    (response.status().as_u16(), response.json().await.unwrap())
}

async fn issue(db: &Database, identity: &str, role: Role) -> String {
    db.issue_agent_identity_credential(
        "inbox-http".into(),
        "default".into(),
        identity.into(),
        role,
        Some("app".into()),
        600,
    )
    .await
    .unwrap()
    .api_key
}

#[tokio::test]
async fn authenticated_inbox_discovery_and_recipient_authorization() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-shared-wal")]
        true,
    ] {
        Box::pin(exercise(native)).await;
    }
}

async fn exercise(native: bool) {
    let directory = tempfile::tempdir().unwrap();
    let mut options = Options::new(directory.path());
    options.native_storage = native;
    let db = Arc::new(Database::open(options).await.unwrap());
    db.provision_tenant("inbox-http".into()).await.unwrap();
    let sender = db
        .create_agent_identity("inbox-http".into(), "default".into(), None)
        .await
        .unwrap();
    let recipient = db
        .create_agent_identity("inbox-http".into(), "default".into(), None)
        .await
        .unwrap();
    let sender_key = issue(&db, &sender.id, Role::Writer).await;
    let recipient_reader = issue(&db, &recipient.id, Role::Reader).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(relay_server::serve_with_options(
        listener,
        db,
        8,
        Default::default(),
        Default::default(),
        async {
            let _ = shutdown.await;
        },
    ));
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let discovery: Value = client
        .get(format!("{url}/v1/agent/capabilities"))
        .bearer_auth(&sender_key)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let enabled = cfg!(all(
        feature = "agent-inbox",
        feature = "remote-durable-workflows"
    ));
    assert_eq!(discovery["agent_inbox"], enabled);
    if enabled {
        let (status, response) = request(
            &client,
            &url,
            &sender_key,
            "task_checkpoint",
            json!({
                "op":"start","idempotency_key":"draft","context":{}
            }),
        )
        .await;
        assert_eq!(status, 200);
        let task = &response["result"]["checkpoint"];
        let id = task["id"].as_str().unwrap();
        let (status, _) = request(&client, &url, &sender_key, "task_checkpoint", json!({
            "op":"transition","id":id,"expected_version":task["version"],"operation_key":"offer",
            "action":{"action":"offer","agent_id":recipient.id}
        })).await;
        assert_eq!(status, 200);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let (status, response) = request(&client, &url, &sender_key, "agent_inbox", json!({
            "op":"send","task_id":id,"recipient_agent_id":recipient.id,"idempotency_key":"ready",
            "expires_at_ms":now + 60_000,"payload":{"stage":"ready"}
        })).await;
        assert_eq!(status, 200);
        let message = &response["result"]["result"]["message"];
        let (status, response) = request(
            &client,
            &url,
            &recipient_reader,
            "agent_inbox",
            json!({
                "op":"list","task_id":id,"limit":10
            }),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(response["result"]["result"]["messages"], json!([message]));
        let (status, response) = request(
            &client,
            &url,
            &recipient_reader,
            "agent_inbox",
            json!({"op":"watch","task_id":id,"limit":10}),
        )
        .await;
        assert_eq!(status, 200);
        let notification = &response["result"]["result"];
        assert_eq!(notification["unread_in_page"], 1);
        assert_eq!(&notification["deliveries"][0]["message"], message);
        let revision = notification["deliveries"][0]["revision"].as_i64().unwrap();
        let (status, response) = request(
            &client,
            &url,
            &recipient_reader,
            "agent_inbox",
            json!({
                "op":"acknowledge_fenced","id":message["id"],"revision":revision
            }),
        )
        .await;
        assert_eq!(status, 403);
        assert_eq!(response["error"]["code"], "FORBIDDEN");
    } else {
        let (status, response) = request(
            &client,
            &url,
            &sender_key,
            "agent_inbox",
            json!({
                "op":"list","task_id":"a".repeat(64),"limit":10
            }),
        )
        .await;
        assert_eq!(status, 501);
        assert_eq!(response["error"]["code"], "UNSUPPORTED_CAPABILITY");
    }
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[cfg(all(
    feature = "agent-inbox",
    feature = "remote-durable-workflows",
    feature = "workflow-runtime"
))]
#[tokio::test]
async fn periodic_sweep_reclaims_expired_inbox_receipt_after_restart() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-shared-wal")]
        true,
    ] {
        Box::pin(exercise_periodic_sweep(native)).await;
    }
}

#[cfg(all(
    feature = "agent-inbox",
    feature = "remote-durable-workflows",
    feature = "workflow-runtime"
))]
async fn exercise_periodic_sweep(native: bool) {
    use relay_core::durable_jobs::{JobRequest, JobResponse};

    let directory = tempfile::tempdir().unwrap();
    let mut options = Options::new(directory.path());
    options.native_storage = native;
    let db = Database::open(options.clone()).await.unwrap();
    db.provision_tenant("inbox-http".into()).await.unwrap();
    let agent = || Box::pin(db.create_agent_identity("inbox-http".into(), "default".into(), None));
    let sender = agent().await.unwrap();
    let recipient = agent().await.unwrap();
    let sender_key = issue(&db, &sender.id, Role::Writer).await;
    let operator = db
        .issue_credential(
            "inbox-http".into(),
            "default".into(),
            Role::Writer,
            None,
            60,
        )
        .await
        .unwrap();
    let writer = db.authenticate(&sender_key).await.unwrap();
    let submit = |request| {
        Box::pin(writer.durable_job(
            "app".into(),
            serde_json::from_value::<JobRequest>(request).unwrap(),
        ))
    };
    let JobResponse::TaskCheckpoint { checkpoint } = submit(json!({
        "op":"task_checkpoint","request":{"op":"start","idempotency_key":"start","context":{}}
    }))
    .await
    .unwrap() else {
        panic!("expected started checkpoint");
    };
    submit(json!({
        "op":"task_checkpoint","request":{
            "op":"transition","id":checkpoint.id,"expected_version":checkpoint.version,
            "operation_key":"offer","action":{"action":"offer","agent_id":recipient.id}
        }
    }))
    .await
    .unwrap();
    let now = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    };
    let send = |expiry| {
        json!({
            "op":"send","task_id":checkpoint.id,"recipient_agent_id":recipient.id,
            "idempotency_key":"short-lived","expires_at_ms":expiry,"payload":{"stage":"finished"}
        })
    };
    let expiry = now() + 3000;
    let expired = submit(json!({"op":"agent_inbox","request":send(expiry)}))
        .await
        .unwrap();
    let expired = serde_json::to_value(expired).unwrap();
    db.close().await.unwrap();

    let db = Arc::new(Database::open(options).await.unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(relay_server::serve_with_options(
        listener,
        db,
        8,
        Default::default(),
        relay_server::ServerOptions {
            workflow_runtime: vec![
                serde_json::from_value(json!({
                    "credential_id":operator.id,"collection":"app","sweep_expired_inbox":true,
                    "options":{"worker_id":"expiry-fixture"}
                }))
                .unwrap(),
            ],
            ..Default::default()
        },
        async {
            let _ = shutdown.await;
        },
    ));
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(expiry.saturating_sub(now()) + 50)).await;
    let retry_expiry = now() + 30_000;
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (status, response) = request(
                &client,
                &url,
                &sender_key,
                "agent_inbox",
                send(retry_expiry),
            )
            .await;
            if status == 200 {
                break response;
            }
            assert_eq!(response["error"]["code"], "NOT_FOUND");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let before = &expired["result"]["message"];
    let after = &result["result"]["result"]["message"];
    assert!(before["id"].is_string() && after["id"].is_string());
    assert_ne!(before["id"], after["id"]);
    assert!(after["cursor"].as_str().unwrap() > before["cursor"].as_str().unwrap());
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

use relay_core::{Database, Document, Mutation, Options, Role};
use reqwest::Client;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::oneshot};

#[tokio::test]
async fn unified_context_discovery_and_collection_authorization_agree() {
    let tmp = tempfile::tempdir().unwrap();
    let mut options = Options::new(tmp.path());
    options.native_storage = !cfg!(feature = "sqlite-backend");
    let db = Arc::new(Database::open(options).await.unwrap());
    let (_, owner) = db.provision_tenant("unified-http".into()).await.unwrap();
    let reader = db
        .issue_credential(
            "unified-http".into(),
            "default".into(),
            Role::Reader,
            Some("notes".into()),
            600,
        )
        .await
        .unwrap();
    let denied = db
        .issue_credential(
            "unified-http".into(),
            "default".into(),
            Role::Reader,
            Some("elsewhere".into()),
            600,
        )
        .await
        .unwrap();

    let tenant = db.authenticate(&owner).await.unwrap();
    tenant
        .transact(vec![Mutation::Insert {
            collection: "notes".into(),
            document: Document {
                id: "source".into(),
                body: json!({"text":"source fixture"}),
            },
        }])
        .await
        .unwrap();
    let source = tenant
        .get_versioned("notes".into(), "source".into())
        .await
        .unwrap()
        .unwrap();
    tenant
        .transact(vec![Mutation::Insert {
            collection: "notes".into(),
            document: Document {
                id: "summary".into(),
                body: json!({
                    "text":"summary fixture","expires_at_ms":i64::MAX,
                    "sources":[{"collection":"notes","id":"source","version":source.version}]
                }),
            },
        }])
        .await
        .unwrap();
    let summary = tenant
        .get_versioned("notes".into(), "summary".into())
        .await
        .unwrap()
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(relay_server::serve(listener, db.clone(), 8, async {
        let _ = shutdown.await;
    }));
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(4))
        .build()
        .unwrap();

    let capabilities: Value = client
        .get(format!("{origin}/v1/agent/capabilities"))
        .bearer_auth(&reader.api_key)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        capabilities["unified_agent_context_http"],
        cfg!(feature = "unified-agent-context")
    );
    assert_eq!(
        capabilities["agent_tool_execution"],
        cfg!(feature = "agent-tool-execution")
    );
    assert_eq!(
        capabilities["agent_context_checkpoints"],
        cfg!(feature = "agent-context-checkpoints")
    );

    assert_eq!(
        capabilities["agent_declarative_execution"],
        cfg!(feature = "agent-declarative-execution")
    );

    let request = json!({"version":1,"request_id":"summary","command":{
        "op":"unified_agent_context","query":{"summary":{
            "collection":"notes","id":"summary","version":summary.version
        }}
    }});
    for (credential, authorized) in [(&reader.api_key, true), (&denied.api_key, false)] {
        let response = client
            .post(format!("{origin}/v1/command"))
            .bearer_auth(credential)
            .json(&request)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap();
        if !cfg!(feature = "unified-agent-context") {
            assert_eq!(status, 501);
            assert_eq!(body["error"]["code"], "UNSUPPORTED_CAPABILITY");
        } else if authorized {
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["result"]["summary"]["status"], "ready");
            assert_eq!(
                body["result"]["summary"]["value"]["text"],
                "summary fixture"
            );
        } else {
            assert_eq!(status, 403, "{body}");
            assert_eq!(body["error"]["code"], "FORBIDDEN");
        }
    }
    let policy = json!({"version":1,"request_id":"tool-policy","command":{
        "op":"durable_workflow","collection":"notes","request":{"op":"tool_execution","request":{
            "op":"set_policy","agent_id":"fixture","operation":"verify","enabled":true,
            "approval_required":true,"max_attempts":1,"allow_retry":false
        }}
    }});
    for (credential, authorized) in [(&owner, true), (&reader.api_key, false)] {
        let response = client
            .post(format!("{origin}/v1/command"))
            .bearer_auth(credential)
            .json(&policy)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap();
        if !cfg!(feature = "agent-tool-execution") {
            assert_eq!(status, 501, "{body}");
            assert_eq!(body["error"]["code"], "UNSUPPORTED_CAPABILITY");
        } else if authorized {
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["result"]["policy"]["operation"], "verify");
        } else {
            assert_eq!(status, 403, "{body}");
            assert_eq!(body["error"]["code"], "FORBIDDEN");
        }
    }
    let id = db
        .create_agent_identity("unified-http".into(), "default".into(), None)
        .await
        .unwrap()
        .id;
    let agent = db
        .issue_agent_identity_credential(
            "unified-http".into(),
            "default".into(),
            id,
            Role::Writer,
            Some("notes".into()),
            300,
        )
        .await
        .unwrap();
    let declared = json!({"version":1,"request_id":"declared","command":{
        "op":"durable_workflow","collection":"notes","request":{"op":"task_checkpoint","request":{
            "op":"start_declared","idempotency_key":"review","context":{},"definition":{
                "version":1,"ttl_seconds":60,"max_context_bytes":8192,"max_context_tokens":2048,
                "max_tool_attempts":1,"max_delegations":0,"steps":[{"kind":"approval","key":"confirm"}]
            }
        }}
    }});
    for (credential, authorized) in [(&agent.api_key, true), (&reader.api_key, false)] {
        let response = client
            .post(format!("{origin}/v1/command"))
            .bearer_auth(credential)
            .json(&declared)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap();
        if !cfg!(feature = "agent-declarative-execution") {
            assert_eq!(status, 501, "{body}");
            assert_eq!(body["error"]["code"], "UNSUPPORTED_CAPABILITY");
        } else if authorized {
            assert_eq!(status, 200, "{body}");
            assert_eq!(
                body["result"]["checkpoint"]["execution"]["definition"]["version"],
                1
            );
        } else {
            assert_eq!(status, 403, "{body}");
            assert_eq!(body["error"]["code"], "FORBIDDEN");
        }
    }
    let _ = stop.send(());
    server.await.unwrap().unwrap();
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

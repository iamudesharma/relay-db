use std::{net::SocketAddr, sync::Arc, time::Duration};

use relay_core::{Database, Options};
use reqwest::Client;
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::oneshot};

async fn request(http: &Client, address: SocketAddr, key: &str, command: Value) -> (u16, Value) {
    let response = http
        .post(format!("http://{address}/v1/command"))
        .bearer_auth(key)
        .json(&json!({"version":1,"request_id":"trigger-fixture","command":command}))
        .send()
        .await
        .unwrap();
    (response.status().as_u16(), response.json().await.unwrap())
}

fn profile(native: bool, path: &std::path::Path) -> Options {
    let mut options = Options::new(path);
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    options
}

fn configured_runtime(credential_id: &str) -> relay_server::ServerOptions {
    #[cfg(feature = "workflow-event-triggers")]
    {
        relay_server::ServerOptions {
            workflow_runtime: vec![
                serde_json::from_value(json!({
                    "credential_id":credential_id,
                    "collection":"notes",
                    "options":{"worker_id":"fixture-autonomy","event_triggers":true}
                }))
                .unwrap(),
                serde_json::from_value(json!({
                    "credential_id":credential_id,
                    "collection":"voice",
                    "options":{"worker_id":"fixture-voice-autonomy","event_triggers":true}
                }))
                .unwrap(),
            ],
            ..Default::default()
        }
    }
    #[cfg(not(feature = "workflow-event-triggers"))]
    {
        let _ = credential_id;
        relay_server::ServerOptions::default()
    }
}

#[tokio::test]
async fn authenticated_agent_task_checkpoint_capability_and_scope() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-shared-wal")]
        true,
    ] {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(profile(native, root.path())).await.unwrap());
        let (_, owner) = db.provision_tenant("task-checkpoint".into()).await.unwrap();
        let reader = db
            .issue_credential(
                "task-checkpoint".into(),
                "default".into(),
                relay_core::Role::Reader,
                Some("notes".into()),
                600,
            )
            .await
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, shutdown) = oneshot::channel();
        let server = tokio::spawn(relay_server::serve_with_options(
            listener,
            db.clone(),
            8,
            Default::default(),
            Default::default(),
            async move {
                let _ = shutdown.await;
            },
        ));
        let http = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let discovery: Value = http
            .get(format!("http://{address}/v1/agent/capabilities"))
            .bearer_auth(&reader.api_key)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let enabled = cfg!(all(
            feature = "agent-task-checkpoints",
            feature = "remote-durable-workflows"
        ));
        assert_eq!(discovery["agent_task_checkpoints"], enabled);
        let start = json!({"op":"durable_workflow", "collection":"notes", "request":{
            "op":"task_checkpoint","request":{"op":"start","idempotency_key":"draft","context":{"stage":1}}
        }});
        let (status, result) = request(&http, address, &owner, start.clone()).await;
        let (reader_status, denied) = request(&http, address, &reader.api_key, start).await;
        if enabled {
            assert_eq!((status, reader_status), (200, 403));
            assert_eq!(denied["error"]["code"], "FORBIDDEN");
            let id = result["result"]["checkpoint"]["id"].as_str().unwrap();
            let inspect = json!({"op":"durable_workflow","collection":"notes","request":{
                "op":"task_checkpoint","request":{"op":"inspect","id":id}
            }});
            let (status, result) = request(&http, address, &reader.api_key, inspect.clone()).await;
            assert_eq!(status, 404);
            assert_eq!(result["error"]["code"], "NOT_FOUND");
            let (status, result) = request(&http, address, &owner, inspect).await;
            assert_eq!(status, 200);
            assert_eq!(result["result"]["checkpoint"]["context"]["stage"], 1);
        } else {
            assert_eq!((status, reader_status), (501, 501));
            assert_eq!(result["error"]["code"], "UNSUPPORTED_CAPABILITY");
            assert_eq!(denied["error"]["code"], "UNSUPPORTED_CAPABILITY");
        }
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn authenticated_trigger_capability_and_autonomous_dispatch() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-shared-wal")]
        true,
    ] {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(profile(native, root.path())).await.unwrap());
        let (_, owner) = db.provision_tenant("trigger-fixture".into()).await.unwrap();
        let writer = db.authenticate(&owner).await.unwrap();
        let options = configured_runtime(writer.credential_id());
        let reader = db
            .issue_credential(
                "trigger-fixture".into(),
                "default".into(),
                relay_core::Role::Reader,
                Some("notes".into()),
                600,
            )
            .await
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, shutdown) = oneshot::channel();
        let server = tokio::spawn(relay_server::serve_with_options(
            listener,
            db.clone(),
            8,
            Default::default(),
            options,
            async move {
                let _ = shutdown.await;
            },
        ));
        let http = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let discovery: Value = http
            .get(format!("http://{address}/v1/agent/capabilities"))
            .bearer_auth(&reader.api_key)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let enabled = cfg!(feature = "workflow-event-triggers");
        assert_eq!(discovery["workflow_event_triggers"], enabled);
        assert_eq!(discovery["voice_lifecycle_events"], enabled);
        let register = json!({
            "op":"workflow_trigger","collection":"notes","request":{"op":"register","spec":{
                "idempotency_key":"bridge",
                "event":{"kind":"document_committed","record_id":"example"},
                "steps":[{"key":"verify","task":{"kind":"verify","payload":{"fixture":true}}}]
            }}
        });
        let (status, denied) = request(&http, address, &reader.api_key, register.clone()).await;
        let (owner_status, created) = request(&http, address, &owner, register).await;
        if enabled {
            assert_eq!((status, owner_status), (403, 200));
            assert_eq!(denied["error"]["code"], "FORBIDDEN");
            assert_eq!(created["result"]["state"], "active");
            let id = created["result"]["id"].as_str().unwrap();
            let (code, _) = request(
                &http,
                address,
                &owner,
                json!({"op":"transact","mutations":[
                    {"op":"insert","collection":"notes","document":{"id":"example","body":{}}}
                ]}),
            )
            .await;
            assert_eq!(code, 200);
            let workflow = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let (code, reply) = request(
                        &http,
                        address,
                        &reader.api_key,
                        json!({"op":"workflow_trigger","collection":"notes",
                            "request":{"op":"inspect","id":id}}),
                    )
                    .await;
                    assert_eq!(code, 200);
                    if let Some(workflow) = reply["result"]["last_workflow_id"].as_str() {
                        break workflow.to_owned();
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .expect("configured workflow runtime should dispatch the trigger");
            assert_eq!(workflow.len(), 64);
            let (code, _) = request(
                &http,
                address,
                &reader.api_key,
                json!({"op":"workflow_trigger","collection":"other",
                    "request":{"op":"inspect","id":id}}),
            )
            .await;
            assert_eq!(code, 403);
            let (code, registered) = request(
                &http,
                address,
                &owner,
                json!({
                    "op":"workflow_trigger","collection":"voice","request":{"op":"register","spec":{
                        "idempotency_key":"lifecycle",
                        "event":{"kind":"session_ended","session_id":"call"},
                        "steps":[{"key":"verify","task":{"kind":"verify","payload":{"fixture":true}}}]
                    }}
                }),
            )
            .await;
            assert_eq!(code, 200);
            let voice_trigger_id = registered["result"]["id"].as_str().unwrap();
            let (code, session) = request(
                &http,
                address,
                &owner,
                json!({"op":"voice_open","session_id":"call","conversation_id":"thread","ttl_seconds":120}),
            )
            .await;
            assert_eq!(code, 200);
            let transition = json!({
                "op":"voice_manage","request":{"action":"session_lifecycle","transition":"end","fence":session["result"]["fence"]}
            });
            let (code, denied) = request(&http, address, &reader.api_key, transition.clone()).await;
            assert_eq!(code, 403);
            assert_eq!(denied["error"]["code"], "FORBIDDEN");
            for changed in [true, false] {
                let (code, receipt) = request(&http, address, &owner, transition.clone()).await;
                assert_eq!(code, 200);
                assert_eq!(
                    receipt["result"],
                    json!({"kind":"lifecycle","data":{"changed":changed}})
                );
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let (code, reply) = request(
                        &http,
                        address,
                        &owner,
                        json!({"op":"workflow_trigger","collection":"voice",
                            "request":{"op":"inspect","id":voice_trigger_id}}),
                    )
                    .await;
                    assert_eq!(code, 200);
                    if reply["result"]["last_workflow_id"].is_string() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .expect("configured workflow runtime should dispatch the ended session");
        } else {
            assert_eq!((status, owner_status), (501, 501));
            assert_eq!(created["error"]["code"], "UNSUPPORTED_CAPABILITY");
        }
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        drop(db);
    }
}

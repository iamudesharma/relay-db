#![cfg(feature = "studio")]

use std::{fs, path::PathBuf, sync::Arc, time::Duration};

use relay_core::{Database, Document, Mutation, Options};
use relay_server::{
    ServerMetrics, ServerOptions, StudioOperatorOptions, serve_with_studio_operator,
};
use reqwest::{Client, RequestBuilder, StatusCode, header};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::oneshot, time::timeout};

fn key() -> String {
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes).expect("operator fixture entropy");
    format!("relaydb-operator-{}", hex::encode(bytes))
}

fn private_archive_root() -> tempfile::TempDir {
    let archive = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(archive.path(), fs::Permissions::from_mode(0o700)).unwrap();
    }
    archive
}

async fn json_response(request: RequestBuilder, status: StatusCode) -> Value {
    let response = request.send().await.expect("loopback request");
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    response.json().await.expect("structured operator response")
}

async fn launch(
    db: Arc<Database>,
    operator_key: &str,
    backups: Option<PathBuf>,
) -> (
    String,
    String,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let main = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let operator = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let main_url = format!("http://{}", main.local_addr().unwrap());
    let operator_url = format!("http://{}", operator.local_addr().unwrap());
    let options = StudioOperatorOptions::new(operator, operator_key, backups).unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(serve_with_studio_operator(
        main,
        db,
        8,
        ServerMetrics::default(),
        ServerOptions::default(),
        Some(options),
        async {
            let _ = stopped.await;
        },
    ));
    (main_url, operator_url, stop, task)
}

#[tokio::test]
async fn operator_isolated_from_agent_api_and_recovers_a_sqlite_backup() {
    let live = tempfile::tempdir().unwrap();
    let archive = private_archive_root();
    let restore_root = tempfile::tempdir().unwrap();
    let restored = restore_root.path().join("restored");
    let db = Arc::new(Database::open(Options::new(live.path())).await.unwrap());
    let (_, tenant_key) = db.provision_tenant("workspace".into()).await.unwrap();
    db.provision_tenant("unrelated".into()).await.unwrap();
    db.authenticate(&tenant_key)
        .await
        .unwrap()
        .transact(vec![Mutation::Insert {
            collection: "items".into(),
            document: Document {
                id: "one".into(),
                body: json!({"checked": true}),
            },
        }])
        .await
        .unwrap();
    let operator_key = key();
    let (main, operator, stop, task) =
        launch(db.clone(), &operator_key, Some(archive.path().to_owned())).await;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap();
    let url = |path: &str| format!("{operator}/v1/operator/{path}");
    let get = |path| client.get(url(path)).bearer_auth(&operator_key);
    let post = |path, body: Value| {
        client
            .post(url(path))
            .bearer_auth(&operator_key)
            .json(&body)
    };
    let result = client
        .get(format!("{operator}/studio/operator/"))
        .send()
        .await
        .unwrap();
    assert_eq!(result.status(), StatusCode::OK);
    assert!(
        result
            .headers()
            .contains_key(header::CONTENT_SECURITY_POLICY)
    );
    assert!(result.text().await.unwrap().contains("Database metrics"));
    assert_eq!(
        client
            .get(format!("{main}/v1/operator/metrics"))
            .bearer_auth(&operator_key)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .get(format!("{operator}/v1/agent/capabilities"))
            .bearer_auth(&operator_key)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .get(format!("{main}/v1/agent/capabilities"))
            .bearer_auth(&operator_key)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let denied = json_response(
        client.get(url("metrics")).bearer_auth(&tenant_key),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    assert_eq!(denied["error"]["code"], "UNAUTHORIZED");
    for request in [
        get("metrics").header(header::ORIGIN, "https://example.test"),
        get("metrics").header(header::HOST, "localhost"),
        get("metrics").header("forwarded", "for=192.0.2.1"),
    ] {
        let denied = json_response(request, StatusCode::FORBIDDEN).await;
        assert_eq!(denied["error"]["code"], "ORIGIN_NOT_ALLOWED");
    }
    let metrics = json_response(
        get("metrics").header(header::ORIGIN, &operator),
        StatusCode::OK,
    )
    .await;
    assert!(metrics["backup_enabled"].as_bool().unwrap());
    assert_eq!(metrics["shards"][0][0], 1);
    assert!(metrics["write_queues"][0][1]["admitted"].as_u64().unwrap() > 0);

    let issue_template = json!({
        "tenant": "workspace", "partition": "default", "role": "reader",
        "collection": "items", "ttl_seconds": 3600, "confirm": false
    });
    json_response(
        post("credentials/issue", issue_template.clone()),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let mut approved = issue_template;
    approved["confirm"] = true.into();
    let created = json_response(post("credentials/issue", approved), StatusCode::CREATED).await;
    let id = created["id"].as_str().unwrap();
    let read_key = created["api_key"].as_str().unwrap();
    assert_eq!(db.authenticate(read_key).await.unwrap().credential_id(), id);
    let mut query = json!({"tenant": "workspace", "partition": "default", "limit": 1});
    let first = json_response(post("credentials/list", query.clone()), StatusCode::OK).await;
    assert_eq!(first["credentials"].as_array().unwrap().len(), 1);
    query["after"] = first["next_after"].clone();
    let second = json_response(post("credentials/list", query.clone()), StatusCode::OK).await;
    assert_eq!(second["credentials"].as_array().unwrap().len(), 1);
    assert_ne!(
        first["credentials"][0]["id"],
        second["credentials"][0]["id"]
    );
    assert!(second["next_after"].is_null());
    let inventory = [first, second];
    assert!(
        inventory
            .iter()
            .all(|page| !page.to_string().contains(read_key))
    );
    assert!(
        inventory
            .iter()
            .any(|page| page["credentials"][0]["id"] == id)
    );
    json_response(
        post("credentials/revoke", json!({"id": id, "confirm": "wrong"})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(db.authenticate(read_key).await.is_ok());
    json_response(
        post("credentials/revoke", json!({"id": id, "confirm": id})),
        StatusCode::OK,
    )
    .await;
    assert!(matches!(
        db.authenticate(read_key).await,
        Err(relay_core::Error::Unauthorized)
    ));

    json_response(
        post(
            "backups",
            json!({"confirm": true, "destination": "../escape"}),
        ),
        StatusCode::BAD_REQUEST,
    )
    .await;
    json_response(
        post("backups", json!({"confirm": false})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(std::fs::read_dir(archive.path()).unwrap().count(), 0);
    let started = json_response(
        post("backups", json!({"confirm": true})),
        StatusCode::ACCEPTED,
    )
    .await;
    let id = started["id"].as_str().unwrap();
    let path = archive.path().join(id);
    timeout(Duration::from_secs(20), async {
        loop {
            let data = json_response(get("backups"), StatusCode::OK).await;
            if data["latest"]["state"] == "ready" {
                assert!(
                    data["archives"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|row| row["id"] == id)
                );
                break;
            }
            assert_eq!(data["latest"]["state"], "creating");
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    assert!(relay_core::backup_is_published(&path).unwrap());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (_, operator, stop, task) =
        launch(db.clone(), &operator_key, Some(archive.path().to_owned())).await;
    let persisted = json_response(
        client
            .get(format!("{operator}/v1/operator/backups"))
            .bearer_auth(&operator_key),
        StatusCode::OK,
    )
    .await;
    assert!(persisted["latest"].is_null());
    assert_eq!(persisted["archives"][0]["id"], id);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    Database::restore_backup(path, restored.clone())
        .await
        .unwrap();
    let restored = Database::open(Options::new(restored)).await.unwrap();
    assert_eq!(
        restored
            .authenticate(&tenant_key)
            .await
            .unwrap()
            .get("items".into(), "one".into())
            .await
            .unwrap()
            .unwrap()
            .body,
        json!({"checked": true})
    );
}

#[tokio::test]
async fn backup_root_is_optional_and_operator_key_is_explicit() {
    let live = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(Options::new(live.path())).await.unwrap());
    let invalid_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    assert!(StudioOperatorOptions::new(invalid_listener, "weak", None).is_err());
    let operator_key = key();
    let (_, operator, stop, task) = launch(db, &operator_key, None).await;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap();
    let backups = format!("{operator}/v1/operator/backups");
    let disabled = json_response(
        client.get(&backups).bearer_auth(&operator_key),
        StatusCode::OK,
    )
    .await;
    assert_eq!(disabled["enabled"], false);
    let response = json_response(
        client
            .post(&backups)
            .bearer_auth(&operator_key)
            .json(&json!({"confirm": true})),
        StatusCode::FORBIDDEN,
    )
    .await;
    assert_eq!(response["error"]["code"], "BACKUP_DISABLED");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn partial_inventory_keeps_backup_creation_available_and_preserves_files() {
    let live = tempfile::tempdir().unwrap();
    let archive = private_archive_root();
    let db = Arc::new(Database::open(Options::new(live.path())).await.unwrap());
    let existing = archive
        .path()
        .join("studio-00000000000000010000000000000001");
    db.backup_coordinated(existing.clone()).await.unwrap();
    let manifest = existing.join("backup-manifest.json");
    let original = fs::read(&manifest).unwrap();
    for number in 0..1025 {
        fs::write(
            archive.path().join(format!("operator-file-{number:04}")),
            b"keep",
        )
        .unwrap();
    }

    let operator_key = key();
    let (_, operator, stop, task) =
        launch(db, &operator_key, Some(archive.path().to_owned())).await;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap();
    let backups = format!("{operator}/v1/operator/backups");
    let list = || client.get(&backups).bearer_auth(&operator_key);
    let partial = json_response(list(), StatusCode::OK).await;
    assert_eq!(partial["enabled"], true);
    assert_eq!(partial["truncated"], true);
    assert_eq!(partial["scan_truncated"], true);

    let created = json_response(
        client
            .post(&backups)
            .bearer_auth(&operator_key)
            .json(&json!({"confirm": true})),
        StatusCode::ACCEPTED,
    )
    .await;
    let published = created["id"].as_str().unwrap();
    timeout(Duration::from_secs(20), async {
        loop {
            let inventory = json_response(list(), StatusCode::OK).await;
            assert_eq!(inventory["scan_truncated"], true);
            if inventory["latest"]["state"] == "ready" {
                assert!(
                    inventory["archives"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|archive| archive["id"] == published && archive["state"] == "ready")
                );
                break;
            }
            assert_eq!(inventory["latest"]["state"], "creating");
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();

    assert_eq!(fs::read(manifest).unwrap(), original);
    assert_eq!(fs::read_dir(archive.path()).unwrap().count(), 1027);
    for number in 0..1025 {
        assert_eq!(
            fs::read(archive.path().join(format!("operator-file-{number:04}"))).unwrap(),
            b"keep"
        );
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

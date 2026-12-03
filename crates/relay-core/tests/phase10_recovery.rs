//! Parent/child process recovery of authoritative search records, receipts and events.
#![cfg(all(feature = "native-multimodel", feature = "native-shared-wal"))]

use relay_core::{
    CommitReceipt, Database, Error, EventFilter, EventPage, ModelMutation, NativeDurability,
    Options, StreamCursor, Tenant,
    retrieval::{SearchRequest, SearchResult},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const COLLECTION: &str = "catalog";
const RECEIPT_KEY: &str = "replace-search-records";

fn options(root: &Path, native: bool) -> Options {
    let mut options = Options::new(root);
    options.initial_shards = 4;
    if native {
        options.native_storage = true;
        options.native_durability = NativeDurability::Global;
    }
    options
}

fn axis() -> Vec<f32> {
    let mut values = vec![0.0; 384];
    values[0] = 1.0;
    values
}

fn mutation(body: Value) -> ModelMutation {
    serde_json::from_value(body).unwrap()
}

fn upsert(id: &str, vector_id: &str) -> Vec<ModelMutation> {
    vec![
        mutation(
            json!({"op":"upsert_vector","value":{"id":vector_id, "values":axis(),
             "metadata":{"model":"model","model_version":"v1"}}}),
        ),
        mutation(
            json!({"op":"put_node","value":{"labels":["Product"],"node":{
                 "id":id,"properties":{"text":id,"identifiers":[format!("SKU/{id}")],"embedding_id":vector_id},
                 "fact":{"valid_from":0,"valid_until":null,"evidence":format!("source/{id}"),"inferred":false}
            }}}),
        ),
    ]
}

fn replacement() -> Vec<ModelMutation> {
    let mut ops = vec![
        ModelMutation::DeleteNode("removed".into()),
        ModelMutation::DeleteVector("old-vector".into()),
    ];
    ops.extend(upsert("current", "new-vector"));
    ops
}

async fn search(tenant: &Tenant<'_>, request: Value) -> SearchResult {
    let request: SearchRequest = serde_json::from_value(request).unwrap();
    tenant.search(COLLECTION.into(), request).await.unwrap()
}

async fn identifier(tenant: &Tenant<'_>, id: &str) -> Vec<String> {
    let query = json!({"op":"query","query":{"valid_at":0,"text":{"mode":"identifier","text":format!("SKU/{id}")}}});
    let SearchResult::Matches { hits, .. } = search(tenant, query).await else {
        panic!("expected identifier results");
    };
    hits.into_iter().map(|hit| hit.id).collect()
}

#[derive(Serialize, Deserialize)]
struct Acknowledgement {
    prior: StreamCursor,
    page: EventPage,
    receipt: CommitReceipt,
}

#[tokio::test]
#[ignore = "child process for acknowledged_search_transaction_survives_process_kill"]
async fn search_writer_process_fixture() {
    let temp = PathBuf::from(std::env::var_os("RELAYDB_SEARCH_CRASH_ROOT").unwrap());
    let native = std::env::var("RELAYDB_SEARCH_CRASH_BACKEND").unwrap() == "native";
    let mut token = String::new();
    std::io::stdin().read_to_string(&mut token).unwrap();
    let db = Database::open(options(&temp.join("db"), native))
        .await
        .unwrap();
    let tenant = db.authenticate(&token).await.unwrap();
    let mut seed = vec![mutation(json!({"op":"define_search_index","value":{
        "source":"nodes","model":"model","model_version":"v1","dimensions":384,
        "max_records":32,"max_index_bytes":2097152}}))];
    seed.extend(upsert("removed", "old-vector"));
    tenant
        .model_transact(COLLECTION.into(), seed, None)
        .await
        .unwrap();
    search(&tenant, json!({"op":"rebuild"})).await;
    assert_eq!(identifier(&tenant, "removed").await, ["removed"]);

    let prior = tenant.event_head().await.unwrap();
    let receipt = tenant
        .model_transact(COLLECTION.into(), replacement(), Some(RECEIPT_KEY.into()))
        .await
        .unwrap();
    assert!(receipt.committed);
    let page = tenant
        .read_events(Some(prior.clone()), EventFilter::default(), 16)
        .await
        .unwrap();
    assert_eq!(page.events.len(), replacement().len());
    assert!(!page.has_more);
    assert!(
        page.events
            .iter()
            .all(|e| e.transaction_id == page.events[0].transaction_id)
    );
    assert_eq!(page.cursor, tenant.event_head().await.unwrap());
    // Atomic publication lets the parent kill only after the caller received its
    // acknowledgement. The witness contains no credential. Database handles stay live.
    let witness = Acknowledgement {
        prior,
        page,
        receipt,
    };
    fs::write(temp.join("ack.tmp"), serde_json::to_vec(&witness).unwrap()).unwrap();
    fs::rename(temp.join("ack.tmp"), temp.join("ack.json")).unwrap();
    // Bound the child's lifetime if the supervising test itself is interrupted.
    std::thread::sleep(Duration::from_secs(90));
    panic!("supervisor did not terminate acknowledged writer");
}

fn kill_after_ack(temp: &Path, token: &str, native: bool) -> Acknowledgement {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "search_writer_process_fixture",
            "--nocapture",
        ])
        .env("RELAYDB_SEARCH_CRASH_ROOT", temp)
        .env(
            "RELAYDB_SEARCH_CRASH_BACKEND",
            if native { "native" } else { "sqlite" },
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(token.as_bytes())
        .unwrap();
    let ack = temp.join("ack.json");
    let deadline = Instant::now() + Duration::from_secs(60);
    while !ack.exists() {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("writer exited before publishing an acknowledgement: {status}");
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("timed out awaiting child acknowledgement");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    let status = child.wait().unwrap();
    assert!(!status.success());
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(9));
    }
    serde_json::from_slice(&fs::read(ack).unwrap()).unwrap()
}

#[tokio::test]
async fn acknowledged_search_transaction_survives_process_kill() {
    for native in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("db");
        let db = Database::open(options(&root, native)).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        db.close().await.unwrap();
        let ack = kill_after_ack(temp.path(), &token, native);

        let db = Database::open(options(&root, native)).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        let SearchResult::Index { state } = tenant
            .search(COLLECTION.into(), SearchRequest::Status)
            .await
            .unwrap()
        else {
            panic!("expected index status")
        };
        assert!(!state.ready);
        assert!(state.indexed_watermark.is_none());

        let request = json!({"op":"query","query":{"valid_at":0,"vector":{
            "model":"model","model_version":"v1","embedding":axis(),"distance":"cosine"}}});
        let SearchResult::Matches { hits, plan, .. } = search(&tenant, request).await else {
            panic!("expected cold vector matches")
        };
        assert_eq!(plan, "stream_exact");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, "current");
        assert_eq!(hits[0].embedding_id.as_deref(), Some("new-vector"));
        assert_eq!(hits[0].evidence.as_deref(), Some("source/current"));
        assert_eq!(hits[0].vector_score, Some(1.0));

        let replay = tenant
            .read_events(Some(ack.prior), EventFilter::default(), 16)
            .await
            .unwrap();
        assert_eq!(replay.events, ack.page.events);
        assert_eq!(replay.cursor, ack.page.cursor);
        assert!(!replay.has_more);
        let retry = tenant
            .model_transact(COLLECTION.into(), replacement(), Some(RECEIPT_KEY.into()))
            .await
            .unwrap();
        assert_eq!(retry, ack.receipt);
        let changed_retry = tenant
            .model_transact(
                COLLECTION.into(),
                upsert("unexpected", "wrong-vector"),
                Some(RECEIPT_KEY.into()),
            )
            .await;
        assert!(matches!(changed_retry, Err(Error::IdempotencyConflict)));
        assert_eq!(tenant.event_head().await.unwrap(), ack.page.cursor);
        assert!(
            tenant
                .read_events(Some(ack.page.cursor), EventFilter::default(), 16)
                .await
                .unwrap()
                .events
                .is_empty()
        );

        let SearchResult::Index { state } = search(&tenant, json!({"op":"rebuild"})).await else {
            panic!("expected completed rebuild")
        };
        assert!(state.ready);
        assert_eq!((state.records, state.vectors), (1, 1));
        assert_eq!(identifier(&tenant, "current").await, ["current"]);
        assert!(identifier(&tenant, "removed").await.is_empty());
        assert!(identifier(&tenant, "unexpected").await.is_empty());
        search(&tenant, json!({"op":"verify"})).await;
        db.close().await.unwrap();
    }
}

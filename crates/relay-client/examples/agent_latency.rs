//! Measure authenticated runtime building blocks on an isolated one-record SQLite fixture.
use std::{hint::black_box, time::Instant};

use relay_core::{Database, Document, Mutation, Options};
use serde_json::json;

fn summarize(mut nanos: Vec<u128>) -> serde_json::Value {
    nanos.sort_unstable();
    let count = nanos.len();
    json!({"samples":count,"p50_ns":nanos[count/2],"p95_ns":nanos[(count*95-1)/100]})
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let db = Database::open(Options::new(temp.path())).await?;
    let (_, credential) = db.provision_tenant("agent-latency".into()).await?;
    let principal = db.authenticate(&credential).await?;
    principal
        .transact(vec![Mutation::Insert {
            collection: "knowledge".into(),
            document: Document {
                id: "txn-1".into(),
                body: json!({"epoch":1}),
            },
        }])
        .await?;
    let mut runtime = Vec::new();
    let mut auth = Vec::new();
    let mut serialization = Vec::new();
    for _ in 0..300 {
        let start = Instant::now();
        let lookup = principal
            .get_versioned("knowledge".into(), "txn-1".into())
            .await?;
        runtime.push(start.elapsed().as_nanos());
        assert_eq!(lookup.as_ref().unwrap().document.body, json!({"epoch":1}));

        let start = Instant::now();
        black_box(db.authenticate(&credential).await?);
        auth.push(start.elapsed().as_nanos());

        let start = Instant::now();
        black_box(serde_json::to_vec(&lookup)?);
        serialization.push(start.elapsed().as_nanos());
    }
    println!(
        "{}",
        json!({
            "direct_rust_versioned_get":summarize(runtime),
            "credential_authenticate":summarize(auth),
            "record_json_serialization":summarize(serialization),
        })
    );
    db.close().await?;
    Ok(())
}

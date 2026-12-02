//! Compare a reusable workflow-status aggregate with the existing live query.

use std::{error::Error, time::Instant};

use relay_core::{
    Database, Document, Mutation, Options,
    document_query::DocumentQuery,
    materialized_query::{MaterializedQuery, MaterializedQueryState},
};
use serde_json::{Value, json};

const FIXTURE_ROWS: u32 = 1_024;
const COLLECTION: &str = "call-status";

fn current(snapshot: MaterializedQuery) -> Result<Value, Box<dyn Error>> {
    let MaterializedQueryState::Current { data, .. } = snapshot.state else {
        return Err("expected a current aggregate".into());
    };
    Ok(serde_json::to_value(&data)?)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let backend = std::env::args().nth(1).ok_or("expected sqlite or native")?;
    let native = match backend.as_str() {
        "sqlite" if cfg!(feature = "sqlite-backend") => false,
        "native" if cfg!(feature = "native-storage") => true,
        _ => return Err("backend unsupported".into()),
    };
    let root = tempfile::tempdir()?;
    let mut options = Options::new(root.path());
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Database::open(options).await?;
    let (_, key) = db.provision_tenant("materialized-control".into()).await?;
    let tenant = db.authenticate(&key).await?;
    for first in (0..FIXTURE_ROWS).step_by(32) {
        let mut batch = Vec::new();
        for index in first..first + 32 {
            let status = ["completed", "failed", "pending", "running"][index as usize % 4];
            let document = Document {
                id: format!("call-{index:04}"),
                body: json!({"channel":"voice","status":status,"duration_ms":index+1}),
            };
            batch.push(Mutation::Insert {
                collection: COLLECTION.into(),
                document,
            });
        }
        tenant.transact(batch).await?;
    }
    let query: DocumentQuery = serde_json::from_value(json!({
        "scan_limit":FIXTURE_ROWS,
        "filters":[{"field":"channel","value":"voice"}],
        "select":{"kind":"grouped_aggregate","group_by":["status"],"field":"duration_ms","group_limit":8}
    }))?;
    let start = Instant::now();
    tenant
        .define_materialized_query(COLLECTION, query.clone(), None)
        .await?;
    println!(
        "{}",
        json!({"stage":"define","backend":backend,"rows":FIXTURE_ROWS,
        "elapsed_us":start.elapsed().as_secs_f64()*1e6})
    );
    let start = Instant::now();
    let built = tenant.rebuild_materialized_query(COLLECTION).await?;
    let elapsed_us = start.elapsed().as_secs_f64() * 1e6;
    let expected = current(built)?;
    assert_eq!(expected["groups"].as_array().map(Vec::len), Some(4));
    println!(
        "{}",
        json!({"stage":"rebuild","backend":backend,"rows":FIXTURE_ROWS,
        "materialized_json_bytes":serde_json::to_vec(&expected)?.len(),"elapsed_us":elapsed_us})
    );
    for sample in 0..36 {
        let order = if sample % 2 == 0 {
            [true, false]
        } else {
            [false, true]
        };
        for materialized in order {
            let start = Instant::now();
            let (result, elapsed_us) = if materialized {
                let view = tenant.inspect_materialized_query(COLLECTION).await?;
                let elapsed = start.elapsed();
                (current(view)?, elapsed.as_secs_f64() * 1e6)
            } else {
                let live = tenant
                    .query_documents(COLLECTION.into(), query.clone())
                    .await?;
                let elapsed = start.elapsed();
                assert!(live.complete);
                (
                    serde_json::to_value(live.data)?,
                    elapsed.as_secs_f64() * 1e6,
                )
            };
            assert_eq!(result, expected);
            println!(
                "{}",
                json!({"stage":"lookup","backend":backend,"sample":sample,
                "warmup":sample<6,"materialized":materialized,"elapsed_us":elapsed_us})
            );
        }
    }

    tenant
        .transact(vec![Mutation::Delete {
            collection: COLLECTION.into(),
            id: "call-0000".into(),
        }])
        .await?;
    let stale = tenant.inspect_materialized_query(COLLECTION).await?;
    assert!(matches!(stale.state, MaterializedQueryState::Stale { .. }));
    assert_ne!(
        current(tenant.rebuild_materialized_query(COLLECTION).await?)?,
        expected
    );
    println!(
        "{}",
        json!({"stage":"source_mutation","backend":backend,"invalidated":true,"rebuilt":true})
    );
    db.close().await?;
    Ok(())
}

//! Bounded indexed, scan, and grouped aggregation on a fixed corpus.
use std::{error::Error, time::Instant};

use relay_core::{Database, Document, Mutation, Options, document_query::DocumentQuery};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let backend = args.next().ok_or("expected sqlite or native")?;
    let native = match backend.as_str() {
        "sqlite" if cfg!(feature = "sqlite-backend") => false,
        "native" if cfg!(feature = "native-storage") => true,
        _ => return Err("backend unsupported".into()),
    };
    let size = args.next().ok_or("expected fixture rows")?.parse::<u32>()?;
    if !(8_192..=1_000_000).contains(&size) || args.next().is_some() {
        return Err("unsupported fixture size".into());
    }
    let root = tempfile::tempdir()?;
    let mut options = Options::new(root.path());
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let seed = Instant::now();
    let db = Database::open(options.clone()).await?;
    let (_shard, key) = db.provision_tenant("query-benchmark".into()).await?;
    let tenant = db.authenticate(&key).await?;
    for first in (0..size).step_by(32) {
        tenant.transact((first..size.min(first+32)).map(|index| {
            let label = format!("c-{:03}", index % 128);
            Mutation::Insert {
                collection:"notes".into(),
                document: Document { id:format!("row-{index:07}"), body:json!({
                    "group":label,"control":label,"amount":index,"payload":"x".repeat(192)
                })},
            }
        }).collect()).await?;
    }
    println!(
        "{}",
        json!({"stage":"seed","rows":size,"elapsed_ms":seed.elapsed().as_secs_f64()*1e3})
    );
    let build = Instant::now();
    #[cfg(feature = "native-storage")]
    if native {
        use relay_core::{IndexDefinition, IndexField, IndexKind};
        tenant
            .define_index(
                "notes".into(),
                IndexDefinition {
                    name: "group-amount".into(),
                    unique: false,
                    fields: vec![
                        IndexField {
                            field: "group".into(),
                            kind: IndexKind::Text,
                        },
                        IndexField {
                            field: "amount".into(),
                            kind: IndexKind::Signed,
                        },
                    ],
                },
                false,
            )
            .await?;
    }
    db.close().await?;
    #[cfg(feature = "sqlite-backend")]
    if !native {
        let db = rusqlite::Connection::open(
            root.path()
                .join(format!("shards/shard-{_shard:06}/data.db")),
        )?;
        db.execute_batch(r#"CREATE INDEX "relaydb_document_pair_text_67726f7570_number_616d6f756e74" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."group"') = 'text' THEN json_extract(body, '$."group"') END, CASE WHEN json_type(body, '$."amount"') IN ('integer', 'real') THEN CAST(json_extract(body, '$."amount"') AS REAL) END, id)"#)?;
    }
    println!(
        "{}",
        json!({"stage":"index_build","rows":size,"elapsed_ms":build.elapsed().as_secs_f64()*1e3})
    );
    let db = Database::open(options).await?;
    let tenant = db.authenticate(&key).await?;
    for sample in 0..36 {
        let label = format!("c-{sample:03}");
        let paired = if sample % 2 == 0 {
            ["group", "control"]
        } else {
            ["control", "group"]
        };
        let mut expected = None;
        for field in paired {
            let query: DocumentQuery = serde_json::from_value(json!({
                "through_id":"row-0008191", "scan_limit":8192,
                "filters":[{"field":field,"value":label}],
                "ranges":[{"field":"amount","min":1024,"max":3071}],
                "select":{"kind":"grouped_aggregate","group_by":["group"],"field":"amount","group_limit":8}
            }))?;
            let start = Instant::now();
            let result = tenant.query_documents("notes".into(), query).await?;
            let elapsed_us = start.elapsed().as_secs_f64() * 1e6;
            let data = serde_json::to_value(&result.data)?;
            assert!(result.complete);
            assert_eq!(data["groups"][0]["values"]["count"], 16);
            if let Some(previous) = &expected {
                assert_eq!(previous, &data);
            }
            expected = Some(data.clone());
            println!(
                "{}",
                json!({"stage":"grouped","sample":sample,"warmup":sample<6,"backend":backend,"arm":field,"elapsed_us":elapsed_us,"plan":result.plan,"data":data})
            );
        }
    }
    // The broad scan must disclose its bound instead of returning a partial
    // full-collection aggregate as complete.
    let broad = tenant
        .query_documents(
            "notes".into(),
            serde_json::from_value(json!({
                "scan_limit":8192,"select":{"kind":"statistics","fields":["group"]}
            }))?,
        )
        .await?;
    assert_eq!(broad.complete, size == 8192);
    println!("{}", json!({"stage":"broad_statistics","result":broad}));
    db.close().await?;
    Ok(())
}

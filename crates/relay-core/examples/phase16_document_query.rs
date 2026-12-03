//! Matched embedded primary and field-index aggregation controls.
use std::{error::Error, time::Instant};

use relay_core::{Database, Document, Mutation, Options, document_query::DocumentQuery};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let backend = args.next().ok_or("expected sqlite or native")?;
    let competing = match args.next().as_deref() {
        None => false,
        Some("competing") if args.next().is_none() => true,
        _ => return Err("unexpected benchmark mode".into()),
    };
    let native = match backend.as_str() {
        "native" if cfg!(feature = "native-storage") => true,
        "sqlite" if cfg!(feature = "sqlite-backend") => false,
        _ => return Err("backend unavailable in this build".into()),
    };
    let root = tempfile::tempdir()?;
    let mut options = Options::new(root.path());
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Database::open(options.clone()).await?;
    let (shard, key) = db.provision_tenant("benchmark".into()).await?;
    let tenant = db.authenticate(&key).await?;
    for batch in 0..32 {
        let writes = (batch * 32..batch * 32 + 32)
            .map(|index| {
                let group = format!("group-{:03}", index % 128);
                let mut body = json!({"indexed":group, "control":group,
                    "amount":index, "payload":"x".repeat(768)});
                if competing {
                    body["broad"] = json!("all");
                }
                Mutation::Insert {
                    collection: "documents".into(),
                    document: Document {
                        id: format!("row-{index:04}"),
                        body,
                    },
                }
            })
            .collect();
        tenant.transact(writes).await?;
    }
    #[cfg(feature = "native-storage")]
    if native {
        use relay_core::{IndexDefinition, IndexField, IndexKind};
        let fields = if competing {
            &["indexed", "broad"][..]
        } else {
            &["indexed"][..]
        };
        for &field in fields {
            tenant
                .define_index(
                    "documents".into(),
                    IndexDefinition {
                        name: if field == "broad" {
                            "broad"
                        } else {
                            "group-label"
                        }
                        .into(),
                        fields: vec![IndexField {
                            field: field.into(),
                            kind: IndexKind::Text,
                        }],
                        unique: false,
                    },
                    false,
                )
                .await?;
        }
    }
    db.close().await?;
    #[cfg(feature = "sqlite-backend")]
    if !native {
        let sqlite = rusqlite::Connection::open(
            root.path().join(format!("shards/shard-{shard:06}/data.db")),
        )?;
        sqlite.execute_batch(
            r#"CREATE INDEX "relaydb_document_text_696e6465786564" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."indexed"') = 'text' THEN json_extract(body, '$."indexed"') END, id)"#,
        )?;
        if competing {
            sqlite.execute_batch(
                r#"CREATE INDEX "relaydb_document_text_62726f6164" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."broad"') = 'text' THEN json_extract(body, '$."broad"') END, id)"#,
            )?;
        }
    }
    #[cfg(not(feature = "sqlite-backend"))]
    let _ = shard;
    let db = Database::open(options).await?;
    let tenant = db.authenticate(&key).await?;
    for sample in 0..160 {
        let order = if sample % 2 == 0 {
            ["control", "indexed"]
        } else {
            ["indexed", "control"]
        };
        for field in order {
            let selective = json!({"field":field,"value":format!("group-{:03}",sample % 128)});
            let filters = if competing {
                vec![json!({"field":"broad","value":"all"}), selective]
            } else {
                vec![selective]
            };
            let query: DocumentQuery = serde_json::from_value(json!({
                "scan_limit":1_024,
                "filters":filters,
                "select":{"kind":"full_aggregate","field":"amount"},
            }))?;
            let started = Instant::now();
            let result = tenant.query_documents("documents".into(), query).await?;
            let elapsed_us = started.elapsed().as_secs_f64() * 1e6;
            let values = match result.data {
                relay_core::document_query::DocumentQueryData::FullAggregate {
                    values: Some(values),
                } if result.complete => values,
                _ => return Err("expected a complete aggregate".into()),
            };
            assert_eq!(values.count, 8);
            assert_eq!(values.sum, Some((3_584 + 8 * (sample % 128)) as f64));
            println!(
                "{}",
                json!({"backend":backend,"sample":sample,"mode":field,"warmup":sample<10,
                    "elapsed_us":elapsed_us,"plan":result.plan,"values":values})
            );
        }
    }
    db.close().await?;
    Ok(())
}

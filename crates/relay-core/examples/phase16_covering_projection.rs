//! Compare covering and hydrated reads with the same declared index.
use relay_core::{
    Database, Document, Mutation, Options, Tenant,
    document_query::{DocumentAccess, DocumentQuery, DocumentQueryData, DocumentSelection},
};
use serde_json::{Value, json};
use std::{error::Error, path::Path, time::Instant};

fn bytes(path: &Path) -> std::io::Result<u64> {
    if path.is_dir() {
        path.read_dir()?
            .try_fold(0u64, |total, entry| Ok(total + bytes(&entry?.path())?))
    } else {
        Ok(path.metadata()?.len())
    }
}

async fn mutation_control(actor: &Tenant<'_>, phase: &str) -> relay_core::Result<()> {
    for sample in 0..36 {
        let began = Instant::now();
        actor.transact(vec![Mutation::Upsert {
            collection:"docs".into(), document:Document { id:"control".into(),
                body:json!({"category":format!("mutation-{}",sample % 2),"data":"x".repeat(768)}) },
        }]).await?;
        println!(
            "{}",
            json!({"stage":"mutation","phase":phase,"sample":sample,"warmup":sample<6,
            "elapsed_us":began.elapsed().as_secs_f64()*1e6})
        );
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let backend = std::env::args().nth(1).ok_or("expected sqlite or native")?;
    let native = match backend.as_str() {
        "sqlite" if cfg!(feature = "sqlite-backend") => false,
        "native" if cfg!(feature = "native-shared-wal") => true,
        _ => return Err("backend unsupported in this build".into()),
    };
    let root = tempfile::tempdir()?;
    let mut options = Options::new(root.path());
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Database::open(options.clone()).await?;
    let (_shard, key) = db.provision_tenant("covering-fixture".into()).await?;
    let actor = db.authenticate(&key).await?;
    for start in (0..8192).step_by(32) {
        actor.transact((start..start+32).map(|row| Mutation::Insert {
            collection:"docs".into(), document:Document { id:format!("doc-{row:07}"),
                body:json!({"category":format!("category-{:04}",row % 512),"data":"x".repeat(768)}) },
        }).collect()).await?;
    }
    mutation_control(&actor, "without_index").await?;
    db.close().await?;
    let before = bytes(root.path())?;
    let start = Instant::now();
    #[cfg(feature = "native-storage")]
    if native {
        use relay_core::{IndexDefinition, IndexField, IndexKind};
        let db = Database::open(options.clone()).await?;
        db.authenticate(&key)
            .await?
            .define_index(
                "docs".into(),
                IndexDefinition {
                    name: "docs-category".into(),
                    unique: false,
                    fields: vec![IndexField {
                        field: "category".into(),
                        kind: IndexKind::Text,
                    }],
                },
                false,
            )
            .await?;
        db.close().await?;
    }
    #[cfg(feature = "sqlite-backend")]
    if !native {
        let path = root
            .path()
            .join(format!("shards/shard-{_shard:06}/data.db"));
        let db = rusqlite::Connection::open(path)?;
        db.execute_batch(r#"CREATE INDEX "relaydb_document_text_63617465676f7279" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."category"') = 'text' THEN json_extract(body, '$."category"') END, id)"#)?;
    }
    println!(
        "{}",
        json!({"stage":"index_build","before_live_bytes":before,"after_live_bytes":bytes(root.path())?,"elapsed_ms":start.elapsed().as_secs_f64()*1e3})
    );
    let db = Database::open(options).await?;
    let actor = db.authenticate(&key).await?;
    for sample in 0..66 {
        let category = format!("category-{sample:04}");
        for cover in if sample % 2 == 0 {
            [false, true]
        } else {
            [true, false]
        } {
            for count in [false, true] {
                let select = match (cover, count) {
                    (true, true) => DocumentSelection::CoveredCount,
                    (false, true) => DocumentSelection::FullAggregate { field: None },
                    (true, false) => DocumentSelection::ProjectedRecords {
                        fields: vec!["category".into()],
                        limit: 8,
                    },
                    (false, false) => DocumentSelection::IndexedRecords { limit: 8 },
                };
                let query = DocumentQuery {
                    after_id: None,
                    through_id: None,
                    scan_limit: 64,
                    filters: vec![relay_core::document_query::DocumentEquality {
                        field: "category".into(),
                        value: Value::String(category.clone()),
                    }],
                    ranges: Vec::new(),
                    select,
                };
                let start = Instant::now();
                let got = actor.query_documents("docs".into(), query).await?;
                let elapsed_us = start.elapsed().as_secs_f64() * 1e6;
                assert_eq!(got.complete, count);
                let plan = got.plan.unwrap();
                assert_eq!(
                    plan.access,
                    if cover {
                        DocumentAccess::CoveringIndex
                    } else {
                        DocumentAccess::FieldIndex
                    }
                );
                let records: Vec<String> = match got.data {
                    DocumentQueryData::Records { records } => records
                        .into_iter()
                        .map(|record| record.document.id)
                        .collect(),
                    DocumentQueryData::ProjectedRecords { records } => records
                        .into_iter()
                        .map(|record| {
                            assert_eq!(record.fields["category"], category);
                            record.id
                        })
                        .collect(),
                    DocumentQueryData::CoveredCount { count: Some(16) } => Vec::new(),
                    DocumentQueryData::FullAggregate {
                        values: Some(values),
                    } if values.count == 16 => Vec::new(),
                    other => return Err(format!("unexpected result {other:?}").into()),
                };
                if !count {
                    assert_eq!(
                        records,
                        (0..8)
                            .map(|step| format!("doc-{:07}", sample + step * 512))
                            .collect::<Vec<_>>()
                    );
                }
                println!(
                    "{}",
                    json!({"stage":"read","sample":sample,"backend":backend,
                    "cover":cover,"count":count,"warmup":sample<6,"elapsed_us":elapsed_us,"plan":plan})
                );
            }
        }
    }
    mutation_control(&actor, "with_index").await?;
    db.close().await?;
    Ok(())
}

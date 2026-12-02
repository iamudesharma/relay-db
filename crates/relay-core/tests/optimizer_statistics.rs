#![cfg(feature = "optimizer-statistics")]

use relay_core::{
    Database, Document, Error, Mutation, Options, Role,
    document_query::{
        DocumentQuery, DocumentQueryResult,
        optimizer_stats::{OptimizerStatisticsReason, OptimizerStatisticsStatus},
    },
};
use serde_json::json;

fn request() -> DocumentQuery {
    serde_json::from_value(json!({
        "scan_limit":160,
        "filters":[{"field":"active","value":true},{"field":"tier","value":"rare"}],
        "select":{"kind":"full_aggregate","field":"amount"}
    }))
    .unwrap()
}

fn row(i: u32) -> Document {
    Document {
        id: format!("doc-{i:04}"),
        body: json!({"active":i < 112, "tier":if i < 12 {"rare"} else {"common"}, "amount":(i!=127).then_some(i)}),
    }
}

fn count(result: &DocumentQueryResult) -> u64 {
    assert!(result.complete);
    serde_json::to_value(&result.data).unwrap()["values"]["count"]
        .as_u64()
        .unwrap()
}

#[cfg(feature = "native-storage")]
fn indexes() -> [relay_core::IndexDefinition; 3] {
    use relay_core::{IndexDefinition, IndexField, IndexKind};
    let active = IndexField {
        field: "active".into(),
        kind: IndexKind::Bool,
    };
    let tier = IndexField {
        field: "tier".into(),
        kind: IndexKind::Text,
    };
    let amount = IndexField {
        field: "amount".into(),
        kind: IndexKind::Signed,
    };
    [
        IndexDefinition {
            name: "active".into(),
            fields: vec![active.clone()],
            unique: false,
        },
        IndexDefinition {
            name: "tier".into(),
            fields: vec![tier],
            unique: false,
        },
        IndexDefinition {
            name: "active-amount".into(),
            fields: vec![active, amount],
            unique: false,
        },
    ]
}

#[cfg(feature = "sqlite-backend")]
const SQLITE_INDEXES: &str = concat!(
    r#"CREATE INDEX "relaydb_document_bool_616374697665" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."active"') IN ('true', 'false') THEN json_extract(body, '$."active"') END, id);"#,
    r#"CREATE INDEX "relaydb_document_text_74696572" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."tier"') = 'text' THEN json_extract(body, '$."tier"') END, id);"#,
    r#"CREATE INDEX "relaydb_document_pair_bool_616374697665_number_616d6f756e74" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."active"') IN ('true', 'false') THEN json_extract(body, '$."active"') END, CASE WHEN json_type(body, '$."amount"') IN ('integer', 'real') THEN CAST(json_extract(body, '$."amount"') AS REAL) END, id);"#,
);

#[tokio::test]
async fn optimizer_statistics_are_durable_scoped_and_advisory() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut options = Options::new(root.path());
        options.native_storage = native;
        let db = Database::open(options.clone()).await.unwrap();
        let (_shard, owner_key) = db.provision_tenant("shop".into()).await.unwrap();
        let (_, other_key) = db.provision_tenant("other".into()).await.unwrap();
        let scoped = db
            .issue_credential(
                "shop".into(),
                "default".into(),
                Role::Writer,
                Some("notes".into()),
                3600,
            )
            .await
            .unwrap();
        let reader = db
            .issue_credential(
                "shop".into(),
                "default".into(),
                Role::Reader,
                Some("notes".into()),
                3600,
            )
            .await
            .unwrap();
        let tenant = db.authenticate(&owner_key).await.unwrap();
        for start in (0..128).step_by(32) {
            tenant
                .transact(
                    (start..start + 32)
                        .map(|i| Mutation::Insert {
                            collection: "notes".into(),
                            document: row(i),
                        })
                        .collect(),
                )
                .await
                .unwrap();
        }
        #[cfg(feature = "native-storage")]
        if native {
            for index in indexes() {
                tenant
                    .define_index("notes".into(), index, false)
                    .await
                    .unwrap();
            }
        }
        db.close().await.unwrap();
        #[cfg(feature = "sqlite-backend")]
        if !native {
            let path = root
                .path()
                .join(format!("shards/shard-{_shard:06}/data.db"));
            rusqlite::Connection::open(path)
                .unwrap()
                .execute_batch(SQLITE_INDEXES)
                .unwrap();
        }

        let db = Database::open(options.clone()).await.unwrap();
        let tenant = db.authenticate(&scoped.api_key).await.unwrap();
        let forbidden = db.authenticate(&reader.api_key).await.unwrap();
        assert!(matches!(
            forbidden.refresh_optimizer_statistics("notes".into()).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            tenant.refresh_optimizer_statistics("other".into()).await,
            Err(Error::Forbidden)
        ));
        let baseline = tenant
            .query_documents("notes".into(), request())
            .await
            .unwrap();
        assert_eq!(count(&baseline), 12);
        let baseline_plan = baseline.plan.as_ref().unwrap();
        assert_eq!(baseline_plan.actual_candidates, 112);
        assert_eq!(
            baseline_plan.optimizer_statistics.as_ref().unwrap().status,
            OptimizerStatisticsStatus::Unavailable
        );
        let before = tenant.event_head().await.unwrap();

        let reported = tenant
            .refresh_optimizer_statistics("notes".into())
            .await
            .unwrap();
        assert_eq!(reported.source_sequence, before.sequence);
        assert_eq!(tenant.event_head().await.unwrap(), before);
        assert_eq!(reported.row_count, Some(128));
        let composite = reported
            .indexes
            .iter()
            .find(|r| r.fields.len() == 2)
            .unwrap();
        assert_eq!(composite.entries, Some(127));
        assert_eq!(composite.prefix_distinct_estimates, [2, 127]);
        assert_eq!(composite.coverage, Some(127.0 / 128.0));
        let expected = serde_json::to_value(&baseline.data).unwrap();
        db.close().await.unwrap();

        let db = Database::open(options.clone()).await.unwrap();
        let tenant = db.authenticate(&scoped.api_key).await.unwrap();
        let other = db.authenticate(&other_key).await.unwrap();
        let isolated = other
            .query_documents("notes".into(), request())
            .await
            .unwrap();
        assert_eq!(count(&isolated), 0);
        assert_eq!(
            isolated
                .plan
                .unwrap()
                .optimizer_statistics
                .unwrap()
                .generation,
            None
        );
        let hinted = tenant
            .query_documents("notes".into(), request())
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&hinted.data).unwrap(), expected);
        let hinted_plan = hinted.plan.unwrap();
        let diagnostic = hinted_plan.optimizer_statistics.unwrap();
        assert_eq!(diagnostic.status, OptimizerStatisticsStatus::Ready);
        assert_eq!(diagnostic.generation, Some(reported.generation));
        assert_eq!(hinted_plan.actual_candidates, 12);
        assert_eq!(diagnostic.first_probe_estimated_rows, Some(12));
        assert_eq!(diagnostic.suggested_first_index, hinted_plan.index);
        println!(
            "{}",
            json!({"native":native,"rows":128,"baseline_hydrated":baseline_plan.actual_candidates,
            "baseline_postings":baseline_plan.index_candidates,"hint_hydrated":hinted_plan.actual_candidates,
            "hint_postings":hinted_plan.index_candidates,"source_generation":diagnostic.generation})
        );

        tenant
            .transact(vec![Mutation::Delete {
                collection: "notes".into(),
                id: "doc-0000".into(),
            }])
            .await
            .unwrap();
        let stale = tenant
            .query_documents("notes".into(), request())
            .await
            .unwrap();
        assert_eq!(count(&stale), 11);
        let diagnostic = stale.plan.unwrap().optimizer_statistics.unwrap();
        assert_eq!(diagnostic.status, OptimizerStatisticsStatus::Stale);
        assert_eq!(
            diagnostic.reason,
            Some(OptimizerStatisticsReason::SourceWatermarkChanged)
        );
        assert!(diagnostic.suggested_first_index.is_none());
        let advanced = tenant
            .refresh_optimizer_statistics("notes".into())
            .await
            .unwrap();
        assert!(advanced.generation > reported.generation);
        assert_eq!(advanced.row_count, Some(127));

        let (updated, refreshed) = tokio::join!(
            tenant.transact(vec![Mutation::Insert {
                collection: "notes".into(),
                document: row(0)
            }]),
            tenant.refresh_optimizer_statistics("notes".into())
        );
        updated.unwrap();
        refreshed.unwrap();
        let result = tenant
            .query_documents("notes".into(), request())
            .await
            .unwrap();
        assert_eq!(count(&result), 12);
        let result = result.plan.unwrap().optimizer_statistics.unwrap();
        assert!(matches!(
            result.status,
            OptimizerStatisticsStatus::Ready | OptimizerStatisticsStatus::Stale
        ));
        let _ = tenant
            .refresh_optimizer_statistics("notes".into())
            .await
            .unwrap();
        #[cfg(feature = "native-storage")]
        if native {
            tenant
                .define_index("notes".into(), indexes()[0].clone(), true)
                .await
                .unwrap();
        }
        db.close().await.unwrap();
        #[cfg(feature = "sqlite-backend")]
        if !native {
            let path = root
                .path()
                .join(format!("shards/shard-{_shard:06}/data.db"));
            rusqlite::Connection::open(path)
                .unwrap()
                .execute_batch("DROP INDEX relaydb_document_bool_616374697665")
                .unwrap();
        }
        let db = Database::open(options.clone()).await.unwrap();
        let tenant = db.authenticate(&scoped.api_key).await.unwrap();
        let replaced = tenant
            .query_documents("notes".into(), request())
            .await
            .unwrap();
        assert_eq!(count(&replaced), 12);
        assert_eq!(
            replaced.plan.unwrap().optimizer_statistics.unwrap().reason,
            Some(OptimizerStatisticsReason::IndexDeclarationsChanged)
        );
        let other = db.authenticate(&other_key).await.unwrap();
        let neighbor = other
            .refresh_optimizer_statistics("notes".into())
            .await
            .unwrap();
        db.purge_tenant("shop".into()).await.unwrap();
        assert!(matches!(
            db.authenticate(&owner_key).await,
            Err(Error::Unauthorized)
        ));
        let neighbor_plan = other
            .query_documents("notes".into(), request())
            .await
            .unwrap()
            .plan
            .unwrap();
        assert_eq!(
            neighbor_plan.optimizer_statistics.unwrap().generation,
            Some(neighbor.generation)
        );
        db.close().await.unwrap();
    }
}

#[cfg(all(feature = "sqlite-backend", feature = "native-storage"))]
#[tokio::test]
async fn optimizer_statistics_restore_and_drop_only_derived_state_during_conversion() {
    for native in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let mut options = Options::new(root.path().join("live"));
        options.native_storage = native;
        let db = Database::open(options.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("archive".into()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        tenant
            .transact(vec![Mutation::Insert {
                collection: "notes".into(),
                document: row(0),
            }])
            .await
            .unwrap();
        let saved = tenant
            .refresh_optimizer_statistics("notes".into())
            .await
            .unwrap();
        let archive = root.path().join("backup");
        db.backup(archive.clone()).await.unwrap();
        options.data_dir = root.path().join("restored");
        Database::restore_backup(archive.clone(), options.data_dir.clone())
            .await
            .unwrap();
        let restored = Database::open(options.clone()).await.unwrap();
        let tenant = restored.authenticate(&key).await.unwrap();
        let result = tenant
            .query_documents("notes".into(), request())
            .await
            .unwrap();
        assert_eq!(count(&result), 1);
        assert_eq!(
            result
                .plan
                .unwrap()
                .optimizer_statistics
                .unwrap()
                .generation,
            Some(saved.generation)
        );
        restored.close().await.unwrap();

        options.data_dir = root.path().join("converted");
        options.native_storage = !native;
        Database::convert_storage_backup(archive, options.clone())
            .await
            .unwrap();
        let converted = Database::open(options).await.unwrap();
        let tenant = converted.authenticate(&key).await.unwrap();
        let result = tenant
            .query_documents("notes".into(), request())
            .await
            .unwrap();
        assert_eq!(count(&result), 1);
        assert_eq!(
            result.plan.unwrap().optimizer_statistics.unwrap().status,
            OptimizerStatisticsStatus::Unavailable
        );
        converted.close().await.unwrap();
    }
}

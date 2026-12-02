#![cfg(feature = "advanced-document-query")]

use relay_core::{
    Database, Document, Error, Mutation, Options, Role,
    document_query::{DocumentAccess, DocumentQuery, DocumentQueryData, join::DocumentJoin},
};
use serde_json::{Value, json};

fn write(collection: &str, id: &str, body: Value) -> Mutation {
    Mutation::Upsert {
        collection: collection.into(),
        document: Document {
            id: id.into(),
            body,
        },
    }
}

#[tokio::test]
async fn covering_requires_exact_postings_and_preserves_projection_on_fallback() {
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
        let (_shard, key) = db.provision_tenant("tenant".into()).await.unwrap();
        let actor = db.authenticate(&key).await.unwrap();
        actor
            .transact(vec![
                write(
                    "notes",
                    "a",
                    json!({"active":true,"name":"pilot","mirror":"pilot","amount":2,"extra":null}),
                ),
                write(
                    "notes",
                    "b",
                    json!({"active":true,"name":"pilot","mirror":"pilot","amount":3}),
                ),
                write(
                    "notes",
                    "c",
                    json!({"active":true,"name":"other","mirror":"other","amount":8}),
                ),
                write("notes", "d", json!({"name":"pilot","mirror":"pilot"})),
            ])
            .await
            .unwrap();
        #[cfg(feature = "native-storage")]
        if native {
            use relay_core::{IndexDefinition, IndexField, IndexKind};
            actor
                .define_index(
                    "notes".into(),
                    IndexDefinition {
                        name: "name-active".into(),
                        unique: false,
                        fields: vec![
                            IndexField {
                                field: "name".into(),
                                kind: IndexKind::Text,
                            },
                            IndexField {
                                field: "active".into(),
                                kind: IndexKind::Bool,
                            },
                        ],
                    },
                    false,
                )
                .await
                .unwrap();
        }
        db.close().await.unwrap();
        #[cfg(feature = "sqlite-backend")]
        if !native {
            rusqlite::Connection::open(root.path().join(format!("shards/shard-{_shard:06}/data.db")))
                .unwrap().execute_batch(r#"CREATE INDEX "relaydb_document_pair_text_6e616d65_bool_616374697665" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."name"') = 'text' THEN json_extract(body, '$."name"') END, CASE WHEN json_type(body, '$."active"') IN ('true', 'false') THEN json_extract(body, '$."active"') END, id)"#).unwrap();
        }
        let db = Database::open(options.clone()).await.unwrap();
        let actor = db.authenticate(&key).await.unwrap();
        let query = |field, select: Value, after: Option<&str>| -> DocumentQuery {
            serde_json::from_value(json!({"scan_limit":8,"after_id":after,
                "filters":[{"field":field,"value":"pilot"},{"field":"active","value":true}],"select":select})).unwrap()
        };
        let output = json!({"kind":"projected_records","fields":["name","active"],"limit":8});
        let pair = actor
            .query_documents("notes".into(), query("name", output.clone(), None))
            .await
            .unwrap();
        assert!(pair.complete);
        let plan = pair.plan.unwrap();
        assert_eq!(plan.access, DocumentAccess::CoveringIndex);
        assert_eq!((plan.document_batches, plan.decoded_bytes), (0, 0));
        let scan = actor
            .query_documents("notes".into(), query("mirror", output, None))
            .await
            .unwrap();
        assert_eq!(scan.plan.unwrap().access, DocumentAccess::Documents);
        assert_eq!(
            serde_json::to_value(pair.data).unwrap(),
            serde_json::to_value(scan.data).unwrap()
        );

        let page = json!({"kind":"projected_records","fields":["name"],"limit":1});
        let first = actor
            .query_documents("notes".into(), query("name", page.clone(), None))
            .await
            .unwrap();
        assert_eq!(first.next_after.as_deref(), Some("a"));
        let second = actor
            .query_documents(
                "notes".into(),
                query("name", page, first.next_after.as_deref()),
            )
            .await
            .unwrap();
        assert!(second.complete);
        assert!(
            matches!(second.data,DocumentQueryData::ProjectedRecords{records} if records[0].id=="b")
        );
        let count = json!({"kind":"covered_count"});
        let result = actor
            .query_documents("notes".into(), query("name", count.clone(), None))
            .await
            .unwrap();
        assert_eq!(result.plan.unwrap().access, DocumentAccess::CoveringIndex);
        assert!(matches!(
            result.data,
            DocumentQueryData::CoveredCount { count: Some(2) }
        ));

        let fallback = actor
            .query_documents(
                "notes".into(),
                query(
                    "name",
                    json!({"kind":"projected_records","fields":["extra"],"limit":8}),
                    None,
                ),
            )
            .await
            .unwrap();
        assert_eq!(fallback.plan.unwrap().access, DocumentAccess::FieldIndex);
        assert!(
            matches!(fallback.data,DocumentQueryData::ProjectedRecords{records}
            if records[0].fields["extra"].is_null() && !records[1].fields.contains_key("extra"))
        );
        #[cfg(feature = "relayql")]
        {
            let result = actor.relayql(r#"SELECT name, active FROM notes WHERE name = "pilot" AND active = true ORDER BY id LIMIT 8"#,8).await.unwrap();
            assert_eq!(result.plan.unwrap().access, DocumentAccess::CoveringIndex);
            assert!(
                matches!(result.data,DocumentQueryData::ProjectedRecords{records} if records.len()==2)
            );
            let grouped = actor.relayql(r#"SELECT STATS(amount) FROM notes WHERE amount >= 2 AND amount <= 3 GROUP BY name LIMIT 8"#,8).await.unwrap();
            assert!(
                matches!(grouped.data,DocumentQueryData::GroupedAggregate{groups:Some(groups), ..} if groups[0].values.sum==Some(5.0))
            );
            assert!(
                actor
                    .relayql("SELECT * FROM notes ORDER BY id DESC", 8)
                    .await
                    .is_err()
            );
            assert!(
                actor
                    .relayql("SELECT * FROM notes; SELECT * FROM notes", 8)
                    .await
                    .is_err()
            );
        }
        actor
            .transact(vec![
                Mutation::Delete {
                    collection: "notes".into(),
                    id: "a".into(),
                },
                write(
                    "notes",
                    "b",
                    json!({"active":false,"name":"pilot","mirror":"pilot"}),
                ),
            ])
            .await
            .unwrap();
        db.close().await.unwrap();
        let db = Database::open(options).await.unwrap();
        let actor = db.authenticate(&key).await.unwrap();
        let result = actor
            .query_documents("notes".into(), query("name", count, None))
            .await
            .unwrap();
        assert!(matches!(
            result.data,
            DocumentQueryData::CoveredCount { count: Some(0) }
        ));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn join_uses_one_scoped_snapshot_and_bounds_its_left_scan() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut options = Options::new(root.path());
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
        let (_, other_key) = db.provision_tenant("other".into()).await.unwrap();
        let actor = db.authenticate(&key).await.unwrap();
        let other = db.authenticate(&other_key).await.unwrap();
        actor
            .transact(vec![
                write("orders", "a", json!({"customer":"shared","state":"old"})),
                write("orders", "b", json!({"customer":"missing"})),
                write("orders", "c", json!({"customer":"shared","state":"old"})),
                write("orders", "d", json!({"customer":null})),
                write("people", "shared", json!({"tag":"old"})),
            ])
            .await
            .unwrap();
        other
            .transact(vec![write(
                "people",
                "missing",
                json!({"tag":"other-tenant"}),
            )])
            .await
            .unwrap();
        let grant = db
            .issue_credential(
                "tenant".into(),
                "default".into(),
                Role::Reader,
                Some("orders".into()),
                60,
            )
            .await
            .unwrap();
        let constrained = db.authenticate(&grant.api_key).await.unwrap();
        let join = |after: Option<String>, scan_limit, limit| DocumentJoin {
            left: "orders".into(),
            right: "people".into(),
            left_key: "customer".into(),
            after_id: after,
            scan_limit,
            limit,
            left_fields: vec!["state".into()],
            right_fields: vec!["tag".into()],
        };
        assert!(matches!(
            constrained.join_documents(join(None, 8, 2)).await,
            Err(Error::Forbidden)
        ));
        assert!(
            other
                .join_documents(join(None, 8, 2))
                .await
                .unwrap()
                .rows
                .is_empty()
        );
        let first = actor.join_documents(join(None, 2, 2)).await.unwrap();
        assert_eq!(first.rows.len(), 1);
        assert!(!first.complete);
        assert_eq!(first.next_after.as_deref(), Some("b"));
        let second = actor
            .join_documents(join(first.next_after, 2, 2))
            .await
            .unwrap();
        assert!(second.complete);
        assert_eq!(second.rows[0].left.id, "c");

        let (read, write) = tokio::join!(
            actor.join_documents(join(None, 8, 8)),
            actor.transact(vec![
                write("orders", "a", json!({"customer":"shared","state":"new"})),
                write("orders", "c", json!({"customer":"shared","state":"new"})),
                write("people", "shared", json!({"tag":"new"})),
            ])
        );
        write.unwrap();
        let read = read.unwrap();
        assert_eq!(read.rows.len(), 2);
        for record in read.rows {
            assert_eq!(record.left.fields["state"], record.right.fields["tag"]);
        }
        db.close().await.unwrap();
    }
}

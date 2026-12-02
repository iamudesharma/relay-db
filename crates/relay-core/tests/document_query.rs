use relay_core::{
    Database, Document, Error, Mutation, Options, Role, Tenant,
    document_query::{
        DocumentAccess, DocumentEquality, DocumentQuery, DocumentQueryData, DocumentRange,
        DocumentSelection,
    },
};
use serde_json::{Value, json};

const LITERAL: &str = "customer's value'); OR 1=1 --";

#[cfg(feature = "sqlite-backend")]
const SQLITE_AMOUNT_INDEX: &str = r#"CREATE INDEX "relaydb_document_number_616d6f756e74" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."amount"') IN ('integer', 'real') THEN CAST(json_extract(body, '$."amount"') AS REAL) END, id)"#;

#[cfg(all(feature = "sqlite-backend", feature = "advanced-document-query"))]
const SQLITE_PAIR_INDEX: &str = r#"CREATE INDEX "relaydb_document_pair_text_67726f7570_number_616d6f756e74" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."group"') = 'text' THEN json_extract(body, '$."group"') END, CASE WHEN json_type(body, '$."amount"') IN ('integer', 'real') THEN CAST(json_extract(body, '$."amount"') AS REAL) END, id)"#;

#[tokio::test]
async fn competing_declared_indexes_select_a_proven_smaller_interval() {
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
        let (_shard, key) = db.provision_tenant("candidate".into()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        tenant.transact((0..16).map(|row| Mutation::Insert {
            collection: "notes".into(),
            document: Document { id: format!("doc-{row:02}"), body: json!({
                "group": "broad", "tag": if row >= 14 { "rare" } else { "common" }, "amount":row
            }) },
        }).collect()).await.unwrap();
        #[cfg(feature = "native-storage")]
        if native {
            for field in ["group", "tag"] {
                tenant
                    .define_index(
                        "notes".into(),
                        relay_core::IndexDefinition {
                            name: field.into(),
                            fields: vec![relay_core::IndexField {
                                field: field.into(),
                                kind: relay_core::IndexKind::Text,
                            }],
                            unique: false,
                        },
                        false,
                    )
                    .await
                    .unwrap();
            }
        }
        db.close().await.unwrap();
        #[cfg(feature = "sqlite-backend")]
        if !native {
            let sqlite = rusqlite::Connection::open(
                root.path()
                    .join(format!("shards/shard-{_shard:06}/data.db")),
            )
            .unwrap();
            sqlite.execute_batch(concat!(
                r#"CREATE INDEX "relaydb_document_text_67726f7570" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."group"') = 'text' THEN json_extract(body, '$."group"') END, id);"#,
                r#"CREATE INDEX "relaydb_document_text_746167" ON documents(tenant_id, partition_id, collection, CASE WHEN json_type(body, '$."tag"') = 'text' THEN json_extract(body, '$."tag"') END, id);"#,
            )).unwrap();
        }
        let db = Database::open(options).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let result = tenant.query_documents("notes".into(), typed_request(json!({
            "scan_limit":4, "filters":[{"field":"group","value":"broad"},{"field":"tag","value":"rare"}],
            "select":{"kind":"full_aggregate","field":"amount"},
        }))).await.unwrap();
        assert!(result.complete);
        assert!(
            matches!(result.data, DocumentQueryData::FullAggregate { values: Some(values) }
            if values.count == 2 && values.sum == Some(29.0))
        );
        let plan = result.plan.unwrap();
        assert_eq!(plan.access, DocumentAccess::FieldIndex);
        assert_eq!(
            plan.index.as_deref(),
            Some(if native {
                "tag"
            } else {
                "relaydb_document_text_746167"
            })
        );
        assert_eq!(plan.actual_candidates, 2);
        assert_eq!(plan.index_candidates, 7);
        assert_eq!(plan.index_candidate_budget, 10);
        db.close().await.unwrap();
    }
}

async fn put(actor: &Tenant<'_>, collection: &str, id: &str, body: Value) {
    actor
        .transact(vec![Mutation::Insert {
            collection: collection.into(),
            document: Document {
                id: id.into(),
                body,
            },
        }])
        .await
        .unwrap();
}

fn typed_request(value: Value) -> DocumentQuery {
    serde_json::from_value(value).unwrap()
}

#[cfg(not(feature = "advanced-document-query"))]
#[tokio::test]
async fn advanced_query_requires_opt_in() {
    let root = tempfile::tempdir().unwrap();
    let mut options = Options::new(root.path());
    options.native_storage = !cfg!(feature = "sqlite-backend");
    let db = Database::open(options).await.unwrap();
    let (_, key) = db.provision_tenant("advanced".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let response = tenant
        .query_documents(
            "notes".into(),
            typed_request(json!({
                "scan_limit":1, "select":{"kind":"statistics"}
            })),
        )
        .await;
    assert!(matches!(
        response,
        Err(Error::Invalid("advanced document queries are disabled"))
    ));
    db.close().await.unwrap();
}

#[cfg(feature = "advanced-document-query")]
#[tokio::test]
async fn advanced_pair_grouping_and_snapshot_statistics_are_bounded() {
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
        let (_shard, key) = db.provision_tenant("advanced".into()).await.unwrap();
        let (_, other) = db.provision_tenant("other-advanced".into()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        for (id, body) in [
            ("a", json!({"group":"common","amount":22})),
            ("b", json!({"group":"common","amount":31})),
            ("c", json!({"group":"rare","amount":4,"marker":null})),
            ("d", json!({"group":"rare","amount":5,"marker":1})),
            ("e", json!({"group":"rare","amount":5,"marker":1.0})),
            ("f", json!({"group":"rare","amount":null})),
            ("g", json!({"group":"rare"})),
            ("h", json!({"group":"rare","amount":6})),
        ] {
            put(&tenant, "notes", id, body).await;
        }
        put(
            &db.authenticate(&other).await.unwrap(),
            "notes",
            "c",
            json!({"group":"rare","amount":4}),
        )
        .await;
        #[cfg(feature = "native-storage")]
        if native {
            tenant
                .define_index(
                    "notes".into(),
                    relay_core::IndexDefinition {
                        name: "group-amount".into(),
                        unique: false,
                        fields: vec![
                            relay_core::IndexField {
                                field: "group".into(),
                                kind: relay_core::IndexKind::Text,
                            },
                            relay_core::IndexField {
                                field: "amount".into(),
                                kind: relay_core::IndexKind::Signed,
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
            rusqlite::Connection::open(
                root.path()
                    .join(format!("shards/shard-{_shard:06}/data.db")),
            )
            .unwrap()
            .execute_batch(SQLITE_PAIR_INDEX)
            .unwrap();
        }
        let db = Database::open(options.clone()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let query = |selection: Value, after: Option<&str>, scan_limit| {
            typed_request(json!({
                "after_id":after, "scan_limit":scan_limit,
                "filters":[{"field":"group","value":"rare"}],
                "ranges":[{"field":"amount","min":4,"max":5}],
                "select":selection,
            }))
        };
        let selection = json!({"kind":"grouped_aggregate","group_by":["group","marker"],"field":"amount","group_limit":3});
        let grouped = tenant
            .query_documents("notes".into(), query(selection.clone(), None, 3))
            .await
            .unwrap();
        assert!(grouped.complete);
        let plan = grouped.plan.unwrap();
        assert_eq!(plan.access, DocumentAccess::FieldIndex);
        assert_eq!(plan.estimated_candidates, Some(3));
        assert_eq!(plan.actual_candidates, 3);
        assert_eq!(
            plan.index.as_deref(),
            Some(if native {
                "group-amount"
            } else {
                "relaydb_document_pair_text_67726f7570_number_616d6f756e74"
            })
        );
        let groups = serde_json::to_value(grouped.data).unwrap();
        assert_eq!(groups["groups"].as_array().unwrap().len(), 2);
        assert_eq!(groups["groups"][0]["key"][1]["kind"], "null");
        assert_eq!(
            groups["groups"][1]["values"],
            json!({"count":2,"numeric_count":2,"sum":10.0,"min":5,"max":5,"avg":5.0})
        );

        let limited = tenant
            .query_documents(
                "notes".into(),
                query(
                    json!({
                        "kind":"grouped_aggregate","group_by":["marker"],"group_limit":1
                    }),
                    None,
                    3,
                ),
            )
            .await
            .unwrap();
        assert!(!limited.complete && limited.next_after.is_none());
        assert!(
            matches!(limited.data,DocumentQueryData::GroupedAggregate {groups:None,incomplete_reason:Some(reason)} if reason=="group_limit")
        );
        let statistics = tenant
            .query_documents(
                "notes".into(),
                query(json!({"kind":"statistics","fields":["marker"]}), None, 3),
            )
            .await
            .unwrap();
        assert!(
            matches!(statistics.data, DocumentQueryData::Statistics {version:1,row_count:Some(3),sampled_rows:3,fields} if fields[0].distinct_scalars==1 && fields[0].null_rows==1 && !fields[0].distinct_capped)
        );
        let partial = tenant
            .query_documents(
                "notes".into(),
                typed_request(json!({
                    "scan_limit":2,"select":{"kind":"statistics","fields":["marker"]}
                })),
            )
            .await
            .unwrap();
        assert!(!partial.complete);
        assert!(matches!(
            partial.data,
            DocumentQueryData::Statistics {
                row_count: None,
                sampled_rows: 2,
                ..
            }
        ));
        let counts = tenant
            .query_documents(
                "notes".into(),
                typed_request(json!({
                    "scan_limit":8,"select":{"kind":"statistics"}
                })),
            )
            .await
            .unwrap();
        assert_eq!(counts.plan.unwrap().access, DocumentAccess::Keys);
        assert!(matches!(
            counts.data,
            DocumentQueryData::Statistics {
                row_count: Some(8),
                ..
            }
        ));
        let first = tenant
            .query_documents(
                "notes".into(),
                query(json!({"kind":"indexed_records","limit":1}), None, 3),
            )
            .await
            .unwrap();
        assert_eq!(first.next_after.as_deref(), Some("c"));
        let next = tenant
            .query_documents(
                "notes".into(),
                query(
                    json!({"kind":"indexed_records","limit":8}),
                    first.next_after.as_deref(),
                    3,
                ),
            )
            .await
            .unwrap();
        assert!(
            matches!(next.data,DocumentQueryData::Records { records } if records.iter().map(|r|r.document.id.as_str()).collect::<Vec<_>>()==["d","e"])
        );
        tenant
            .transact(vec![
                Mutation::Delete {
                    collection: "notes".into(),
                    id: "d".into(),
                },
                Mutation::Upsert {
                    collection: "notes".into(),
                    document: Document {
                        id: "f".into(),
                        body: json!({"group":"rare","amount":5}),
                    },
                },
            ])
            .await
            .unwrap();
        db.close().await.unwrap();
        let db = Database::open(options).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let updated = tenant
            .query_documents(
                "notes".into(),
                query(json!({"kind":"indexed_records","limit":8}), None, 3),
            )
            .await
            .unwrap();
        assert!(
            matches!(updated.data,DocumentQueryData::Records { records } if records.iter().map(|r|r.document.id.as_str()).collect::<Vec<_>>()==["c","e","f"])
        );
        let sparse = tenant.query_documents("notes".into(),typed_request(json!({
            "scan_limit":8,"filters":[{"field":"group","value":"rare"}], "select":{"kind":"full_aggregate"}
        }))).await.unwrap();
        assert_eq!(sparse.plan.unwrap().access, DocumentAccess::Documents);
        assert!(
            matches!(sparse.data,DocumentQueryData::FullAggregate{values:Some(v)} if v.count==5)
        );
        db.close().await.unwrap();
    }
}

async fn phase16_document_query(options: Options, indexed: bool) {
    let root = options.data_dir.clone();
    let native = options.native_storage;
    let db = Database::open(options.clone()).await.unwrap();
    let (shard, api_key) = db.provision_tenant("typed-query".into()).await.unwrap();
    let (_, other_key) = db.provision_tenant("other-tenant".into()).await.unwrap();
    let writer = db.authenticate(&api_key).await.unwrap();
    let other = db.authenticate(&other_key).await.unwrap();
    for (id, body) in [
        (
            "a",
            json!({"amount":9_007_199_254_740_994_i64,"active":true}),
        ),
        (
            "b",
            json!({"amount":9_007_199_254_740_993_i64,"active":true}),
        ),
        ("c", json!({"amount":9_007_199_254_740_992.0,"active":true})),
        (
            "d",
            json!({"amount":9_007_199_254_740_993_i64,"active":false}),
        ),
        ("e", json!({"amount":null,"active":true})),
        ("f", json!({"active":true})),
    ] {
        put(&writer, "orders", id, body).await;
    }
    put(
        &other,
        "orders",
        "alias",
        json!({"amount":9_007_199_254_740_993_i64,"active":true}),
    )
    .await;
    put(
        &writer,
        "other",
        "alias",
        json!({"amount":9_007_199_254_740_993_i64,"active":true}),
    )
    .await;
    #[cfg(feature = "native-storage")]
    if indexed && native {
        for (name, fields) in [
            (
                "amount-leading-sparse",
                vec![
                    relay_core::IndexField {
                        field: "amount".into(),
                        kind: relay_core::IndexKind::Float,
                    },
                    relay_core::IndexField {
                        field: "missing".into(),
                        kind: relay_core::IndexKind::Bool,
                    },
                ],
            ),
            (
                "amount-real",
                vec![relay_core::IndexField {
                    field: "amount".into(),
                    kind: relay_core::IndexKind::Float,
                }],
            ),
        ] {
            writer
                .define_index(
                    "orders".into(),
                    relay_core::IndexDefinition {
                        name: name.into(),
                        fields,
                        unique: false,
                    },
                    false,
                )
                .await
                .unwrap();
        }
    }
    db.close().await.unwrap();
    #[cfg(feature = "sqlite-backend")]
    if indexed && !native {
        let db = rusqlite::Connection::open(root.join(format!("shards/shard-{shard:06}/data.db")))
            .unwrap();
        db.execute_batch(SQLITE_AMOUNT_INDEX).unwrap();
    }
    #[cfg(not(feature = "sqlite-backend"))]
    let _ = (root, shard);
    let db = Database::open(options).await.unwrap();
    let grant = db
        .issue_credential(
            "typed-query".into(),
            "default".into(),
            Role::Reader,
            Some("orders".into()),
            60,
        )
        .await
        .unwrap();
    let reader = db.authenticate(&grant.api_key).await.unwrap();
    let records = |after, limit| {
        typed_request(json!({
            "scan_limit": 16,
            "after_id": after,
            "through_id": "d",
            "select": {"kind":"indexed_records","limit":limit},
            "filters": [{"field":"active","value":true}],
            "ranges": [{"field":"amount","min":9_007_199_254_740_993_i64}],
        }))
    };
    let first = reader
        .query_documents("orders".into(), records(None, 1))
        .await
        .unwrap();
    let explanation = first.plan.unwrap();
    assert_eq!(
        explanation.access,
        if indexed {
            DocumentAccess::FieldIndex
        } else {
            DocumentAccess::Documents
        }
    );
    assert_eq!(
        explanation.index.as_deref(),
        match (indexed, native) {
            (true, true) => Some("amount-real"),
            (true, false) => Some("relaydb_document_number_616d6f756e74"),
            _ => None,
        }
    );
    assert_eq!(explanation.residual_predicates, ["active", "amount"]);
    assert_eq!(first.next_after.as_deref(), Some("a"));
    assert!(
        matches!(first.data, DocumentQueryData::Records { records } if records[0].document.id == "a")
    );
    let last = reader
        .query_documents("orders".into(), records(first.next_after, 8))
        .await
        .unwrap();
    assert!(last.complete);
    assert!(
        matches!(last.data,DocumentQueryData::Records { records } if records.len()==1 && records[0].document.id=="b")
    );

    let aggregate = |limit| {
        typed_request(json!({
            "scan_limit": limit,
            "select": {"kind":"full_aggregate","field":"amount"},
            "filters":[{"field":"active","value":true}],
            "ranges":[{"field":"amount","min":9_007_199_254_740_993_i64}],
        }))
    };
    let result = reader
        .query_documents("orders".into(), aggregate(16))
        .await
        .unwrap();
    assert!(result.complete);
    let DocumentQueryData::FullAggregate {
        values: Some(values),
    } = result.data
    else {
        panic!("missing complete aggregate");
    };
    assert_eq!(values.count, 2);
    assert_eq!(values.numeric_count, 2);
    assert_eq!(
        values.min.unwrap().as_i64(),
        Some(9_007_199_254_740_993_i64)
    );
    assert_eq!(
        values.max.unwrap().as_i64(),
        Some(9_007_199_254_740_994_i64)
    );
    let partial = reader
        .query_documents("orders".into(), aggregate(1))
        .await
        .unwrap();
    assert!(!partial.complete);
    assert_eq!(partial.next_after, None);
    assert!(matches!(
        partial.data,
        DocumentQueryData::FullAggregate { values: None }
    ));
    let plan = partial.plan.unwrap();
    if indexed {
        assert_eq!(plan.index_candidates, 2);
        assert_eq!(
            plan.fallback_reason.as_deref(),
            Some("index_candidate_budget")
        );
    }
    assert!(matches!(
        reader.query_documents("other".into(), aggregate(16)).await,
        Err(Error::Forbidden)
    ));
    db.close().await.unwrap();
}

#[cfg(feature = "sqlite-backend")]
#[tokio::test]
async fn sqlite_field_index_and_full_aggregate() {
    for indexed in [false, true] {
        let root = tempfile::tempdir().unwrap();
        phase16_document_query(Options::new(root.path()), indexed).await;
    }
}

#[cfg(feature = "native-storage")]
#[tokio::test]
async fn native_field_index_and_full_aggregate() {
    for indexed in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let mut options = Options::new(root.path());
        options.native_storage = true;
        phase16_document_query(options, indexed).await;
    }
}

async fn full_aggregate_uses_one_snapshot(options: Options) {
    let db = Database::open(options).await.unwrap();
    let (_, api_key) = db.provision_tenant("aggregation".into()).await.unwrap();
    let reader_key = db
        .issue_credential(
            "aggregation".into(),
            "default".into(),
            Role::Reader,
            Some("scores".into()),
            60,
        )
        .await
        .unwrap();
    let writer = db.authenticate(&api_key).await.unwrap();
    let reader = db.authenticate(&reader_key.api_key).await.unwrap();
    let upsert = |i, value| Mutation::Upsert {
        collection: "scores".into(),
        document: Document {
            id: format!("row-{i:04}"),
            body: json!({"value":value}),
        },
    };
    for block in 0..34 {
        writer
            .transact(
                (block * 32..block * 32 + 32)
                    .map(|i| upsert(i, 1))
                    .collect(),
            )
            .await
            .unwrap();
    }
    put(&writer, "scores", "missing", json!({})).await;
    put(&writer, "scores", "null", json!({"value":null})).await;
    put(&writer, "scores", "string", json!({"value":"2"})).await;
    let stats = || {
        typed_request(json!({
            "scan_limit": 1_200, "select": {"kind":"full_aggregate","field":"value"}
        }))
    };
    let count = reader
        .query_documents(
            "scores".into(),
            typed_request(json!({
                "scan_limit":1_200,"select":{"kind":"full_aggregate"}
            })),
        )
        .await
        .unwrap();
    assert!(count.complete);
    assert_eq!(count.plan.as_ref().unwrap().access, DocumentAccess::Keys);
    assert_eq!(count.plan.unwrap().decoded_bytes, 0);
    assert!(
        matches!(count.data,DocumentQueryData::FullAggregate{values:Some(v)} if v.count==1091 && v.sum.is_none() && v.avg.is_none())
    );

    let write = writer.transact((0..32).map(|i| upsert(i, 2)).collect());
    let read = reader.query_documents("scores".into(), stats());
    let (committed, concurrent) = tokio::join!(write, read);
    committed.unwrap();
    let concurrent = concurrent.unwrap();
    let final_result = reader
        .query_documents("scores".into(), stats())
        .await
        .unwrap();
    for (result, after_commit) in [(concurrent, false), (final_result, true)] {
        assert!(result.complete);
        let DocumentQueryData::FullAggregate {
            values: Some(values),
        } = result.data
        else {
            panic!("missing complete final values")
        };
        assert_eq!(values.count, 1091);
        assert_eq!(values.numeric_count, 1088);
        assert_eq!(values.min.unwrap().as_i64(), Some(1));
        let sum = values.sum.unwrap();
        assert!(sum == 1120.0 || (!after_commit && sum == 1088.0));
        assert_eq!(
            values.max.unwrap().as_i64(),
            Some(if sum == 1120.0 { 2 } else { 1 }),
        );
        assert_eq!(values.avg.unwrap(), sum / 1088.0);
    }
    let empty = reader
        .query_documents(
            "scores".into(),
            typed_request(json!({
                "scan_limit":1,"after_id":"final","through_id":"final",
                "select":{"kind":"full_aggregate","field":"value"}
            })),
        )
        .await
        .unwrap();
    assert!(empty.complete);
    assert!(
        matches!(empty.data,DocumentQueryData::FullAggregate{values:Some(v)} if v.count==0 && v.sum.is_none() && v.min.is_none() && v.max.is_none() && v.avg.is_none())
    );
    for id in ["a", "b"] {
        put(&writer, "overflow", id, json!({"value":f64::MAX})).await;
    }
    assert!(matches!(
        writer.query_documents("overflow".into(), stats()).await,
        Err(Error::Invalid("document sum exceeds finite range"))
    ));
    db.close().await.unwrap();
}

#[cfg(feature = "sqlite-backend")]
#[tokio::test]
async fn sqlite_full_aggregate_uses_one_snapshot() {
    let root = tempfile::tempdir().unwrap();
    full_aggregate_uses_one_snapshot(Options::new(root.path())).await;
}

#[cfg(feature = "native-storage")]
#[tokio::test]
async fn native_full_aggregate_uses_one_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let mut options = Options::new(root.path());
    options.native_storage = true;
    full_aggregate_uses_one_snapshot(options).await;
}

fn filtered(select: DocumentSelection) -> DocumentQuery {
    DocumentQuery {
        after_id: None,
        through_id: None,
        scan_limit: 2,
        filters: vec![
            DocumentEquality {
                field: "label".into(),
                value: json!(LITERAL),
            },
            DocumentEquality {
                field: "active".into(),
                value: json!(true),
            },
        ],
        ranges: vec![],
        select,
    }
}

async fn page_boundaries_and_aggregate_keep_partition_and_collection_scope(options: Options) {
    let db = Database::open(options).await.unwrap();
    let (_, owner) = db.provision_tenant("alpha".into()).await.unwrap();
    let (_, other) = db.provision_tenant("neighbor".into()).await.unwrap();
    let (_, partition) = db
        .provision_partition("alpha".into(), "private".into(), "member".into())
        .await
        .unwrap();
    let reader = db
        .issue_credential(
            "alpha".into(),
            "default".into(),
            Role::Reader,
            Some("notes".into()),
            60,
        )
        .await
        .unwrap();
    let owner = db.authenticate(&owner).await.unwrap();
    let other = db.authenticate(&other).await.unwrap();
    let partition = db.authenticate(&partition).await.unwrap();
    let reader = db.authenticate(&reader.api_key).await.unwrap();
    put(
        &owner,
        "notes",
        "a",
        json!({"label":LITERAL,"active":1,"weight":101}),
    )
    .await;
    put(
        &owner,
        "notes",
        "b",
        json!({"label":LITERAL,"active":false,"weight":102}),
    )
    .await;
    put(
        &owner,
        "notes",
        "c",
        json!({"label":LITERAL,"active":true,"weight":2}),
    )
    .await;
    put(
        &owner,
        "notes",
        "d",
        json!({"label":LITERAL,"active":true,"weight":"4"}),
    )
    .await;
    put(
        &owner,
        "notes",
        "e",
        json!({"label":LITERAL,"active":true,"weight":3.25}),
    )
    .await;
    let decoy = json!({"label":LITERAL,"active":true,"weight":2048});
    put(&other, "notes", "aa", decoy.clone()).await;
    put(&partition, "notes", "ab", decoy.clone()).await;
    put(&owner, "hidden", "ac", decoy).await;

    let first = reader
        .query_documents(
            "notes".into(),
            filtered(DocumentSelection::Records { limit: 1 }),
        )
        .await
        .unwrap();
    assert_eq!(first.scanned, 2);
    assert!(!first.complete);
    assert_eq!(first.next_after.as_deref(), Some("b"));
    let DocumentQueryData::Records { records } = first.data else {
        panic!("expected records")
    };
    assert!(records.is_empty());

    let mut query = filtered(DocumentSelection::Records { limit: 1 });
    query.after_id = first.next_after;
    let next = reader.query_documents("notes".into(), query).await.unwrap();
    assert_eq!(next.next_after.as_deref(), Some("c"));
    let DocumentQueryData::Records { records } = next.data else {
        panic!("expected records")
    };
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].document.id, "c");

    let mut query = filtered(DocumentSelection::Aggregate {
        sum_field: Some("weight".into()),
    });
    query.after_id = Some("b".into());
    query.through_id = Some("e".into());
    query.scan_limit = 3;
    let aggregate = reader.query_documents("notes".into(), query).await.unwrap();
    assert!(aggregate.complete);
    assert_eq!(aggregate.scanned, 3);
    assert!(
        matches!(aggregate.data, DocumentQueryData::Aggregate {count:3,sum:Some(v),sum_values:2} if v==5.25)
    );

    let count_page = reader
        .query_documents(
            "notes".into(),
            DocumentQuery {
                after_id: Some("b".into()),
                through_id: Some("e".into()),
                scan_limit: 2,
                filters: vec![],
                ranges: vec![],
                select: DocumentSelection::Aggregate { sum_field: None },
            },
        )
        .await
        .unwrap();
    assert_eq!(count_page.scanned, 2);
    assert_eq!(count_page.next_after.as_deref(), Some("d"));
    assert!(!count_page.complete);
    assert!(matches!(
        count_page.data,
        DocumentQueryData::Aggregate {
            count: 2,
            sum: None,
            sum_values: 0
        }
    ));

    assert!(matches!(
        reader
            .query_documents(
                "hidden".into(),
                filtered(DocumentSelection::Aggregate { sum_field: None })
            )
            .await,
        Err(Error::Forbidden)
    ));
    let mut invalid = filtered(DocumentSelection::Aggregate { sum_field: None });
    invalid.filters[0].field = "label[0]".into();
    assert!(matches!(
        reader.query_documents("notes".into(), invalid).await,
        Err(Error::Invalid(_))
    ));
    db.close().await.unwrap();
}

#[cfg(feature = "sqlite-backend")]
#[tokio::test]
async fn sqlite_structured_document_query() {
    let directory = tempfile::tempdir().unwrap();
    page_boundaries_and_aggregate_keep_partition_and_collection_scope(Options::new(
        directory.path(),
    ))
    .await;
}

#[cfg(feature = "native-storage")]
#[tokio::test]
async fn native_structured_document_query() {
    let directory = tempfile::tempdir().unwrap();
    let mut options = Options::new(directory.path());
    options.native_storage = true;
    page_boundaries_and_aggregate_keep_partition_and_collection_scope(options).await;
}

async fn range_and_numeric_edges(options: Options) {
    let db = Database::open(options).await.unwrap();
    let (_, owner) = db.provision_tenant("alpha".into()).await.unwrap();
    let owner = db.authenticate(&owner).await.unwrap();
    for i in 0..40 {
        put(
            &owner,
            "numbers",
            &format!("row-{i:02}"),
            json!({"amount":i}),
        )
        .await;
    }
    put(&owner, "numbers", "row-40", json!({"amount":null})).await;
    put(&owner, "numbers", "row-41", json!({"amount":true})).await;
    put(&owner, "numbers", "row-42", json!({"amount":"35"})).await;
    put(&owner, "numbers", "row-43", json!({"amount":i64::MAX})).await;
    put(
        &owner,
        "numbers",
        "row-44",
        json!({"amount":i64::MAX as f64}),
    )
    .await;
    put(&owner, "numbers", "row-45", json!({"amount":u64::MAX})).await;
    put(&owner, "numbers", "row-46", json!({})).await;

    let aggregate = |after: Option<&str>| DocumentQuery {
        after_id: after.map(str::to_owned),
        through_id: Some("row-38".into()),
        scan_limit: 33,
        filters: vec![],
        ranges: vec![DocumentRange {
            field: "amount".into(),
            min: Some(30.into()),
            max: Some(38.into()),
        }],
        select: DocumentSelection::Aggregate {
            sum_field: Some("amount".into()),
        },
    };
    let result = owner
        .query_documents("numbers".into(), aggregate(None))
        .await
        .unwrap();
    assert_eq!(result.scanned, 33);
    assert!(!result.complete);
    assert_eq!(result.next_after.as_deref(), Some("row-32"));
    assert!(matches!(
        result.data,
        DocumentQueryData::Aggregate {
            count: 3,
            sum: Some(sum),
            sum_values: 3
        } if sum == 93.0
    ));
    let result = owner
        .query_documents("numbers".into(), aggregate(result.next_after.as_deref()))
        .await
        .unwrap();
    assert!(result.complete);
    assert_eq!(result.scanned, 6);
    assert!(matches!(
        result.data,
        DocumentQueryData::Aggregate {
            count: 6,
            sum: Some(sum),
            sum_values: 6
        } if sum == 213.0
    ));

    // Signed 64-bit endpoints stay exact alongside wider stored integers and
    // Float64. An explicit null still differs from a missing property.
    for (filter, id) in [(json!(i64::MAX), "row-43"), (json!(null), "row-40")] {
        let query = DocumentQuery {
            after_id: Some("row-39".into()),
            through_id: None,
            scan_limit: 8,
            filters: vec![DocumentEquality {
                field: "amount".into(),
                value: filter,
            }],
            ranges: vec![],
            select: DocumentSelection::Records { limit: 8 },
        };
        let result = owner
            .query_documents("numbers".into(), query)
            .await
            .unwrap();
        let DocumentQueryData::Records { records } = result.data else {
            panic!("expected records")
        };
        assert!(result.complete);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].document.id, id);
    }
    let mut query = aggregate(Some("row-39"));
    query.through_id = None;
    query.ranges[0].min = Some(i64::MAX.into());
    query.ranges[0].max = Some(i64::MAX.into());
    let result = owner
        .query_documents("numbers".into(), query)
        .await
        .unwrap();
    assert!(matches!(
        result.data,
        DocumentQueryData::Aggregate {
            count: 1,
            sum_values: 1,
            ..
        }
    ));

    for bounds in [
        (None, None),
        (Some(2.into()), Some(1.into())),
        (Some(u64::MAX.into()), None),
    ] {
        let mut query = aggregate(None);
        (query.ranges[0].min, query.ranges[0].max) = bounds;
        assert!(matches!(
            owner.query_documents("numbers".into(), query).await,
            Err(Error::Invalid(_))
        ));
    }
    let mut query = aggregate(Some("row-38"));
    query.ranges[0].max = None;
    let result = owner
        .query_documents("numbers".into(), query)
        .await
        .unwrap();
    assert!(result.complete);
    assert_eq!(result.scanned, 0);
    assert!(matches!(
        relay_core::with_request_deadline(
            std::time::Duration::ZERO,
            owner.query_documents("numbers".into(), aggregate(None))
        )
        .await,
        Err(Error::DeadlineExceeded)
    ));
    db.close().await.unwrap();
}

#[cfg(feature = "sqlite-backend")]
#[tokio::test]
async fn sqlite_structured_numeric_ranges() {
    let directory = tempfile::tempdir().unwrap();
    range_and_numeric_edges(Options::new(directory.path())).await;
}

#[cfg(feature = "native-shared-wal")]
#[tokio::test]
async fn native_shared_wal_structured_numeric_ranges() {
    let directory = tempfile::tempdir().unwrap();
    let mut options = Options::new(directory.path());
    options.native_storage = true;
    options.native_durability = relay_core::NativeDurability::Global;
    range_and_numeric_edges(options).await;
}

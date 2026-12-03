#![cfg(feature = "native-multimodel")]

use relay_core::{retrieval::SearchRequest, *};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const COLLECTION: &str = "items";
const PRICE: u64 = 9_007_199_254_740_993;

fn embedding() -> Embedding {
    let mut values = vec![0.; 384];
    values[0] = 1.;
    Embedding {
        id: "p1".into(),
        values,
        metadata: BTreeMap::from([
            ("model".into(), "catalog".into()),
            ("model_version".into(), "v1".into()),
            ("evidence".into(), "catalog/sku".into()),
        ]),
    }
}

fn put(properties: Value) -> ModelMutation {
    ModelMutation::PutVector {
        embedding: embedding(),
        properties,
    }
}

async fn search(t: &Tenant<'_>, request: Value) -> Result<Value> {
    let request: SearchRequest = serde_json::from_value(request)?;
    Ok(serde_json::to_value(
        t.search(COLLECTION.into(), request).await?,
    )?)
}

fn query(at: i64, filter: Value) -> Value {
    json!({"op":"query","query":{"valid_at":at,"filter":filter,"vector":{
        "model":"catalog","model_version":"v1","distance":"cosine","embedding":embedding().values
    }}})
}

async fn check_properties(t: &Tenant<'_>) {
    let row = search(t, json!({"op":"get_vector","id":"p1"}))
        .await
        .unwrap();
    assert_eq!(row["kind"], "vector");
    assert_eq!(row["tenant_id"], "shop");
    assert_eq!(row["partition_id"], "default");
    assert_eq!(row["collection"], COLLECTION);
    assert_eq!(row["model"], "catalog");
    assert_eq!(row["model_version"], "v1");
    assert_eq!(row["dimensions"], 384);
    assert_eq!(row["metric"], "cosine");
    assert!(row["watermark"].is_string());
    let record = &row["record"];
    assert_eq!(
        record["embedding"],
        serde_json::to_value(embedding()).unwrap()
    );
    assert!(record["version"].as_i64().unwrap() > 0);
    assert!(record["created_at_ms"].is_number());
    assert!(record["modified_at_ms"].is_number());
    assert_eq!(record["properties"]["price"], PRICE);
    assert_eq!(record["properties"]["stock"], true);
    assert_eq!(record["properties"]["attributes"]["ports"][0], "USB-C");
    assert!(matches!(
        search(t, json!({"op":"get_vector","id":"missing"})).await,
        Err(Error::NotFound)
    ));
    let eligible = query(
        10,
        json!({"equal":{"stock":true,"model":"catalog"},"ranges":[{"field":"price","min":PRICE}]}),
    );
    let excluded = [
        query(9, json!({})),
        query(20, json!({})),
        query(10, json!({"equal":{"stock":"true"}})),
        query(10, json!({"ranges":[{"field":"price","max":PRICE-1}]})),
    ];
    for rebuild in [false, true] {
        if rebuild {
            search(t, json!({"op":"rebuild"})).await.unwrap();
            let id = json!({"op":"query","query":{"valid_at":15,"text":{"mode":"identifier","text":"SKU/42"}}});
            assert_eq!(search(t, id).await.unwrap()["hits"][0]["id"], "p1");
        }
        let matches = search(t, eligible.clone()).await.unwrap();
        let hit = &matches["hits"][0];
        assert_eq!(hit["id"], "p1");
        assert_eq!(hit["evidence"], "catalog/sku");
        assert_eq!(hit["valid_from"], 10);
        assert_eq!(hit["valid_until"], 20);
        assert!(hit["vector_version"].is_number());
        for request in &excluded {
            assert_eq!(search(t, request.clone()).await.unwrap()["hits"], json!([]));
        }
    }
    // Both legacy access paths still return the original string map and values.
    let original = embedding();
    let stored = t
        .embedding(COLLECTION.into(), original.id.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.metadata, original.metadata);
    assert_eq!(stored.values, original.values);
    let nearest = t
        .nearest(
            COLLECTION.into(),
            original.values,
            Distance::Cosine,
            original.metadata,
            1,
        )
        .await
        .unwrap();
    assert_eq!(nearest[0].id, "p1");
}

#[tokio::test]
async fn direct_vector_properties_are_typed_atomic_temporal_and_recoverable() {
    for native in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::new(dir.path().join("store"));
        opts.native_storage = native;
        let db = Database::open(opts.clone()).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let t = db.authenticate(&token).await.unwrap();
        let spec: ModelMutation =
            serde_json::from_value(json!({"op":"define_search_index","value":{
                "source":"vectors","model":"catalog","model_version":"v1","dimensions":384,
                "max_records":16,"max_index_bytes":2097152
            }}))
            .unwrap();
        let ops = vec![
            spec.clone(),
            put(
                json!({"stock":true,"price":PRICE,"valid_from":10,"valid_until":20,
            "text":"folding stand","identifiers":["SKU/42"],"attributes":{"ports":["USB-C"]}}),
            ),
        ];
        let key = Some("create".to_owned());
        t.model_transact(COLLECTION.into(), ops.clone(), key.clone())
            .await
            .unwrap();
        let head = t.event_head().await.unwrap();
        t.model_transact(COLLECTION.into(), ops, key).await.unwrap();
        assert_eq!(t.event_head().await.unwrap(), head);
        check_properties(&t).await;
        let reader = db
            .issue_credential(
                "shop".into(),
                "default".into(),
                Role::TenantReader,
                Some(COLLECTION.into()),
                60,
            )
            .await
            .unwrap();
        let reader = db.authenticate(&reader.api_key).await.unwrap();
        let get = SearchRequest::GetVector { id: "p1".into() };
        assert!(reader.search(COLLECTION.into(), get.clone()).await.is_ok());
        assert!(matches!(
            reader.search("other".into(), get.clone()).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            reader
                .model_transact(COLLECTION.into(), vec![put(json!({}))], None)
                .await,
            Err(Error::Forbidden)
        ));
        let (_, other_key) = db.provision_tenant("other".into()).await.unwrap();
        let other = db.authenticate(&other_key).await.unwrap();
        assert!(matches!(
            other.search(COLLECTION.into(), get).await,
            Err(Error::NotFound)
        ));

        let mut reserved = embedding();
        reserved
            .metadata
            .insert("\0relaydb.vector_properties.v1".into(), "{}".into());
        let mut forged = embedding();
        forged
            .metadata
            .insert("evidence".into(), "relaydb:voice-turn:forged".into());
        let bad = vec![
            ModelMutation::UpsertVector(forged.clone()),
            ModelMutation::UpsertVector(reserved),
            put(json!(["wrong shape"])),
            put(json!({"bad\0key":0})),
            put(json!({"evidence":"untrusted"})),
            put(json!({"model":"collision"})),
            put(json!({"valid_from":"10"})),
            put(json!({"valid_until":u64::MAX})),
            put(json!({"valid_from":10,"valid_until":10})),
            put(json!({"text":true})),
            put(json!({"identifiers":[1]})),
            put(json!({"large":"x".repeat(8193)})),
        ];
        for invalid in bad {
            let res = t
                .model_transact(
                    COLLECTION.into(),
                    vec![ModelMutation::DeleteVector("p1".into()), invalid],
                    None,
                )
                .await;
            assert!(matches!(res, Err(Error::Invalid(_))), "{res:?}");
            assert_eq!(t.event_head().await.unwrap(), head);
        }
        let ids = t
            .read_events(None, Default::default(), 16)
            .await
            .unwrap()
            .events
            .into_iter()
            .map(|event| event.event_id)
            .collect::<Vec<_>>();
        let archive = dir.path().join("typed-backup");
        db.backup(archive.clone()).await.unwrap();
        let mut converted = Options::new(dir.path().join("converted"));
        converted.native_storage = !native;
        Database::convert_storage_backup(archive, converted.clone())
            .await
            .unwrap();
        let destination = Database::open(converted).await.unwrap();
        let converted_tenant = destination.authenticate(&token).await.unwrap();
        // Storage conversion rotates the cursor generation and may renumber sequences.
        assert_ne!(
            converted_tenant.event_head().await.unwrap().generation,
            head.generation
        );
        let converted_ids = converted_tenant
            .read_events(None, Default::default(), 16)
            .await
            .unwrap()
            .events
            .into_iter()
            .map(|event| event.event_id)
            .collect::<Vec<_>>();
        assert_eq!(converted_ids, ids);
        check_properties(&converted_tenant).await;
        destination.close().await.unwrap();
        let reopened = Database::open(opts).await.unwrap();
        let t = reopened.authenticate(&token).await.unwrap();
        check_properties(&t).await;
        // Legacy upsert remains a complete replacement and clears old fields.
        t.model_transact(
            COLLECTION.into(),
            vec![ModelMutation::UpsertVector(embedding())],
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            search(&t, query(15, json!({"equal":{"stock":true}})))
                .await
                .unwrap()["hits"],
            json!([])
        );
        let result = search(&t, query(20, json!({}))).await.unwrap();
        assert_eq!(result["hits"][0]["id"], "p1");
        assert_eq!(result["hits"][0]["valid_until"], Value::Null);
        let current = search(&t, json!({"op":"get_vector","id":"p1"}))
            .await
            .unwrap();
        assert_eq!(current["record"]["properties"], json!({}));
        // A legacy collection could contain this user string before a definition
        // existed. Installing a definition must not turn it into verified evidence.
        t.model_transact(
            "legacy".into(),
            vec![ModelMutation::UpsertVector(forged)],
            None,
        )
        .await
        .unwrap();
        t.model_transact("legacy".into(), vec![spec], None)
            .await
            .unwrap();
        assert!(matches!(
            t.search(
                "legacy".into(),
                SearchRequest::GetVector { id: "p1".into() }
            )
            .await,
            Err(Error::Invalid(_))
        ));
        let q = serde_json::from_value(query(10, json!({}))).unwrap();
        assert!(matches!(
            t.search("legacy".into(), q).await,
            Err(Error::Invalid(_))
        ));
        let other_space = serde_json::from_value(json!({"op":"define_search_index","value":{
            "source":"vectors","model":"catalog","model_version":"v2","dimensions":384
        }}))
        .unwrap();
        t.model_transact(COLLECTION.into(), vec![other_space], None)
            .await
            .unwrap();
        assert!(matches!(
            search(&t, json!({"op":"get_vector","id":"p1"})).await,
            Err(Error::Invalid(_))
        ));
        reopened.close().await.unwrap();
    }
}

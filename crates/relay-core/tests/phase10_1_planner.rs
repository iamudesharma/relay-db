#![cfg(feature = "native-multimodel")]
use relay_core::{
    Database, Error, ModelMutation, Options, Tenant,
    retrieval::{CandidateSource, PlanReason, SearchFallback, SearchRequest, SearchResult},
};
use serde_json::{Value, json};

async fn call(tenant: &Tenant<'_>, request: Value) -> relay_core::Result<SearchResult> {
    let request: SearchRequest = serde_json::from_value(request).unwrap();
    tenant.search("items".into(), request).await
}

#[tokio::test]
async fn exact_policy_and_identifier_use_their_bounded_sources() {
    for native in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::new(dir.path());
        options.native_storage = native;
        let db = Database::open(options).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        let define = json!({"op":"define_search_index","value":{
            "source":"documents","model":"demo","model_version":"v1","dimensions":384,
            "max_records":64,"max_index_bytes":4194304}});
        let mut ops: Vec<ModelMutation> = vec![serde_json::from_value(define).unwrap()];
        let mut embedding = vec![0.0_f32; 384];
        embedding[0] = 1.0;
        for id in ["a", "b", "c"] {
            ops.push(
                serde_json::from_value(json!({"op":"upsert_vector","value":{
                "id":id,"values":embedding,"metadata":{"model":"demo","model_version":"v1"}}}))
                .unwrap(),
            );
            ops.push(
                serde_json::from_value(json!({"op":"document","value":{"op":"upsert",
                "collection":"items","document":{"id":id,"body":{
                    "embedding_id":id,"text":"available folding stand","stock":id!="a",
                    "identifiers":[format!("SKU-{id}")]}}}}))
                .unwrap(),
            );
        }
        tenant
            .model_transact("items".into(), ops, None)
            .await
            .unwrap();

        let vector = json!({"valid_at":1,"vector":{"model":"demo","model_version":"v1","embedding":embedding},
            "mode":"hnsw","limit":1,"rank_window":1,"require_complete":true});
        let query = |query: Value| json!({"op":"query","query":query});
        let initial = call(&tenant, query(vector.clone())).await.unwrap();
        let SearchResult::Matches {
            plan_details,
            approximate,
            ..
        } = initial
        else {
            panic!("{initial:?}")
        };
        assert!(!approximate);
        assert_eq!(
            plan_details.fallback,
            Some(SearchFallback::IndexUnavailable)
        );

        call(&tenant, json!({"op":"rebuild"})).await.unwrap();
        let warm = call(&tenant, query(vector.clone())).await.unwrap();
        let SearchResult::Matches {
            plan_details,
            approximate,
            ..
        } = warm
        else {
            panic!("{warm:?}")
        };
        assert!(!approximate);
        assert_eq!(plan_details.reason, PlanReason::CompleteRequired);
        assert_eq!(plan_details.vector_candidates, Some(3));

        let mut hybrid = vector.clone();
        hybrid["text"] = json!({"text":"folding"});
        assert!(matches!(
            call(&tenant, query(hybrid)).await,
            Err(Error::Overloaded)
        ));

        let mut recall = vector;
        recall["require_complete"] = json!(false);
        recall["min_recall"] = json!(0.95);
        let scoped = call(&tenant, query(recall.clone())).await.unwrap();
        let SearchResult::Matches {
            plan_details,
            approximate,
            ..
        } = scoped
        else {
            panic!("{scoped:?}")
        };
        assert!(!approximate);
        assert_eq!(plan_details.reason, PlanReason::RecallRequired);
        recall["min_recall"] = json!(1.5);
        assert!(matches!(
            call(&tenant, query(recall)).await,
            Err(Error::Invalid(_))
        ));

        let identifier = |sku| {
            query(json!({"valid_at":1,"text":{"mode":"identifier","text":sku},
            "filter":{"equal":{"stock":true}},"max_scan":1}))
        };
        let rejected = call(&tenant, identifier("SKU-a")).await.unwrap();
        let SearchResult::Matches { hits, eligible, .. } = rejected else {
            panic!("{rejected:?}")
        };
        assert!(hits.is_empty());
        assert_eq!(eligible, 0);
        let accepted = call(&tenant, identifier("SKU-b")).await.unwrap();
        let SearchResult::Matches {
            hits,
            plan_details,
            eligible,
            ..
        } = accepted
        else {
            panic!("{accepted:?}")
        };
        assert_eq!(hits[0].id, "b");
        assert_eq!(eligible, 1);
        assert_eq!(plan_details.candidates, CandidateSource::Identifier);
        assert_eq!(plan_details.reason, PlanReason::IdentifierLookup);
        db.close().await.unwrap();
    }
}

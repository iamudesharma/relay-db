use super::*;
use crate::permit_timing::KnowledgeTraceEvent;
use crate::{Database, Options, PermitTiming};
use std::future::Future;
use tokio::sync::Notify;

struct Checkpoint {
    reached: Notify,
    resume: Notify,
}

tokio::task_local! {
    static FINAL_CHECKPOINT: std::sync::Arc<Checkpoint>;
}

pub(super) async fn before_final_watermark() {
    if let Ok(checkpoint) = FINAL_CHECKPOINT.try_with(Clone::clone) {
        checkpoint.reached.notify_one();
        checkpoint.resume.notified().await;
    }
}

async fn request(tenant: &Tenant<'_>, input: serde_json::Value) -> Result<GraphRagResult> {
    tenant
        .graphrag("manuals".into(), serde_json::from_value(input).unwrap())
        .await
}

async fn stage(tenant: &Tenant<'_>, version: u64, job: &str, text: &str) {
    request(
        tenant,
        serde_json::json!({"op":"begin", "source_id":"manual", "job_id":job,
            "version":version, "parts":1, "valid_from":0}),
    )
    .await
    .unwrap();
    request(
        tenant,
        serde_json::json!({"op":"stage","source_id":"manual","job_id":job,"part":0,
            "data":{"text":text}}),
    )
    .await
    .unwrap();
}

async fn context(tenant: &Tenant<'_>) -> Result<EvidenceContext> {
    let GraphRagResult::Context(result) = request(
        tenant,
        serde_json::json!({"op":"context", "query":{"valid_at":1,
            "retrieval":{"mode":"lexical", "text":{"text":"connector"}},
            "limits":{"max_records":4,"max_bytes":32768,"max_tokens":32768,
                      "timeout_ms":2000}}}),
    )
    .await?
    else {
        panic!("unexpected context result");
    };
    Ok(*result)
}

async fn interleave<T>(
    tenant: &Tenant<'_>,
    mutate: impl Future<Output = T>,
) -> (Result<EvidenceContext>, PermitTiming, T) {
    let checkpoint = std::sync::Arc::new(Checkpoint {
        reached: Notify::new(),
        resume: Notify::new(),
    });
    let trace = PermitTiming::now();
    let read = FINAL_CHECKPOINT.scope(checkpoint.clone(), trace.measure(Box::pin(context(tenant))));
    let update = async {
        checkpoint.reached.notified().await;
        let result = mutate.await;
        checkpoint.resume.notify_one();
        result
    };
    let (result, update) =
        tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(read, update) })
            .await
            .expect("context did not overlap the mutation before its final snapshot");
    (result, trace, update)
}

fn observations(trace: &PermitTiming) -> (String, String) {
    let snapshot = trace.snapshot();
    assert!(!snapshot.lost);
    let [
        (start, KnowledgeTraceEvent::ContextStart { watermark: before }),
        (
            end,
            KnowledgeTraceEvent::ContextFinal {
                watermark: final_value,
            },
        ),
    ] = snapshot.knowledge.as_slice()
    else {
        panic!("expected initial and final context observations");
    };
    assert!(start <= end);
    (before.clone(), final_value.clone())
}

fn emit_observations(
    native: bool,
    scenario: &str,
    status: &str,
    trace: &PermitTiming,
    maintenance: Option<&PermitTiming>,
) {
    let read = trace.snapshot();
    let maintenance = maintenance.map(|timing| {
        let snapshot = timing.snapshot();
        serde_json::json!({"origin_unix_ns":snapshot.origin_unix_ns,"events":snapshot.knowledge})
    });
    eprintln!(
        "{}",
        serde_json::json!({
            "backend": if native { "native" } else { "sqlite" },
            "scenario": scenario,
            "context_status": status,
            "context": {"origin_unix_ns":read.origin_unix_ns,"events":read.knowledge},
            "maintenance": maintenance,
        })
    );
}

#[tokio::test]
async fn final_context_watermark_fences_concurrent_publication_and_deletion() {
    let backends = [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"));
    for native in backends {
        let root = tempfile::tempdir().unwrap();
        let mut options = Options::new(root.path());
        options.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            options.native_durability = crate::NativeDurability::Global;
        }
        let db = Database::open(options.clone()).await.unwrap();
        let (_, credential) = db.provision_tenant("scope".into()).await.unwrap();
        let tenant = db.authenticate(&credential).await.unwrap();
        request(
            &tenant,
            serde_json::json!({"op":"configure","definition":{"source":"nodes",
                "model":"test","model_version":"1","dimensions":384,
                "max_records":64,"max_index_bytes":2097152}}),
        )
        .await
        .unwrap();
        stage(&tenant, 1, "first", "Legacy connector.").await;
        request(
            &tenant,
            serde_json::json!({"op":"publish","source_id":"manual","job_id":"first"}),
        )
        .await
        .unwrap();
        assert_eq!(
            context(&tenant).await.unwrap().evidence[0].quote,
            "Legacy connector."
        );

        let (result, trace, rebuild) = interleave(
            &tenant,
            tenant.search(
                "manuals".into(),
                SearchRequest::Rebuild { timeout_ms: 1000 },
            ),
        )
        .await;
        let SearchResult::Index { state } = rebuild.unwrap() else {
            panic!("unexpected index build result");
        };
        assert!(state.ready);
        assert_eq!(result.unwrap().evidence[0].quote, "Legacy connector.");
        let (before, after) = observations(&trace);
        assert_eq!(before, after);
        assert_eq!(after, state.source_watermark);
        emit_observations(native, "index_rebuild", "ok", &trace, None);

        stage(&tenant, 2, "second", "Corrected connector.").await;
        let publication = PermitTiming::now();
        let (result, trace, update) = interleave(
            &tenant,
            publication.measure(request(
                &tenant,
                serde_json::json!({"op":"publish","source_id":"manual","job_id":"second"}),
            )),
        )
        .await;
        update.unwrap();
        assert!(matches!(result, Err(Error::ResyncRequired)));
        assert!(matches!(
            publication.snapshot().knowledge.as_slice(),
            [(
                _,
                KnowledgeTraceEvent::SourcePublishAcknowledged { version: 2 }
            )]
        ));
        let (before_correction, corrected) = observations(&trace);
        assert_eq!(before_correction, before);
        assert_ne!(before_correction, corrected);
        let fresh = context(&tenant).await.unwrap();
        assert_eq!(fresh.evidence.len(), 1);
        assert_eq!(fresh.evidence[0].quote, "Corrected connector.");
        assert_eq!(fresh.evidence[0].version, 2);
        assert_eq!(fresh.watermark, corrected);
        emit_observations(
            native,
            "source_correction",
            "RESYNC_REQUIRED",
            &trace,
            Some(&publication),
        );

        let deletion = PermitTiming::now();
        let (result, trace, update) = interleave(
            &tenant,
            deletion.measure(request(
                &tenant,
                serde_json::json!({"op":"delete","source_id":"manual","version":2}),
            )),
        )
        .await;
        update.unwrap();
        assert!(matches!(result, Err(Error::ResyncRequired)));
        assert!(matches!(
            deletion.snapshot().knowledge.as_slice(),
            [(
                _,
                KnowledgeTraceEvent::SourceDeleteAcknowledged { version: 2 }
            )]
        ));
        let (before_deletion, deleted) = observations(&trace);
        assert_eq!(before_deletion, corrected);
        assert_ne!(before_deletion, deleted);
        assert!(context(&tenant).await.unwrap().evidence.is_empty());

        db.close().await.unwrap();
        let db = Database::open(options).await.unwrap();
        let tenant = db.authenticate(&credential).await.unwrap();
        let reopened = context(&tenant).await.unwrap();
        assert!(reopened.evidence.is_empty());
        assert_eq!(reopened.watermark, deleted);
        emit_observations(
            native,
            "source_deletion",
            "RESYNC_REQUIRED",
            &trace,
            Some(&deletion),
        );
        db.close().await.unwrap();
    }
}

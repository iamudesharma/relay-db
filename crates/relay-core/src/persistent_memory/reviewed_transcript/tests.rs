use super::*;
use crate::durable_jobs::{JobRequest, JobResponse};
use serde_json::json;

const TENANT: &str = "voice-shop";
const PRINCIPAL: &str = "speaker";
const AGENT: &str = "voice-agent";
const QUOTE: &str = "I prefer short replies.";
const SESSION_ID: &str = "session";
const TRANSCRIPT_ID: &str = "transcript";
const ARTIFACT_ID: &str = "artifact";

fn backends() -> impl Iterator<Item = bool> {
    [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ]
    .into_iter()
}

fn options(path: &Path, native: bool) -> Options {
    let mut options = Options::new(path);
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = crate::NativeDurability::Global;
    }
    options
}

fn memory_collection(principal: &str) -> String {
    let mut digest = Sha256::new();
    for part in [TENANT, principal, AGENT] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part.as_bytes());
    }
    format!("duplex_mem_{}", hex::encode(digest.finalize()))
}

fn upsert(collection: &str, id: &str, body: Value) -> Mutation {
    Mutation::Upsert {
        collection: collection.into(),
        document: Document {
            id: id.into(),
            body,
        },
    }
}

struct Fixture {
    input: MemoryInput,
    retained_until_ms: i64,
}

impl Fixture {
    async fn publish(tenant: &Tenant<'_>) -> Self {
        let now = now_ms().unwrap();
        let proposal_id = "1".repeat(64);
        let retained_until_ms = now + 60 * 60 * 1_000;
        tenant
            .transact(vec![
                upsert(
                    SESSIONS,
                    SESSION_ID,
                    json!({
                        "session_id": SESSION_ID, "tenant": TENANT, "principal": PRINCIPAL,
                        "status": "ended", "spec": {"recording_consent": true},
                    }),
                ),
                upsert(
                    TRANSCRIPTS,
                    TRANSCRIPT_ID,
                    json!({
                        "session_id": SESSION_ID, "role": "user", "final_chunk": true,
                        "text": QUOTE, "ts_ms": now,
                    }),
                ),
            ])
            .await
            .unwrap();
        let transcript_version = tenant
            .get_versioned(TRANSCRIPTS.into(), TRANSCRIPT_ID.into())
            .await
            .unwrap()
            .unwrap()
            .version;
        let workflow: JobRequest = serde_json::from_value(json!({
            "op": "workflow_enqueue",
            "spec": {
                "idempotency_key": format!("workflow-{transcript_version}"),
                "steps": [{
                    "key": "candidates",
                    "task": {"kind": "external", "handler": "candidates", "payload": {"session_id": SESSION_ID}},
                }],
            },
        }))
        .unwrap();
        tenant.durable_job(SESSIONS.into(), workflow).await.unwrap();
        let response = tenant
            .durable_job(
                SESSIONS.into(),
                JobRequest::Claim {
                    worker_id: "postcall".into(),
                    claim_key: format!("claim-{transcript_version}"),
                    lease_ms: 60_000,
                },
            )
            .await
            .unwrap();
        let JobResponse::Claim { job: Some(job) } = response else {
            panic!("post-call candidate job was not claimed")
        };
        tenant
            .transact(vec![upsert(
                ARTIFACTS,
                ARTIFACT_ID,
                json!({
                    "kind": "candidates", "session_id": SESSION_ID,
                    "review_status": "unverified", "extraction_policy": "grounded_selection_v1",
                        "job_id": job.id,
                    "proposals": [{
                        "proposal_id": proposal_id, "attribute": "reply_length",
                        "category": "preference", "quote": QUOTE,
                        "classification": "explicit", "polarity": "positive",
                        "review_status": "unverified",
                        "evidence": {
                            "id": TRANSCRIPT_ID, "collection": TRANSCRIPTS,
                            "version": transcript_version,
                        },
                    }],
                }),
            )])
            .await
            .unwrap();
        let artifact = tenant
            .get_versioned(ARTIFACTS.into(), ARTIFACT_ID.into())
            .await
            .unwrap()
            .unwrap();
        let artifact_version = artifact.version;
        let mut canonical = artifact.document.body;
        canonical.sort_all_objects();
        tenant
            .durable_job(
                SESSIONS.into(),
                JobRequest::Complete {
                    id: job.id,
                    generation: job.lease.unwrap().generation,
                    result: json!({
                        "artifact_id": ARTIFACT_ID,
                        "artifact_version": artifact_version,
                        "artifact_digest": hex::encode(projection_digest(canonical).unwrap()),
                    }),
                },
            )
            .await
            .unwrap();
        let input = serde_json::from_value(json!({
            "category": "preference", "key": "reply_length", "text": QUOTE,
            "classification": "explicit", "polarity": "positive",
            "retention_until_ms": retained_until_ms,
            "source": {
                "kind": "reviewed_transcript", "session_id": SESSION_ID, "principal": PRINCIPAL,
                "voice_agent": AGENT, "transcript_id": TRANSCRIPT_ID, "transcript_version": transcript_version,
                "artifact_id": ARTIFACT_ID, "artifact_version": artifact_version, "proposal_id": proposal_id,
            },
        }))
        .unwrap();
        Self {
            input,
            retained_until_ms,
        }
    }

    fn source(&self) -> &ReviewedTranscript {
        let MemorySource::ReviewedTranscript(source) = &self.input.source else {
            unreachable!()
        };
        source
    }

    fn memory_id(&self) -> String {
        format!("postcall-{}", self.source().proposal_id)
    }

    fn remember(&self) -> PersistentMemoryRequest {
        PersistentMemoryRequest::Remember {
            id: self.memory_id(),
            mutation_id: self.memory_id(),
            input: self.input.clone(),
        }
    }
}

async fn inspect(tenant: &Tenant<'_>, fixture: &Fixture) -> Option<MemoryRecord> {
    let result = tenant
        .persistent_memory(
            memory_collection(PRINCIPAL),
            MemoryScope::Private,
            PersistentMemoryRequest::Inspect {
                id: fixture.memory_id(),
            },
        )
        .await
        .unwrap();
    let PersistentMemoryResult::Record { record } = result else {
        unreachable!()
    };
    record
}

#[tokio::test]
async fn reviewed_transcript_publication_preserves_scope_and_replay() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let opts = options(&dir.path().join("live"), native);
        let db = Database::open(opts.clone()).await.unwrap();
        let (_, token) = db.provision_tenant(TENANT.into()).await.unwrap();
        let (_, outsider_token) = db.provision_tenant("outsider".into()).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        let outsider = db.authenticate(&outsider_token).await.unwrap();
        let fixture = Fixture::publish(&tenant).await;
        let collection = memory_collection(PRINCIPAL);

        let deny_reader = db
            .issue_credential(TENANT.into(), "default".into(), Role::Reader, None, 60)
            .await
            .unwrap();
        let reader = db.authenticate(&deny_reader.api_key).await.unwrap();
        for (actor, scope, target) in [
            (&reader, MemoryScope::Private, collection.clone()),
            (&tenant, MemoryScope::Shared, collection.clone()),
            (&tenant, MemoryScope::Private, "other-principal".into()),
            (&outsider, MemoryScope::Private, collection.clone()),
        ] {
            assert!(matches!(
                actor
                    .persistent_memory(target, scope, fixture.remember())
                    .await,
                Err(Error::Forbidden)
            ));
        }
        let disabled = db
            .issue_credential(TENANT.into(), "default".into(), Role::Writer, None, 60)
            .await
            .unwrap();
        let revoked = db.authenticate(&disabled.api_key).await.unwrap();
        db.revoke_credential(disabled.id).await.unwrap();
        assert!(
            revoked
                .persistent_memory(collection.clone(), MemoryScope::Private, fixture.remember())
                .await
                .is_err()
        );

        let mut bad = fixture.remember();
        let PersistentMemoryRequest::Remember { input, .. } = &mut bad else {
            unreachable!()
        };
        input.text = "I prefer long replies.".into();
        assert!(matches!(
            tenant
                .persistent_memory(collection.clone(), MemoryScope::Private, bad)
                .await,
            Err(Error::Invalid(_))
        ));
        assert!(inspect(&tenant, &fixture).await.is_none());

        let artifact = tenant
            .get(ARTIFACTS.into(), ARTIFACT_ID.into())
            .await
            .unwrap()
            .unwrap();
        tenant
            .transact(vec![upsert(ARTIFACTS, "unsigned", artifact.body)])
            .await
            .unwrap();
        let unsigned = tenant
            .get_versioned(ARTIFACTS.into(), "unsigned".into())
            .await
            .unwrap()
            .unwrap();
        let mut forged = fixture.remember();
        let PersistentMemoryRequest::Remember { input, .. } = &mut forged else {
            unreachable!()
        };
        let MemorySource::ReviewedTranscript(source) = &mut input.source else {
            unreachable!()
        };
        source.artifact_id = unsigned.document.id;
        source.artifact_version = unsigned.version;
        assert!(matches!(
            tenant
                .persistent_memory(collection.clone(), MemoryScope::Private, forged)
                .await,
            Err(Error::NotFound)
        ));

        let publish = || {
            tenant.persistent_memory(collection.clone(), MemoryScope::Private, fixture.remember())
        };
        let (first, replay) = tokio::join!(publish(), publish());
        for result in [first, replay] {
            assert!(matches!(
                result.unwrap(),
                PersistentMemoryResult::Applied { version: 1, .. }
            ));
        }
        let record = inspect(&tenant, &fixture).await.unwrap();
        assert_eq!(record.text, QUOTE);
        assert_eq!(
            record.source_verification,
            SourceVerification::VerifiedReviewedTranscript
        );
        assert!(inspect(&outsider, &fixture).await.is_none());
        let archive = dir.path().join("archive");
        db.backup_coordinated(archive.clone()).await.unwrap();
        db.close().await.unwrap();

        let db = Database::open(opts).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        assert!(matches!(
            tenant
                .persistent_memory(collection.clone(), MemoryScope::Private, fixture.remember())
                .await
                .unwrap(),
            PersistentMemoryResult::Applied { version: 1, .. }
        ));
        let mut source = tenant
            .get_versioned(SESSIONS.into(), SESSION_ID.into())
            .await
            .unwrap()
            .unwrap()
            .document;
        source.body["spec"]["recording_consent"] = json!(false);
        tenant
            .transact(vec![Mutation::Update {
                collection: SESSIONS.into(),
                document: source,
            }])
            .await
            .unwrap();
        assert!(inspect(&tenant, &fixture).await.is_none());
        assert!(matches!(
            tenant
                .persistent_memory(collection, MemoryScope::Private, fixture.remember())
                .await
                .unwrap(),
            PersistentMemoryResult::Applied { version: 1, .. }
        ));
        assert!(inspect(&tenant, &fixture).await.is_none());
        db.purge_tenant(TENANT.into()).await.unwrap();
        assert!(db.authenticate(&token).await.is_err());
        db.close().await.unwrap();

        let restored = dir.path().join("restored");
        Database::restore_backup(archive, restored.clone())
            .await
            .unwrap();
        let db = Database::open(options(&restored, native)).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        assert_eq!(inspect(&tenant, &fixture).await.unwrap().text, QUOTE);
        tenant
            .transact(vec![Mutation::Delete {
                collection: TRANSCRIPTS.into(),
                id: TRANSCRIPT_ID.into(),
            }])
            .await
            .unwrap();
        assert!(inspect(&tenant, &fixture).await.is_none());
        let collection = memory_collection(PRINCIPAL);
        let mut update = fixture.input.clone();
        update.text = "I prefer detailed replies.".into();
        update.source = MemorySource::User {
            reference: "verified-by-user".into(),
        };
        let result = tenant
            .persistent_memory(
                collection.clone(),
                MemoryScope::Private,
                PersistentMemoryRequest::Correct {
                    id: fixture.memory_id(),
                    expected_version: 1,
                    mutation_id: "correction".into(),
                    input: update,
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            result,
            PersistentMemoryResult::Applied { version: 2, .. }
        ));
        assert_eq!(
            inspect(&tenant, &fixture).await.unwrap().text,
            "I prefer detailed replies."
        );
        tenant
            .persistent_memory(
                collection,
                MemoryScope::Private,
                PersistentMemoryRequest::Forget {
                    id: fixture.memory_id(),
                    expected_version: 2,
                    mutation_id: "forget".into(),
                },
            )
            .await
            .unwrap();
        assert!(inspect(&tenant, &fixture).await.is_none());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn reviewed_transcript_read_fence_rejects_changes_and_expiry_before_commit() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant(TENANT.into()).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();

        // Make a change after all semantic checks, before submitting the writer request.
        for (collection, id) in [
            (SESSIONS, SESSION_ID),
            (TRANSCRIPTS, TRANSCRIPT_ID),
            (ARTIFACTS, ARTIFACT_ID),
        ] {
            let fixture = Fixture::publish(&tenant).await;
            let evidence = fixture.source().read(&tenant, true).await.unwrap().unwrap();
            let fence = evidence.publish(&fixture.input).unwrap();
            let row = tenant
                .get_versioned(collection.into(), id.into())
                .await
                .unwrap()
                .unwrap();
            tenant
                .transact(vec![upsert(collection, id, row.document.body)])
                .await
                .unwrap();
            assert!(matches!(
                tenant
                    .transact_checked(
                        vec![upsert("test", "probe", json!({}))],
                        None,
                        WritePriority::Bulk,
                        true,
                        Some(CommitSource::Documents(fence)),
                    )
                    .await,
                Err(Error::VersionConflict)
            ));
            assert!(
                tenant
                    .get("test".into(), "probe".into())
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let fixture = Fixture::publish(&tenant).await;
        let evidence = fixture.source().read(&tenant, true).await.unwrap().unwrap();
        let fence = evidence.publish(&fixture.input).unwrap();
        assert_eq!(fence.retained_until_ms(), fixture.retained_until_ms);
        let versions: [_; 4] = fence.versions().to_vec().try_into().unwrap();
        let fence = DocumentReadFence::new(versions, 0);
        assert!(matches!(
            tenant
                .transact_checked(
                    vec![upsert("test", "probe", json!({}))],
                    None,
                    WritePriority::Bulk,
                    true,
                    Some(CommitSource::Documents(fence)),
                )
                .await,
            Err(Error::NotFound)
        ));
        assert!(
            tenant
                .get("test".into(), "probe".into())
                .await
                .unwrap()
                .is_none()
        );
        db.close().await.unwrap();
    }
}

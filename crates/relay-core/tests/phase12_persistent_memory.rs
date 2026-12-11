use relay_core::persistent_memory::{
    MemoryAuthority, MemoryRecall, MemoryScope, PersistentMemoryRequest,
};
use relay_core::{Database, Error, Options, Role, Tenant, VoiceAction, VoiceTurn};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn backends() -> impl Iterator<Item = bool> {
    [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ]
    .into_iter()
}

fn options(path: &std::path::Path, native: bool) -> Options {
    let mut options = Options::new(path);
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    options
}

fn request(value: Value) -> PersistentMemoryRequest {
    serde_json::from_value(value).unwrap()
}

async fn memory(
    tenant: &Tenant<'_>,
    scope: MemoryScope,
    value: Value,
) -> relay_core::Result<Value> {
    Ok(serde_json::to_value(
        tenant
            .persistent_memory("memory".into(), scope, request(value))
            .await?,
    )
    .unwrap())
}

fn input(text: &str) -> Value {
    json!({"category":"preference","key":"battery","text":text,"valid_from_ms":0,
        "subject":"customer-17","related_entities":["batteries"],
        "properties":{"minimum_hours":8,"active":true},
        "source":{"kind":"user","reference":"profile-confirmation"}})
}

fn remember(id: &str, mutation_id: &str, input: Value) -> Value {
    json!({"op":"remember","id":id,"mutation_id":mutation_id,"input":input})
}

fn recall(query: Value) -> Value {
    json!({"op":"recall","query":query})
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test]
async fn private_dependency_digest_covers_revisions_forgotten_rows_and_scope_bounds() {
    async fn digest(tenant: &Tenant<'_>) -> Value {
        memory(
            tenant,
            MemoryScope::Private,
            json!({"op":"dependency_digest"}),
        )
        .await
        .unwrap()["digest"]
            .clone()
    }

    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant("worker".into()).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        assert!(matches!(
            memory(
                &tenant,
                MemoryScope::Shared,
                json!({"op":"dependency_digest"})
            )
            .await,
            Err(Error::Forbidden)
        ));
        let empty = digest(&tenant).await;
        memory(
            &tenant,
            MemoryScope::Private,
            remember("fact", "start", input("Source text")),
        )
        .await
        .unwrap();
        let remembered = digest(&tenant).await;
        assert_ne!(empty, remembered);
        let head = tenant.event_head().await.unwrap();
        memory(
            &tenant,
            MemoryScope::Private,
            json!({"op":"correct","id":"fact","mutation_id":"correct","expected_version":1,
                "input":input("Corrected fact without an embedding")}),
        )
        .await
        .unwrap();
        assert_eq!(tenant.event_head().await.unwrap(), head);
        let corrected = digest(&tenant).await;
        assert_ne!(remembered, corrected);
        memory(
            &tenant,
            MemoryScope::Private,
            json!({"op":"forget","id":"fact","mutation_id":"forget","expected_version":2}),
        )
        .await
        .unwrap();
        let forgotten = digest(&tenant).await;
        assert_ne!(corrected, forgotten);
        assert_ne!(empty, forgotten);
        for id in 0..32 {
            let id = format!("fact-{id}");
            memory(
                &tenant,
                MemoryScope::Private,
                remember(&id, &id, input("Bounded.")),
            )
            .await
            .unwrap();
        }
        assert!(digest(&tenant).await.is_null());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn typed_memory_lifecycle_enforces_working_retention_and_procedural_confirmation() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant("worker".into()).await.unwrap();
        let tenant = db.authenticate(&token).await.unwrap();
        let mut working = input("Recover from checkpoint.");
        working["lifecycle"] = json!("working");
        assert!(matches!(
            memory(
                &tenant,
                MemoryScope::Private,
                remember("working", "start", working.clone())
            )
            .await,
            Err(Error::Invalid(_))
        ));
        let deadline = now() + 60_000;
        working["retention_until_ms"] = json!(deadline);
        let mut procedural = input("Run standard reconciliation.");
        procedural["lifecycle"] = json!("procedural");
        procedural["classification"] = json!("inferred");
        assert!(matches!(
            memory(
                &tenant,
                MemoryScope::Private,
                remember("procedure", "propose", procedural)
            )
            .await,
            Err(Error::Invalid(_))
        ));
        memory(
            &tenant,
            MemoryScope::Private,
            remember("working", "start", working),
        )
        .await
        .unwrap();

        let correction = |input| {
            json!({
                "op": "correct", "id": "working", "expected_version": 1,
                "mutation_id": "correction", "input": input,
            })
        };
        let mut wrong = input("Ready to continue.");
        wrong["lifecycle"] = json!("semantic");
        assert!(matches!(
            memory(&tenant, MemoryScope::Private, correction(wrong)).await,
            Err(Error::Invalid(_))
        ));
        memory(
            &tenant,
            MemoryScope::Private,
            correction(input("Ready to continue.")),
        )
        .await
        .unwrap();
        let result = memory(
            &tenant,
            MemoryScope::Private,
            json!({"op": "history", "id": "working"}),
        )
        .await
        .unwrap();
        for record in result["versions"].as_array().unwrap() {
            assert_eq!(record["lifecycle"], "working");
            assert_eq!(record["retention_until_ms"], deadline);
        }
        assert_eq!(result["versions"][0]["classification"], "correction");
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn interrupted_purge_clears_memory_files_without_affecting_neighbor() {
    use sha2::{Digest, Sha256};
    use std::fs;
    #[cfg(unix)]
    use std::io::Read;

    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("live");
        let opts = options(&root, native);
        let db = Database::open(opts.clone()).await.unwrap();
        let (_, deleted_key) = db.provision_tenant("removed".into()).await.unwrap();
        let (_, other_key) = db.provision_tenant("retained".into()).await.unwrap();
        let deleted = db.authenticate(&deleted_key).await.unwrap();
        let other = db.authenticate(&other_key).await.unwrap();
        let files = root.join("derived-vector-v1");
        let build = json!({"op":"reindex_embedding","embedding":{"model":"fixture","version":"1","dimensions":3}});
        for (tenant, text) in [(&deleted, "Old memory"), (&other, "Neighbor memory")] {
            let mut fact = input(text);
            fact["embedding"] = json!({"model":"fixture","version":"1","values":[1.,0.,0.]});
            memory(
                tenant,
                MemoryScope::Private,
                remember("same", "first", fact),
            )
            .await
            .unwrap();
            assert_eq!(
                memory(tenant, MemoryScope::Private, build.clone())
                    .await
                    .unwrap()["indexed"],
                1
            );
        }
        let prefix = |tenant: &str| format!("{}-", hex::encode(Sha256::digest(tenant.as_bytes())));
        let artifact = |tenant: &str| {
            fs::read_dir(&files)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|path| {
                    path.file_name()
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .starts_with(&prefix(tenant))
                })
                .unwrap()
        };
        let deleted_path = artifact("removed");
        let peer_path = artifact("retained");
        let peer_bytes = fs::read(&peer_path).unwrap();
        let archive = dir.path().join("before-purge");
        db.backup_coordinated(archive.clone()).await.unwrap();
        let staged = files.join(format!("{}interrupted.memory.building", prefix("removed")));
        fs::copy(&deleted_path, &staged).unwrap();
        let blocker = files.join(format!("{}blocked.memory.building", prefix("removed")));
        fs::create_dir(&blocker).unwrap();
        // A previously opened file remains a bounded snapshot of its inode.
        #[cfg(unix)]
        let mut pinned = fs::File::open(&deleted_path).unwrap();
        assert!(matches!(
            db.purge_tenant("removed".into()).await,
            Err(Error::Io(_))
        ));
        assert!(matches!(
            db.authenticate(&deleted_key).await,
            Err(Error::Unauthorized)
        ));
        assert!(matches!(deleted.check_live(), Err(Error::Unauthorized)));
        assert_eq!(fs::read(&peer_path).unwrap(), peer_bytes);
        db.close().await.unwrap();
        fs::remove_dir(&blocker).unwrap();

        let mut emergency = opts.clone();
        emergency.disk_headroom_bytes = u64::MAX;
        let db = Database::open(emergency).await.unwrap();
        assert!(!deleted_path.exists() && !staged.exists());
        assert_eq!(fs::read(&peer_path).unwrap(), peer_bytes);
        #[cfg(unix)]
        {
            let mut magic = [0; 8];
            pinned.read_exact(&mut magic).unwrap();
            assert_eq!(&magic, b"RLYMVQ01");
        }
        assert!(matches!(
            db.authenticate(&deleted_key).await,
            Err(Error::Unauthorized)
        ));
        db.close().await.unwrap();
        let db = Database::open(opts).await.unwrap();
        let (_, key) = db.provision_tenant("removed".into()).await.unwrap();
        assert!(
            memory(
                &db.authenticate(&key).await.unwrap(),
                MemoryScope::Private,
                json!({"op":"inspect","id":"same"})
            )
            .await
            .unwrap()["record"]
                .is_null()
        );
        let peer = db.authenticate(&other_key).await.unwrap();
        assert_eq!(
            memory(&peer, MemoryScope::Private, build).await.unwrap()["indexed"],
            0
        );
        db.close().await.unwrap();

        let restored = dir.path().join("restored");
        Database::restore_backup(archive, restored.clone())
            .await
            .unwrap();
        assert!(!restored.join("derived-vector-v1").exists());
        let db = Database::open(options(&restored, native)).await.unwrap();
        let original = db.authenticate(&deleted_key).await.unwrap();
        assert_eq!(
            memory(
                &original,
                MemoryScope::Private,
                json!({"op":"inspect","id":"same"})
            )
            .await
            .unwrap()["record"]["text"],
            "Old memory"
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn memory_int8_reuse_recovery_and_invalidation() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let opts = options(dir.path(), native);
        let db = Database::open(opts.clone()).await.unwrap();
        let (_, credential) = db.provision_tenant("int8-mem".into()).await.unwrap();
        let tenant = db.authenticate(&credential).await.unwrap();
        let build = || json!({"op":"reindex_embedding","embedding":{"model":"test","version":"1","dimensions":3}});
        let query = || MemoryRecall {
            embedding: Some(relay_core::persistent_memory::MemoryEmbedding {
                model: "test".into(),
                version: "1".into(),
                values: vec![1., 0., 0.],
            }),
            timeout_ms: 1000,
            ..Default::default()
        };
        let fact = |name: &str, values: [f32; 3]| {
            let mut value = input(name);
            value["embedding"] = json!({"model":"test","version":"1","values":values});
            value["key"] = json!(name);
            value
        };
        for i in 0..70 {
            let name = format!("fact-{i}");
            let values = if i >= 68 { [1., 0., 0.] } else { [0., 1., 0.] };
            let mut value = fact(&name, values);
            if i == 68 {
                value["valid_until_ms"] = json!(1);
            }
            memory(&tenant, MemoryScope::Private, remember(&name, &name, value))
                .await
                .unwrap();
        }
        assert_eq!(
            memory(&tenant, MemoryScope::Private, build())
                .await
                .unwrap()["indexed"],
            70
        );
        assert_eq!(
            memory(&tenant, MemoryScope::Private, build())
                .await
                .unwrap()["indexed"],
            0
        );
        assert!(matches!(
            tenant
                .persistent_memory_with_authority(
                    "memory".into(),
                    MemoryScope::Private,
                    request(build()),
                    MemoryAuthority::default()
                )
                .await,
            Err(Error::Forbidden)
        ));
        db.close().await.unwrap();

        let db = Database::open(opts).await.unwrap();
        let tenant = db.authenticate(&credential).await.unwrap();
        let (context, trace) = tenant
            .persistent_memory_recall_diagnostic("memory".into(), MemoryScope::Private, query())
            .await
            .unwrap();
        assert_eq!(trace.discovery.plan, "disk_int8");
        assert_eq!(trace.discovery.disk_rows_scored, 70);
        assert!(!context.complete);
        assert_eq!(context.records[0].record.id, "fact-69");
        assert!(context.records.iter().all(|row| row.record.id != "fact-68"));
        let (_, trace) = tenant
            .persistent_memory_recall_diagnostic(
                "memory".into(),
                MemoryScope::Private,
                MemoryRecall {
                    timeout_ms: 200,
                    ..query()
                },
            )
            .await
            .unwrap();
        assert_ne!(trace.discovery.plan, "disk_int8");
        let (shared, trace) = tenant
            .persistent_memory_recall_diagnostic("memory".into(), MemoryScope::Shared, query())
            .await
            .unwrap();
        assert!(shared.records.is_empty());
        assert_ne!(trace.discovery.plan, "disk_int8");

        let files = dir.path().join("derived-vector-v1");
        let artifact = std::fs::read_dir(&files)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let mut content = std::fs::read(&artifact).unwrap();
        *content.last_mut().unwrap() ^= 1;
        std::fs::write(&artifact, content).unwrap();
        let (_, trace) = tenant
            .persistent_memory_recall_diagnostic("memory".into(), MemoryScope::Private, query())
            .await
            .unwrap();
        assert_eq!(trace.discovery.disk_index, Some("invalid"));
        assert_eq!(
            memory(&tenant, MemoryScope::Private, build())
                .await
                .unwrap()["indexed"],
            70
        );

        let corrected = json!({"op":"correct","id":"fact-69","expected_version":1,
            "mutation_id":"correction-69","input":fact("fact-69", [-1.,0.,0.])});
        let receipt = memory(&tenant, MemoryScope::Private, corrected.clone())
            .await
            .unwrap();
        assert_eq!(receipt["version"], 2);
        assert_eq!(
            memory(&tenant, MemoryScope::Private, corrected)
                .await
                .unwrap(),
            receipt
        );
        let (current, trace) = tenant
            .persistent_memory_recall_diagnostic("memory".into(), MemoryScope::Private, query())
            .await
            .unwrap();
        assert_ne!(trace.discovery.plan, "disk_int8");
        assert!(
            current
                .records
                .iter()
                .all(|row| row.record.version != 1 || row.record.id != "fact-69")
        );
        memory(
            &tenant,
            MemoryScope::Private,
            json!({
                "op":"forget","id":"fact-69","expected_version":2,"mutation_id":"forget-69"
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            memory(&tenant, MemoryScope::Private, build())
                .await
                .unwrap()["indexed"],
            69
        );
        let (current, trace) = tenant
            .persistent_memory_recall_diagnostic("memory".into(), MemoryScope::Private, query())
            .await
            .unwrap();
        assert_eq!(trace.discovery.plan, "disk_int8");
        assert!(current.records.iter().all(|row| row.record.id != "fact-69"));

        db.purge_tenant("int8-mem".into()).await.unwrap();
        assert!(std::fs::read_dir(files).unwrap().next().is_none());
        assert!(tenant.check_live().is_err());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn versioned_memory_replays_recovers_and_forgets() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(&dir.path().join("live"), native))
            .await
            .unwrap();
        let (_, credential) = db.provision_tenant("shop".into()).await.unwrap();
        let tenant = db.authenticate(&credential).await.unwrap();
        let head = tenant.event_head().await.unwrap();
        let mut facts = input("Needs eight hours of battery life");
        facts["embedding"] = json!({"model":"catalog","version":"1","values":[1.,0.,0.]});
        let original = remember("battery-life", "remember-battery", facts.clone());
        let (first, concurrent) = tokio::join!(
            memory(&tenant, MemoryScope::Private, original.clone()),
            memory(&tenant, MemoryScope::Private, original.clone()),
        );
        let v1 = first.unwrap();
        assert_eq!(concurrent.unwrap(), v1);
        assert_eq!(v1["version"], 1);
        assert!(matches!(
            memory(
                &tenant,
                MemoryScope::Private,
                remember("battery-life", "remember-battery", input("different"))
            )
            .await,
            Err(Error::IdempotencyConflict)
        ));

        let affinity = recall(
            json!({"subject":"customer-17","properties":{"minimum_hours":8},
            "embedding":{"model":"catalog","version":"1","values":[1.,0.,0.]}}),
        );
        let context = memory(&tenant, MemoryScope::Private, affinity)
            .await
            .unwrap();
        assert_eq!(context["records"][0]["similarity"], 1.0);
        assert_eq!(context["records"][0]["embedding_model"]["dimensions"], 3);
        assert!(context["records"][0].get("embedding").is_none());
        let known_at = context["records"][0]["recorded_at_ms"].as_i64().unwrap();

        for query in [
            json!({"subject":"customer-18"}),
            json!({"properties":{"minimum_hours":"8"}}),
            json!({"embedding":{"model":"catalog","version":"other","values":[1.,0.,0.]}}),
        ] {
            assert_eq!(
                memory(&tenant, MemoryScope::Private, recall(query))
                    .await
                    .unwrap()["records"],
                json!([])
            );
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
        let mut correction = input("Twelve hours is required");
        correction["valid_from_ms"] = json!(20);
        correction["polarity"] = json!("negative");
        let change = json!({"op":"correct","id":"battery-life","expected_version":1,
            "mutation_id":"correct-battery","input":correction});
        let v2 = memory(&tenant, MemoryScope::Private, change.clone())
            .await
            .unwrap();
        assert_eq!(v2["version"], 2);
        assert_eq!(
            memory(&tenant, MemoryScope::Private, change).await.unwrap(),
            v2
        );

        let mut update = input("The chosen battery now lasts fourteen hours");
        update["valid_from_ms"] = json!(40);
        let v3 = memory(
            &tenant,
            MemoryScope::Private,
            json!({"op":"supersede","id":"battery-life",
            "expected_version":2,"mutation_id":"refresh-battery","input": update}),
        )
        .await
        .unwrap();
        assert_eq!(v3["version"], 3);
        let history = json!({"op":"history","id":"battery-life"});
        let versions = memory(&tenant, MemoryScope::Private, history.clone())
            .await
            .unwrap();
        assert_eq!(versions["versions"][0]["revision_reason"], "superseded");
        assert_eq!(versions["versions"][1]["classification"], "correction");
        assert_eq!(versions["versions"][1]["polarity"], "negative");
        assert_eq!(versions["versions"][2]["version"], 1);
        for (at, observed, expected) in [
            (10, None, 1),
            (25, None, 2),
            (50, Some(known_at), 1),
            (50, None, 3),
        ] {
            let context = memory(
                &tenant,
                MemoryScope::Private,
                recall(json!({"valid_at_ms":at,"known_at_ms":observed})),
            )
            .await
            .unwrap();
            assert_eq!(context["records"][0]["version"], expected);
            assert_eq!(
                context["context_bytes"],
                serde_json::to_vec(&context).unwrap().len()
            );
        }
        assert_eq!(tenant.event_head().await.unwrap(), head);

        let backup = dir.path().join("backup");
        db.backup(backup.clone()).await.unwrap();
        #[cfg(all(feature = "sqlite-backend", feature = "native-storage"))]
        {
            let target = options(&dir.path().join("converted"), !native);
            Database::convert_storage_backup(backup.clone(), target.clone())
                .await
                .unwrap();
            let converted = Database::open(target).await.unwrap();
            let actor = converted.authenticate(&credential).await.unwrap();
            assert_eq!(
                memory(&actor, MemoryScope::Private, history.clone())
                    .await
                    .unwrap(),
                versions
            );
            assert_eq!(
                memory(&actor, MemoryScope::Private, original.clone())
                    .await
                    .unwrap(),
                v1
            );
            converted.close().await.unwrap();
        }
        let restored = dir.path().join("restored");
        Database::restore_backup(backup, restored.clone())
            .await
            .unwrap();
        let db = Database::open(options(&restored, native)).await.unwrap();
        let tenant = db.authenticate(&credential).await.unwrap();
        assert_eq!(
            memory(&tenant, MemoryScope::Private, history.clone())
                .await
                .unwrap(),
            versions
        );
        assert_eq!(
            memory(&tenant, MemoryScope::Private, original.clone())
                .await
                .unwrap(),
            v1
        );
        assert!(matches!(
            memory(
                &tenant,
                MemoryScope::Private,
                json!({"op":"forget","id":"battery-life",
                "expected_version":2,"mutation_id":"forget-battery"})
            )
            .await,
            Err(Error::VersionConflict)
        ));
        let forget = json!({"op":"forget","id":"battery-life","expected_version":3,
            "mutation_id":"forget-battery"});
        let forgotten = memory(&tenant, MemoryScope::Private, forget.clone())
            .await
            .unwrap();
        assert_eq!(forgotten["version"], 4);
        assert_eq!(
            memory(&tenant, MemoryScope::Private, forget).await.unwrap(),
            forgotten
        );
        assert_eq!(
            memory(&tenant, MemoryScope::Private, original)
                .await
                .unwrap(),
            v1
        );
        assert_eq!(
            memory(&tenant, MemoryScope::Private, history)
                .await
                .unwrap()["versions"],
            json!([])
        );
        assert!(
            memory(
                &tenant,
                MemoryScope::Private,
                json!({"op":"inspect","id":"battery-life"})
            )
            .await
            .unwrap()["record"]
                .is_null()
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn list_cursors_cover_large_scopes_and_recall_reports_bounded_results() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let owner = db.authenticate(&token).await.unwrap();
        for n in 0..65 {
            let id = format!("question-{n}");
            memory(
                &owner,
                MemoryScope::Private,
                remember(&id, &id, input("Battery rating")),
            )
            .await
            .unwrap();
        }
        let mut after = Value::Null;
        let mut seen = std::collections::BTreeSet::new();
        for page in 0..3 {
            let result = memory(
                &owner,
                MemoryScope::Private,
                json!({"op":"list","after":after,"category":"preference","limit":32}),
            )
            .await
            .unwrap();
            for item in result["records"].as_array().unwrap() {
                assert!(seen.insert(item["id"].as_str().unwrap().to_owned()));
            }
            after = result["next_after"].clone();
            if page < 2 {
                assert_eq!(after.as_str().unwrap().len(), 32);
                assert_eq!(result["complete"], false);
            } else {
                assert!(after.is_null());
                assert_eq!(result["complete"], true);
            }
        }
        assert_eq!(seen.len(), 65);
        let context = memory(
            &owner,
            MemoryScope::Private,
            recall(json!({"max_bytes":512,"limit":1})),
        )
        .await
        .unwrap();
        assert_eq!(context["complete"], false);
        assert!(serde_json::to_vec(&context).unwrap().len() <= 512);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn private_memory_follows_identity_and_shared_memory_stays_inside_partition() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let (_, other_tenant) = db.provision_tenant("other-shop".into()).await.unwrap();
        let (_, other_partition) = db
            .provision_partition("shop".into(), "other-project".into(), "owner".into())
            .await
            .unwrap();
        let owner = db.authenticate(&token).await.unwrap();
        let identity = db
            .create_agent_identity("shop".into(), "default".into(), None)
            .await
            .unwrap();
        let issue = || {
            db.issue_agent_identity_credential(
                "shop".into(),
                "default".into(),
                identity.id.clone(),
                Role::Writer,
                Some("memory".into()),
                60,
            )
        };
        let first = issue().await.unwrap();
        let agent = db.authenticate(&first.api_key).await.unwrap();
        memory(
            &agent,
            MemoryScope::Private,
            remember("private", "private", input("Private detail")),
        )
        .await
        .unwrap();
        memory(
            &agent,
            MemoryScope::Shared,
            remember("shared", "shared", input("Shared fact")),
        )
        .await
        .unwrap();
        let next = issue().await.unwrap();
        let rotated = db.authenticate(&next.api_key).await.unwrap();
        let inspect = |id: &str| json!({"op":"inspect","id":id});
        assert_eq!(
            memory(&rotated, MemoryScope::Private, inspect("private"))
                .await
                .unwrap()["record"]["text"],
            "Private detail"
        );
        assert!(
            memory(&owner, MemoryScope::Private, inspect("private"))
                .await
                .unwrap()["record"]
                .is_null()
        );
        assert_eq!(
            memory(&owner, MemoryScope::Shared, inspect("shared"))
                .await
                .unwrap()["record"]["text"],
            "Shared fact"
        );
        for credential in [other_tenant, other_partition] {
            let actor = db.authenticate(&credential).await.unwrap();
            assert!(
                memory(&actor, MemoryScope::Shared, inspect("shared"))
                    .await
                    .unwrap()["record"]
                    .is_null()
            );
        }
        let read_only = db
            .issue_credential(
                "shop".into(),
                "default".into(),
                Role::Reader,
                Some("memory".into()),
                60,
            )
            .await
            .unwrap();
        let reader = db.authenticate(&read_only.api_key).await.unwrap();
        assert!(matches!(
            memory(
                &reader,
                MemoryScope::Shared,
                remember("disallowed", "disallowed", input("Disallowed"))
            )
            .await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            rotated
                .persistent_memory(
                    "other".into(),
                    MemoryScope::Private,
                    request(inspect("private"))
                )
                .await,
            Err(Error::Forbidden)
        ));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn recall_preserves_explicit_conflicts_and_retention_purges_history() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let owner = db.authenticate(&token).await.unwrap();

        let mut inferred = input("Battery should last longer");
        inferred["classification"] = json!("inferred");
        inferred["polarity"] = json!("positive");
        let mut correction = input("Reject that recommendation");
        correction["polarity"] = json!("negative");
        memory(
            &owner,
            MemoryScope::Private,
            remember("estimate", "estimate", inferred),
        )
        .await
        .unwrap();
        memory(
            &owner,
            MemoryScope::Private,
            remember("confirmed", "confirmed", correction),
        )
        .await
        .unwrap();
        let query = recall(json!({"text":"battery","max_bytes":4096,"max_tokens":1024}));
        let context = memory(&owner, MemoryScope::Private, query).await.unwrap();
        assert_eq!(context["lexical_plan"], "bm25");
        assert_eq!(context["records"][0]["id"], "confirmed");
        assert_eq!(context["records"][0]["lexical_matches"], 0);
        assert_eq!(context["records"][1]["id"], "estimate");
        assert!(context["records"][1]["bm25_score"].as_f64().unwrap() > 0.0);
        assert_eq!(context["conflicts"][0]["subject"], "customer-17");
        assert_eq!(
            context["conflicts"][0]["competing_ids"],
            json!(["estimate"])
        );
        assert!(context["estimated_tokens"].as_u64().unwrap() <= 1024);

        let expires = now() + 750;
        let mut expiring = input("Expiry must apply even to historical queries");
        expiring["retention_until_ms"] = json!(expires);
        memory(
            &owner,
            MemoryScope::Private,
            remember("ephemeral", "retained", expiring.clone()),
        )
        .await
        .unwrap();
        memory(
            &owner,
            MemoryScope::Private,
            json!({"op":"supersede","id":"ephemeral","expected_version":1,
            "mutation_id":"replace-retained","input":expiring}),
        )
        .await
        .unwrap();
        let duration = expires.saturating_sub(now()).max(0) as u64 + 5;
        tokio::time::sleep(Duration::from_millis(duration)).await;
        let history = json!({"op":"history","id":"ephemeral"});
        assert_eq!(
            memory(&owner, MemoryScope::Private, history.clone())
                .await
                .unwrap()["versions"],
            json!([])
        );
        let purge = memory(&owner, MemoryScope::Private, json!({"op":"purge_expired"}))
            .await
            .unwrap();
        assert_eq!(purge["count"], 2);
        assert_eq!(purge["complete"], true);
        assert_eq!(
            memory(&owner, MemoryScope::Private, history).await.unwrap()["versions"],
            json!([])
        );
        let refreshed = remember("ephemeral", "new-record", input("New content"));
        assert_eq!(
            memory(&owner, MemoryScope::Private, refreshed)
                .await
                .unwrap()["version"],
            3
        );
        for (id, subject, polarity) in [
            ("preferred-screen", "customer-17", "positive"),
            ("excluded-screen", "customer-18", "negative"),
        ] {
            let mut preference = input("OLED screen preference");
            preference["subject"] = json!(subject);
            preference["key"] = json!("screen");
            preference["polarity"] = json!(polarity);
            memory(&owner, MemoryScope::Private, remember(id, id, preference))
                .await
                .unwrap();
        }
        let result = memory(
            &owner,
            MemoryScope::Private,
            recall(json!({"text":"OLED","key":"screen"})),
        )
        .await
        .unwrap();
        assert_eq!(result["records"].as_array().unwrap().len(), 2);
        assert_eq!(result["conflicts"], json!([]));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn context_deduplicates_exact_facts_and_preserves_distinct_evidence() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let owner = db.authenticate(&token).await.unwrap();
        let mut base = input("Battery capacity is twelve hours");
        base["polarity"] = json!("positive");
        let mut embedded = base.clone();
        embedded["embedding"] = json!({"model":"catalog","version":"v1","values":[1.0,0.0]});
        memory(
            &owner,
            MemoryScope::Private,
            remember("embedded", "embedded", embedded),
        )
        .await
        .unwrap();
        memory(
            &owner,
            MemoryScope::Private,
            remember("duplicate", "duplicate", base.clone()),
        )
        .await
        .unwrap();

        let mut second_source = base.clone();
        second_source["source"]["reference"] = json!("second-confirmation");
        let mut contradiction = base.clone();
        contradiction["classification"] = json!("correction");
        contradiction["polarity"] = json!("negative");
        let mut earlier_period = base.clone();
        earlier_period["valid_until_ms"] = json!(100);
        let mut different_properties = base;
        different_properties["properties"]["minimum_hours"] = json!(12);
        for (id, candidate) in [
            ("second-source", second_source),
            ("contradiction", contradiction),
            ("earlier-period", earlier_period),
            ("different-properties", different_properties),
        ] {
            memory(&owner, MemoryScope::Private, remember(id, id, candidate))
                .await
                .unwrap();
        }
        let result = memory(
            &owner,
            MemoryScope::Private,
            recall(json!({
                "valid_at_ms":50,
                "embedding":{"model":"catalog","version":"v1","values":[1.0,0.0]}
            })),
        )
        .await
        .unwrap();
        let ids: std::collections::BTreeSet<_> = result["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|record| record["id"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            [
                "embedded",
                "second-source",
                "contradiction",
                "earlier-period",
                "different-properties"
            ]
            .into_iter()
            .collect()
        );
        assert_eq!(result["conflicts"][0]["preferred_id"], "contradiction");
        assert_eq!(
            result["conflicts"][0]["competing_ids"]
                .as_array()
                .unwrap()
                .len(),
            4
        );
        assert_eq!(result["complete"], true);
        for id in ["embedded", "duplicate"] {
            let history = memory(
                &owner,
                MemoryScope::Private,
                json!({"op":"history","id":id}),
            )
            .await
            .unwrap();
            assert_eq!(history["versions"][0]["id"], id);
            assert_eq!(history["versions"][0]["version"], 1);
        }
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn indexed_recall_reaches_late_records_and_rechecks_authority() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant("indexed-shop".into()).await.unwrap();
        let owner = db.authenticate(&token).await.unwrap();
        let (_, other_token) = db.provision_tenant("other-shop".into()).await.unwrap();
        let outsider = db.authenticate(&other_token).await.unwrap();
        for i in 0..96 {
            let id = format!("fact-{i}");
            let mut entry = input(&format!("prefix common zzsignal{i}"));
            entry["key"] = json!(format!("key-{i}"));
            entry["subject"] = json!(format!("subject-{i}"));
            entry["properties"] = json!({"cohort":i});
            memory(&owner, MemoryScope::Private, remember(&id, &id, entry))
                .await
                .unwrap();
        }

        let mut cursor = Value::Null;
        for _ in 0..2 {
            let page = memory(
                &owner,
                MemoryScope::Private,
                json!({"op":"list","limit":32,"after":cursor}),
            )
            .await
            .unwrap();
            assert_eq!(page["records"].as_array().unwrap().len(), 32);
            cursor = page["next_after"].clone();
            assert!(cursor.is_string());
        }
        let after_legacy_page = memory(
            &owner,
            MemoryScope::Private,
            json!({"op":"list","limit":1,"after":cursor}),
        )
        .await
        .unwrap();
        let late = &after_legacy_page["records"][0];
        let id = late["id"].as_str().unwrap();
        let cohort = late["properties"]["cohort"].as_u64().unwrap();
        let needle = format!("zzsignal{cohort}");
        for mut query in [
            json!({"category":"preference","key":late["key"]}),
            json!({"subject":late["subject"]}),
            json!({"properties":{"cohort":cohort}}),
            json!({"text":format!("common {needle}")}),
        ] {
            // A common term must not crowd the rare posting out.
            query["limit"] = json!(1);
            query["timeout_ms"] = json!(1000);
            let context = memory(&owner, MemoryScope::Private, recall(query.clone()))
                .await
                .unwrap();
            assert_eq!(context["records"][0]["id"], id);
            let hidden = memory(&outsider, MemoryScope::Private, recall(query))
                .await
                .unwrap();
            assert_eq!(hidden["records"], json!([]));
        }
        assert_eq!(
            memory(
                &owner,
                MemoryScope::Private,
                recall(json!({"category":"preference"}))
            )
            .await
            .unwrap()["complete"],
            false
        );

        let mut correction = input("current amended evidence");
        correction["key"] = late["key"].clone();
        correction["subject"] = json!("replacement-subject");
        correction["valid_from_ms"] = json!(100);
        memory(
            &owner,
            MemoryScope::Private,
            json!({"op":"correct","id":id,"expected_version":1,
                "mutation_id":"amended-corpus-entry","input":correction}),
        )
        .await
        .unwrap();
        let historical = memory(
            &owner,
            MemoryScope::Private,
            recall(json!({"subject":late["subject"],"text":needle,"valid_at_ms":20})),
        )
        .await
        .unwrap();
        assert_eq!(historical["records"][0]["id"], id);
        assert_eq!(historical["records"][0]["version"], 1);
        assert_eq!(
            memory(
                &owner,
                MemoryScope::Private,
                recall(json!({"subject":late["subject"],"text":needle})),
            )
            .await
            .unwrap()["records"],
            json!([])
        );
        memory(
            &owner,
            MemoryScope::Private,
            json!({"op":"forget","id":id,"expected_version":2,"mutation_id":"forget-corpus-entry"}),
        )
        .await
        .unwrap();
        let forgotten = memory(
            &owner,
            MemoryScope::Private,
            recall(json!({"category":"preference","key":late["key"],"valid_at_ms":20})),
        )
        .await
        .unwrap();
        assert_eq!(forgotten["records"], json!([]));
        assert_eq!(forgotten["complete"], true);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn broad_memory_recovers_late_vectors_and_historical_revisions() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant("broad-shop".into()).await.unwrap();
        let owner = db.authenticate(&token).await.unwrap();
        let mut embedding = json!({"model":"semantic-memory","version":"v2","values":[0.0,1.0]});
        for number in 0..70 {
            let id = format!("note-{number}");
            let mut entry = input("An unrelated purchase confirms a different feature");
            entry["key"] = json!(id);
            entry["embedding"] = embedding.clone();
            memory(&owner, MemoryScope::Private, remember(&id, &id, entry))
                .await
                .unwrap();
        }
        let list = memory(
            &owner,
            MemoryScope::Private,
            json!({"op":"list","limit":32}),
        )
        .await
        .unwrap();
        let second = memory(
            &owner,
            MemoryScope::Private,
            json!({"op":"list","limit":32,"after":list["next_after"]}),
        )
        .await
        .unwrap();
        let late = memory(
            &owner,
            MemoryScope::Private,
            json!({"op":"list","limit":1,"after":second["next_after"]}),
        )
        .await
        .unwrap();
        let id = late["records"][0]["id"].as_str().unwrap();
        embedding["values"] = json!([-1.0, 0.0]);
        let mut amended = input("Retain the confirmed equipment from the previous review");
        amended["key"] = json!(id);
        amended["embedding"] = embedding.clone();
        amended["valid_from_ms"] = json!(100);
        amended["polarity"] = json!("positive");
        memory(
            &owner,
            MemoryScope::Private,
            json!({"op":"correct","id":id,"expected_version":1,
                "mutation_id":"late-semantic-target","input":amended}),
        )
        .await
        .unwrap();
        let mut negative = input("The equipment violates the alternate compatibility constraint");
        negative["key"] = json!(id);
        negative["valid_from_ms"] = json!(100);
        negative["polarity"] = json!("negative");
        negative["source"]["reference"] = json!("independent-constraint");
        memory(
            &owner,
            MemoryScope::Private,
            remember("unembedded-conflict", "unembedded-conflict", negative),
        )
        .await
        .unwrap();
        let query =
            json!({"category":"preference","embedding":embedding,"limit":4,"timeout_ms":1000});
        let current = memory(&owner, MemoryScope::Private, recall(query.clone()))
            .await
            .unwrap();
        assert_eq!(current["records"][0]["id"], id);
        assert_eq!(current["records"][0]["version"], 2);
        assert_eq!(current["records"][0]["similarity"], 1.0);
        assert_eq!(current["records"][1]["id"], "unembedded-conflict");
        assert_eq!(
            current["conflicts"][0]["competing_ids"],
            json!(["unembedded-conflict"])
        );
        assert_eq!(current["complete"], false);
        let historical = memory(
            &owner,
            MemoryScope::Private,
            recall(json!({"category":"preference","valid_at_ms":50,"limit":1,"timeout_ms":1000})),
        )
        .await
        .unwrap();
        assert_eq!(historical["records"][0]["id"], id);
        assert_eq!(historical["records"][0]["version"], 1);
        assert_eq!(historical["complete"], false);

        memory(
            &owner,
            MemoryScope::Private,
            json!({"op":"forget","id":id,"expected_version":2,"mutation_id":"forget-late-target"}),
        )
        .await
        .unwrap();
        let forgotten = memory(&owner, MemoryScope::Private, recall(query))
            .await
            .unwrap();
        assert_ne!(forgotten["records"][0]["id"], id);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn compact_semantic_scan_recovers_shifted_vectors_with_bounded_authority_reads() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let options = options(dir.path(), native);
        let db = Database::open(options.clone()).await.unwrap();
        let (_, credential) = db.provision_tenant("scalar-shop".into()).await.unwrap();
        let tenant = db.authenticate(&credential).await.unwrap();
        let (_, outsider_key) = db.provision_tenant("other-shop".into()).await.unwrap();
        let outsider = db.authenticate(&outsider_key).await.unwrap();
        let embedding = |values| json!({"model":"compact-memory","version":"v1","values":values});
        for number in 0..103 {
            let id = format!("record-{number:03}");
            let mut value = input("Unrelated records repeat an approximate coordinate.");
            value["key"] = json!(id);
            value["embedding"] = embedding(vec![1., -0.2, 0., 0., 0., 0.]);
            memory(&tenant, MemoryScope::Private, remember(&id, &id, value))
                .await
                .unwrap();
        }
        let first = memory(
            &tenant,
            MemoryScope::Private,
            json!({"op":"list","limit":32}),
        )
        .await
        .unwrap();
        let next = memory(
            &tenant,
            MemoryScope::Private,
            json!({"op":"list","limit":32,"after":first["next_after"]}),
        )
        .await
        .unwrap();
        let late = memory(
            &tenant,
            MemoryScope::Private,
            json!({"op":"list","limit":1,"after":next["next_after"]}),
        )
        .await
        .unwrap();
        let target = late["records"][0]["id"].as_str().unwrap();
        let mut corrected = input("Use the confirmed equipment after checking the receipt.");
        corrected["key"] = json!(target);
        corrected["embedding"] = embedding(vec![0.91, 0.89, 0.87, 0.86, 0.96, 0.2]);
        memory(
            &tenant,
            MemoryScope::Private,
            json!({"op":"correct","id":target,"expected_version":1,
                "mutation_id":"new-projection","input":corrected}),
        )
        .await
        .unwrap();
        let query: MemoryRecall = serde_json::from_value(json!({
            "embedding":embedding(vec![0.91, 0.89, 0.87, 0.86, 0.84, 0.2]),
            "limit":4,"timeout_ms":2000,
        }))
        .unwrap();
        let fast = MemoryRecall {
            timeout_ms: 250,
            ..query.clone()
        };
        let (control, trace) = tenant
            .persistent_memory_recall_diagnostic("memory".into(), MemoryScope::Private, fast)
            .await
            .unwrap();
        assert_eq!(trace.discovery.plan, "coordinate_postings");
        assert!(control.records.iter().all(|hit| hit.record.id != target));
        let (wide, trace) = tenant
            .persistent_memory_recall_diagnostic(
                "memory".into(),
                MemoryScope::Private,
                query.clone(),
            )
            .await
            .unwrap();
        assert_eq!(trace.discovery.plan, "compact_model_scan");
        assert_eq!(trace.discovery.compact_rows_scored, 103);
        assert!(trace.discovery.compact_covered);
        assert!(trace.discovery.hydrated_rows <= 64);
        assert!(!wide.complete);
        assert_eq!(wide.records[0].record.id, target);
        assert_eq!(wide.records[0].record.version, 2);
        assert!(wide.records[0].similarity.unwrap() > 0.99);
        assert!(
            trace
                .candidates
                .iter()
                .any(|hit| { hit.id == target && hit.version == 2 && hit.fate == "emitted" })
        );
        let (other, other_trace) = outsider
            .persistent_memory_recall_diagnostic(
                "memory".into(),
                MemoryScope::Private,
                query.clone(),
            )
            .await
            .unwrap();
        assert!(other.records.is_empty() && other_trace.candidates.is_empty());
        db.close().await.unwrap();
        let restored = Database::open(options).await.unwrap();
        let tenant = restored.authenticate(&credential).await.unwrap();
        let (again, _) = tenant
            .persistent_memory_recall_diagnostic(
                "memory".into(),
                MemoryScope::Private,
                query.clone(),
            )
            .await
            .unwrap();
        assert_eq!(again.records[0].record.id, target);
        memory(
            &tenant, MemoryScope::Private,
            json!({"op":"forget","id":target,"expected_version":2,"mutation_id":"forget-projection"}),
        ).await.unwrap();
        let (forgotten, trace) = tenant
            .persistent_memory_recall_diagnostic("memory".into(), MemoryScope::Private, query)
            .await
            .unwrap();
        assert_eq!(trace.discovery.compact_rows_scored, 102);
        assert!(forgotten.records.iter().all(|hit| hit.record.id != target));
        assert!(trace.candidates.iter().all(|hit| hit.id != target));
        restored.close().await.unwrap();
    }
}

#[tokio::test]
async fn graph_memory_references_are_applied_before_same_source_deduplication() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant("memory-refs".into()).await.unwrap();
        let owner = db.authenticate(&token).await.unwrap();
        let (_, other_token) = db
            .provision_tenant("memory-refs-other".into())
            .await
            .unwrap();
        let outsider = db.authenticate(&other_token).await.unwrap();
        let base = input("The agent must exclude curved displays");
        let mut separate = base.clone();
        separate["source"]["reference"] = json!("independent-folders");
        separate["polarity"] = json!("positive");
        let mut negative = base;
        negative["polarity"] = json!("negative");
        let mut equivalent = negative.clone();
        equivalent["embedding"] = json!({"model":"references","version":"v1","values":[1.0,0.0]});
        for (id, record) in [
            ("graph-target", negative),
            ("same-source-alias", equivalent),
            ("distinct-conflict", separate),
        ] {
            memory(&owner, MemoryScope::Private, remember(id, id, record))
                .await
                .unwrap();
        }
        let embedding = json!({"model":"references","version":"v1","values":[1.0,0.0]});
        let loose = memory(
            &owner,
            MemoryScope::Private,
            recall(json!({"embedding":embedding})),
        )
        .await
        .unwrap();
        let loose = loose["records"].as_array().unwrap();
        assert!(loose.iter().any(|row| row["id"] == "same-source-alias"));
        assert!(!loose.iter().any(|row| row["id"] == "graph-target"));

        let query = json!({"text":"displays","identities":[
            {"id":"graph-target","version":1},{"id":"distinct-conflict","version":1}]});
        let constrained = memory(&owner, MemoryScope::Private, recall(query.clone()))
            .await
            .unwrap();
        let identities: std::collections::BTreeSet<_> = constrained["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect();
        assert_eq!(
            identities,
            ["graph-target", "distinct-conflict"].into_iter().collect()
        );
        assert_eq!(constrained["conflicts"].as_array().unwrap().len(), 1);
        assert_eq!(constrained["complete"], true);
        assert_eq!(
            memory(&outsider, MemoryScope::Private, recall(query))
                .await
                .unwrap()["records"],
            json!([])
        );
        for refs in [json!([]), json!([{"id":"graph-target","version":2}])] {
            let empty = memory(
                &owner,
                MemoryScope::Private,
                recall(json!({"identities":refs})),
            )
            .await
            .unwrap();
            assert_eq!(empty["records"], json!([]));
            assert_eq!(empty["complete"], true);
        }
        memory(
            &owner,
            MemoryScope::Private,
            json!({"op":"forget","id":"graph-target","expected_version":1,"mutation_id":"forget-target"}),
        )
        .await
        .unwrap();
        assert_eq!(
            memory(
                &owner,
                MemoryScope::Private,
                recall(json!({"identities":[{"id":"graph-target","version":1}]}))
            )
            .await
            .unwrap()["records"],
            json!([])
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn finalized_conversation_is_verified_and_voice_join_is_fenced() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant("voice-shop".into()).await.unwrap();
        let owner = db.authenticate(&token).await.unwrap();
        let session = owner
            .open_voice_session("session".into(), "conversation".into(), 60)
            .await
            .unwrap();
        let mut source = input("The customer asked for a compatible adapter");
        source["source"] = json!({"kind":"conversation","fence":session.fence});
        let remember = remember("adapter", "finalized-voice", source);
        assert!(matches!(
            memory(&owner, MemoryScope::Private, remember.clone()).await,
            Err(Error::NotFound)
        ));
        owner
            .commit_voice_turn(
                session.fence.clone(),
                VoiceTurn {
                    transcript: "Which adapter supports my display?".into(),
                    generated: "I’ll check.".into(),
                },
            )
            .await
            .unwrap();
        owner
            .voice_action(VoiceAction::MemoryPut {
                fence: session.fence.clone(),
                lease: None,
                id: "conversation-note".into(),
                text: "Display adapter".into(),
                embedding: vec![1., 0.],
            })
            .await
            .unwrap();
        memory(&owner, MemoryScope::Private, remember.clone())
            .await
            .unwrap();
        let new_fence = owner
            .advance_voice_turn(session.fence.clone(), "next".into())
            .await
            .unwrap();
        let context = recall(json!({"voice_fence":new_fence,
            "conversation":{"budget_bytes":2048,"query_embedding":[1.,0.]}}));
        let result = memory(&owner, MemoryScope::Private, context.clone())
            .await
            .unwrap();
        assert_eq!(
            result["records"][0]["source_verification"],
            "verified_finalized_turn"
        );
        assert_eq!(
            result["conversation"]["turns"][0]["transcript"],
            "Which adapter supports my display?"
        );
        assert_eq!(
            result["conversation"]["memories"][0]["id"],
            "conversation-note"
        );
        assert!(matches!(
            memory(
                &owner,
                MemoryScope::Private,
                recall(json!({"voice_fence":session.fence}))
            )
            .await,
            Err(Error::StaleFence)
        ));
        let limited = MemoryAuthority::default();
        assert!(matches!(
            owner
                .persistent_memory_with_authority(
                    "memory".into(),
                    MemoryScope::Private,
                    request(context),
                    limited
                )
                .await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            owner
                .persistent_memory_with_authority(
                    "memory".into(),
                    MemoryScope::Private,
                    request(remember),
                    limited
                )
                .await,
            Err(Error::Forbidden)
        ));
        let hidden = owner
            .persistent_memory_with_authority(
                "memory".into(),
                MemoryScope::Private,
                request(json!({"op":"inspect","id":"adapter"})),
                limited,
            )
            .await
            .unwrap();
        assert!(serde_json::to_value(hidden).unwrap()["record"].is_null());
        db.close().await.unwrap();
    }
}

#[cfg(feature = "native-multimodel")]
#[tokio::test]
async fn knowledge_references_require_scope_and_exact_active_version() {
    use relay_core::graphrag::GraphRagRequest;
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, token) = db.provision_tenant("shop".into()).await.unwrap();
        let owner = db.authenticate(&token).await.unwrap();
        let graph = |value| {
            owner.graphrag(
                "knowledge".into(),
                serde_json::from_value::<GraphRagRequest>(value).unwrap(),
            )
        };
        graph(json!({"op":"configure","definition":{"source":"nodes","model":"catalog","model_version":"v1","dimensions":384}})).await.unwrap();
        for version in 1..=2 {
            let job = format!("manual-v{version}");
            graph(
                json!({"op":"begin","source_id":"manual","version":version,"job_id":job,"parts":1}),
            )
            .await
            .unwrap();
            graph(
                json!({"op":"stage","source_id":"manual","job_id":job,"part":0,
                "data":{"text":format!("Manual revision {version}")}}),
            )
            .await
            .unwrap();
            graph(json!({"op":"publish","source_id":"manual","job_id":job}))
                .await
                .unwrap();
            let mut supplied = input("Grounded in the published manual");
            supplied["source"] = json!({"kind":"knowledge","collection":"knowledge","source_id":"manual","source_version":version});
            let id = format!("memory-{version}");
            let write = remember(&id, &job, supplied);
            assert!(matches!(
                owner
                    .persistent_memory_with_authority(
                        "memory".into(),
                        MemoryScope::Shared,
                        request(write.clone()),
                        MemoryAuthority::default()
                    )
                    .await,
                Err(Error::Forbidden)
            ));
            memory(&owner, MemoryScope::Shared, write).await.unwrap();
            let visible = memory(&owner, MemoryScope::Shared, recall(json!({})))
                .await
                .unwrap();
            assert_eq!(visible["records"].as_array().unwrap().len(), 1);
            assert_eq!(visible["records"][0]["id"], id);
            assert_eq!(
                visible["records"][0]["source_verification"],
                "verified_knowledge_version"
            );
        }
        let reader = db
            .issue_credential(
                "shop".into(),
                "default".into(),
                Role::Reader,
                Some("memory".into()),
                60,
            )
            .await
            .unwrap();
        let reader = db.authenticate(&reader.api_key).await.unwrap();
        assert_eq!(
            memory(&reader, MemoryScope::Shared, recall(json!({})))
                .await
                .unwrap()["records"],
            json!([])
        );
        graph(json!({"op":"delete","source_id":"manual","version":2}))
            .await
            .unwrap();
        assert_eq!(
            memory(&owner, MemoryScope::Shared, recall(json!({})))
                .await
                .unwrap()["records"],
            json!([])
        );
        assert!(
            memory(
                &owner,
                MemoryScope::Shared,
                json!({"op":"inspect","id":"memory-2"})
            )
            .await
            .unwrap()["record"]
                .is_null()
        );
        db.close().await.unwrap();
    }
}

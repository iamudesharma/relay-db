#![cfg(feature = "native-shared-wal")]

use std::{fs, io::Write, path::Path, process::Command, time::Duration};

use relay_core::{ChangeEvent, Database, Document, Error, Mutation, NativeDurability, Options};
use serde_json::json;
use tempfile::tempdir;

fn options(root: &Path, durability: NativeDurability, count: u32) -> Options {
    let mut options = Options::new(root);
    options.native_storage = true;
    options.native_durability = durability;
    options.initial_shards = count;
    options.native_config.cache_pages = 32;
    options.native_config.dirty_cache_pages = 16;
    options.native_shared_wal.segment_bytes = 64 * 1024;
    options.native_shared_wal.retained_bytes = 8 << 20;
    options.native_shared_wal.group_delay = Duration::from_micros(250);
    options
}

fn insert(id: &str, value: &str) -> Mutation {
    Mutation::Insert {
        collection: "notes".into(),
        document: Document {
            id: id.into(),
            body: json!({ "text": value }),
        },
    }
}

fn copy_tree(source: &Path, target: &Path) {
    fs::create_dir(target).unwrap();
    for child in fs::read_dir(source).unwrap() {
        let child = child.unwrap();
        let destination = target.join(child.file_name());
        if child.file_type().unwrap().is_dir() {
            copy_tree(&child.path(), &destination);
        } else {
            fs::copy(child.path(), destination).unwrap();
        }
    }
}

async fn assert_open_error(options: Options) {
    assert!(matches!(
        Database::open(options).await,
        Err(Error::Layout(_))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_groups_share_the_live_log_and_refuse_layout_changes() {
    let temp = tempdir().unwrap();
    let root = temp.path().join("grouped");
    let grouping = NativeDurability::Grouped(vec![vec![1, 3], vec![4, 2]]);
    let db = Database::open(options(&root, grouping.clone(), 4))
        .await
        .unwrap();
    let (_, first_key) = db.provision_tenant("first".into()).await.unwrap();
    let first = db.authenticate(&first_key).await.unwrap();
    let (_, second_key) = db.provision_tenant("second".into()).await.unwrap();
    let second = db.authenticate(&second_key).await.unwrap();
    assert_ne!(first.shard_id(), second.shard_id());
    let initial = db.native_durability_stats();
    assert_eq!(initial[0].shards, [1, 3]);
    assert_eq!(initial[1].shards, [4, 2]);
    let retention = db.native_wal_retention(2, None, 1).await.unwrap();
    assert_eq!(
        retention
            .checkpoint_frontiers
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        [2, 4]
    );
    assert_eq!(
        retention.segments[0]
            .required_frontiers
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        [2, 4]
    );
    let (result1, result2) = tokio::join!(
        first.transact(vec![insert("same", "first")]),
        second.transact(vec![insert("same", "second")])
    );
    result1.unwrap();
    result2.unwrap();
    for (tenant, expected) in [(&first, "first"), (&second, "second")] {
        let value = tenant
            .get("notes".into(), "same".into())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(value.body["text"], expected);
        db.checkpoint_native_shard(tenant.shard_id()).await.unwrap();
    }
    let after = db.native_durability_stats();
    assert!(
        after.iter().map(|g| g.stats.barriers).sum::<u64>()
            > initial.iter().map(|g| g.stats.barriers).sum()
    );
    assert!(after.iter().all(|g| !g.stats.recovery_required));
    assert!(
        after
            .iter()
            .any(|g| g.positions.contains_key(&first.shard_id()))
    );
    assert!(
        after
            .iter()
            .any(|g| g.positions.contains_key(&second.shard_id()))
    );
    let file = root.join("shards/shard-000001/data.native");
    assert!(!file.with_file_name("data.native-wal").exists());
    db.close().await.unwrap();

    assert_open_error(Options::new(&root)).await;
    assert_open_error(options(&root, NativeDurability::Independent, 4)).await;
    assert_open_error(options(&root, NativeDurability::Global, 4)).await;
    assert_open_error(options(
        &root,
        NativeDurability::Grouped(vec![vec![1, 3], vec![2, 4]]),
        4,
    ))
    .await;
    assert_open_error(options(&root, grouping.clone(), 5)).await;
    // Startup may use the default initial count with a persisted fixed inventory.
    let db = Database::open(options(&root, grouping.clone(), 1))
        .await
        .unwrap();
    assert_eq!(db.shard_ids().count(), 4);
    let first = db.authenticate(&first_key).await.unwrap();
    assert!(
        first
            .get("notes".into(), "same".into())
            .await
            .unwrap()
            .is_some()
    );
    db.close().await.unwrap();

    let clone = temp.path().join("closed-copy");
    copy_tree(&root, &clone);
    let cloned = Database::open(options(&clone, grouping.clone(), 4))
        .await
        .unwrap();
    let second = cloned.authenticate(&second_key).await.unwrap();
    assert_eq!(
        second
            .get("notes".into(), "same".into())
            .await
            .unwrap()
            .unwrap()
            .body["text"],
        "second",
    );
    cloned.close().await.unwrap();

    fs::rename(
        root.join("catalog.native"),
        root.join("offline-catalog.native"),
    )
    .unwrap();
    assert_open_error(options(&root, grouping.clone(), 4)).await;
    assert!(!root.join("catalog.native").exists());
    assert!(!root.join("catalog.db").exists());
    fs::rename(
        root.join("offline-catalog.native"),
        root.join("catalog.native"),
    )
    .unwrap();

    // A cataloged shard cannot acquire a new log if its old domain is missing.
    fs::rename(
        root.join("durability/domain-01"),
        root.join("durability/offline-domain-01"),
    )
    .unwrap();
    assert_open_error(options(&root, grouping, 4)).await;
    assert!(!root.join("durability/domain-01").exists());
}

#[tokio::test]
async fn invalid_group_membership_does_not_publish_a_layout() {
    let temp = tempdir().unwrap();
    let root = temp.path().join("live");
    for bad in [
        vec![vec![1], vec![1]],
        vec![vec![1]],
        vec![vec![], vec![1, 2]],
        vec![vec![1, 3]],
    ] {
        assert_open_error(options(&root, NativeDurability::Grouped(bad), 2)).await;
        assert!(!root.join("native-layout").exists());
        assert!(!root.join("catalog.native").exists());
        assert!(!root.join("catalog.db").exists());
    }
    let db = Database::open(options(&root, NativeDurability::Global, 2))
        .await
        .unwrap();
    assert_eq!(db.native_durability_stats()[0].shards, [1, 2]);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grouped_backup_restores_overflow_receipts_routing_and_event_generations() {
    let temp = tempdir().unwrap();
    let root = temp.path().join("live");
    let backup = temp.path().join("backup");
    let restored = temp.path().join("restored");
    let durability = NativeDurability::Grouped(vec![vec![2, 1]]);
    let db = Database::open(options(&root, durability.clone(), 2))
        .await
        .unwrap();
    let (shard, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let (other_shard, other_key) = db
        .provision_partition("tenant".into(), "private".into(), "private".into())
        .await
        .unwrap();
    assert_ne!(shard, other_shard);
    let tenant = db.authenticate(&key).await.unwrap();
    let other = db.authenticate(&other_key).await.unwrap();
    let text = "voice".repeat(6_000);
    let receipt = tenant
        .transact_idempotent("first".into(), vec![insert("doc", &text)])
        .await
        .unwrap();
    other
        .transact(vec![insert("doc", "private")])
        .await
        .unwrap();
    let source_events = tenant
        .read_events(None, Default::default(), 10)
        .await
        .unwrap();
    let signing_key = db.token_signing_key().await.unwrap();
    db.backup_coordinated(backup.clone()).await.unwrap();
    // Creating the archive released the exclusive gate and refreshed its workers.
    assert!(
        tenant
            .get("notes".into(), "doc".into())
            .await
            .unwrap()
            .is_some()
    );
    db.close().await.unwrap();
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(backup.join("backup-manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["format"], 4);
    assert!(backup.join("catalog.archive").is_file());
    assert!(!backup.join("catalog.db").exists());
    assert_eq!(
        manifest["durability"]["durability"]["groups"],
        json!([[2, 1]])
    );
    assert!(!backup.join("durability").exists());

    Database::restore_backup(backup.clone(), restored.clone())
        .await
        .unwrap();
    assert_open_error(options(&restored, NativeDurability::Independent, 2)).await;
    let db = Database::open(options(&restored, durability.clone(), 1))
        .await
        .unwrap();
    assert_ne!(db.token_signing_key().await.unwrap(), signing_key);
    assert_eq!(db.native_durability_stats()[0].shards, [2, 1]);
    let tenant = db.authenticate(&key).await.unwrap();
    let other = db.authenticate(&other_key).await.unwrap();
    assert_eq!((tenant.shard_id(), other.shard_id()), (shard, other_shard));
    for (authorized, expected) in [(&tenant, text.as_str()), (&other, "private")] {
        let actual = authorized
            .get("notes".into(), "doc".into())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(actual.body["text"], expected);
    }
    assert_eq!(
        tenant
            .transact_idempotent("first".into(), vec![insert("doc", &text)])
            .await
            .unwrap(),
        receipt
    );
    let replayed = tenant
        .read_events(None, Default::default(), 10)
        .await
        .unwrap();
    assert_eq!(source_events.events, replayed.events);
    assert_ne!(source_events.cursor.generation, replayed.cursor.generation);
    assert!(matches!(
        tenant
            .read_events(Some(source_events.cursor), Default::default(), 10)
            .await,
        Err(Error::ResyncRequired)
    ));
    db.close().await.unwrap();

    let bad = temp.path().join("incomplete");
    fs::OpenOptions::new()
        .append(true)
        .open(backup.join("shards/shard-000002/shard.archive"))
        .unwrap()
        .write_all(b"bad")
        .unwrap();
    assert!(Database::restore_backup(backup, bad.clone()).await.is_err());
    assert_open_error(options(&bad, durability, 2)).await;
    let preserved = Database::quarantine_interrupted_backup(bad).await.unwrap();
    assert!(preserved.join(".relaydb-incomplete").is_file());
}

#[cfg(feature = "native-multimodel")]
#[tokio::test]
async fn global_backup_restores_voice_models_and_index_in_the_original_scope() {
    use std::collections::BTreeMap;

    use relay_core::{
        Direction, Distance, Edge, Embedding, Fact, IndexDefinition, IndexField, IndexKind,
        IndexPredicate, ModelMutation, Node, Traversal, VoiceAction, VoiceResult, VoiceTurn,
    };

    let dir = tempdir().unwrap();
    let db = Database::open(options(
        &dir.path().join("live"),
        NativeDurability::Global,
        2,
    ))
    .await
    .unwrap();
    let (owner_shard, owner_key) = db.provision_tenant("owner".into()).await.unwrap();
    let (peer_shard, peer_key) = db.provision_tenant("peer".into()).await.unwrap();
    let (outsider_shard, outsider_key) = db.provision_tenant("outsider".into()).await.unwrap();
    assert_ne!(owner_shard, peer_shard);
    assert_eq!(owner_shard, outsider_shard);

    let owner = db.authenticate(&owner_key).await.unwrap();
    let peer = db.authenticate(&peer_key).await.unwrap();
    let index = IndexDefinition {
        name: "by_text".into(),
        fields: vec![IndexField {
            field: "text".into(),
            kind: IndexKind::Text,
        }],
        unique: true,
    };
    owner
        .define_index("notes".into(), index, false)
        .await
        .unwrap();

    let fact = Fact {
        evidence: "source".into(),
        valid_from: 1,
        valid_until: Some(10),
        inferred: false,
    };
    let node = |id: &str| {
        ModelMutation::CreateNode(Node {
            id: id.into(),
            properties: json!({}),
            fact: fact.clone(),
        })
    };
    let edge = Edge {
        id: "prefers".into(),
        from: "guest".into(),
        to: "quiet".into(),
        relationship: "prefers".into(),
        fact: fact.clone(),
    };
    let mut query = vec![0.; 384];
    query[0] = 1.;
    let filter = BTreeMap::from([("source".into(), "declared".into())]);
    let embedding = Embedding {
        id: "quiet".into(),
        values: query.clone(),
        metadata: filter.clone(),
    };
    let model = owner.model_transact(
        "notes".into(),
        vec![
            ModelMutation::Document(insert("preference", "quiet room")),
            node("guest"),
            node("quiet"),
            ModelMutation::CreateEdge(edge.clone()),
            ModelMutation::UpsertVector(embedding.clone()),
        ],
        Some("preferences".into()),
    );
    let (model, peer_write) =
        tokio::join!(model, peer.transact(vec![insert("peer", "second shard")]));
    assert!(model.unwrap().committed);
    peer_write.unwrap();

    let fence = owner
        .open_voice_session("session".into(), "conversation".into(), 300)
        .await
        .unwrap()
        .fence;
    owner
        .voice_action(VoiceAction::MemoryPut {
            fence: fence.clone(),
            lease: None,
            id: "preference".into(),
            text: "quiet room".into(),
            embedding: vec![1., 0.],
        })
        .await
        .unwrap();
    let turn = VoiceTurn {
        transcript: "I'd prefer a quiet room".into(),
        generated: "Preference saved".into(),
    };
    owner
        .commit_voice_turn(fence.clone(), turn.clone())
        .await
        .unwrap();
    let source_events = owner
        .read_events(None, Default::default(), 16)
        .await
        .unwrap();
    assert!(
        source_events
            .events
            .iter()
            .any(|event| event.operation == "finalize_turn")
    );

    let archive = dir.path().join("archive");
    let restored = dir.path().join("restored");
    db.backup(archive.clone()).await.unwrap();
    Database::restore_backup(archive, restored.clone())
        .await
        .unwrap();
    assert_open_error(options(&restored, NativeDurability::Independent, 2)).await;
    let db = Database::open(options(&restored, NativeDurability::Global, 2))
        .await
        .unwrap();
    let domains = db.native_durability_stats();
    assert_eq!(domains.len(), 1);
    assert_eq!(domains[0].shards, [1, 2]);
    let owner = db.authenticate(&owner_key).await.unwrap();
    let outsider = db.authenticate(&outsider_key).await.unwrap();
    let peer = db.authenticate(&peer_key).await.unwrap();
    assert_eq!(owner.shard_id(), outsider.shard_id());
    assert_eq!(
        peer.get("notes".into(), "peer".into())
            .await
            .unwrap()
            .unwrap()
            .body["text"],
        "second shard"
    );

    let indexed = owner
        .scan_index(
            "notes".into(),
            "by_text".into(),
            IndexPredicate::Prefix(vec![json!("quiet room")]),
        )
        .await
        .unwrap()
        .next_page(4)
        .await
        .unwrap();
    assert_eq!(indexed.len(), 1);
    assert_eq!(indexed[0].document.id, "preference");
    let adjacency = owner
        .traverse(
            "notes".into(),
            Traversal {
                start: "guest".into(),
                direction: Direction::Outgoing,
                relationship: Some("prefers".into()),
                at: 2,
                hops: 1,
                max_edges: 4,
                max_examined: 4,
            },
        )
        .await
        .unwrap();
    assert_eq!(adjacency, [edge]);
    assert_eq!(
        owner
            .embedding("notes".into(), "quiet".into())
            .await
            .unwrap(),
        Some(embedding)
    );
    let hits = owner
        .nearest(
            "notes".into(),
            query.clone(),
            Distance::Cosine,
            filter.clone(),
            1,
        )
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, "quiet");
    assert_eq!(
        owner.voice_turn(fence.clone()).await.unwrap(),
        Some(turn.clone())
    );
    let VoiceResult::Context(context) = owner
        .voice_action(VoiceAction::Context {
            session_id: "session".into(),
            query_embedding: Some(vec![1., 0.]),
            budget_bytes: 8192,
        })
        .await
        .unwrap()
    else {
        panic!("expected restored voice context")
    };
    assert_eq!(context.turns[0].transcript, turn.transcript);
    assert_eq!(context.memories[0].text, "quiet room");

    assert_eq!(
        outsider
            .get("notes".into(), "preference".into())
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        outsider
            .graph_edge("notes".into(), "prefers".into())
            .await
            .unwrap(),
        None
    );
    assert!(
        outsider
            .nearest("notes".into(), query, Distance::Cosine, filter, 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(outsider.voice_turn(fence).await.unwrap(), None);
    let replayed = owner
        .read_events(None, Default::default(), 16)
        .await
        .unwrap();
    assert_eq!(replayed.events, source_events.events);
    assert_eq!(replayed.cursor, owner.event_head().await.unwrap());
    assert_ne!(replayed.cursor.generation, source_events.cursor.generation);
    assert!(matches!(
        owner
            .read_events(Some(source_events.cursor), Default::default(), 16)
            .await,
        Err(Error::ResyncRequired)
    ));
    db.close().await.unwrap();
}

#[test]
#[ignore = "subprocess fixture invoked by shared_acknowledgements_survive_process_exit"]
fn shared_writer_process_fixture() {
    let scratch = std::path::PathBuf::from(std::env::var_os("RELAY_NATIVE_SHARED_EXIT").unwrap());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let compact = std::env::var_os("RELAY_TEST_COMPACT_WAL").is_some();
        let mut options = options(&scratch.join("live"), NativeDurability::Global, 2);
        options.native_shared_wal.compact_wal = compact;
        if compact {
            options.native_config.dirty_cache_pages = 0;
        }
        let db = Database::open(options).await.unwrap();
        let (first_shard, first) = db.provision_tenant("first".into()).await.unwrap();
        let (_, second) = db.provision_tenant("second".into()).await.unwrap();
        let left = db.authenticate(&first).await.unwrap();
        let right = db.authenticate(&second).await.unwrap();
        assert_ne!(left.shard_id(), right.shard_id());
        let payload = "watermark".repeat(1_100);
        let (a, b) = tokio::join!(
            left.transact_idempotent("left".into(), vec![insert("event", &payload)]),
            right.transact_idempotent("right".into(), vec![insert("event", "right")]),
        );
        a.unwrap();
        b.unwrap();
        let stats = db.native_durability_stats()[0].stats;
        assert!(stats.logical_transactions >= 2);
        if compact {
            assert!(stats.compact_submissions >= 2);
            assert!(stats.appended_bytes < stats.logical_payload_bytes);
        }
        assert!(
            db.native_shard_diagnostics(left.shard_id())
                .await
                .unwrap()
                .working_set
                .local_wal_bytes
                > 0
        );
        let mut source_events = Vec::new();
        for tenant in [&left, &right] {
            let events = tenant
                .read_events(None, Default::default(), 5)
                .await
                .unwrap()
                .events;
            assert_eq!(events.len(), 1);
            source_events.push(events);
        }
        fs::write(
            scratch.join("events.json"),
            serde_json::to_vec(&source_events).unwrap(),
        )
        .unwrap();
        fs::write(scratch.join("credentials"), format!("{first}\n{second}")).unwrap();
        fs::write(scratch.join("first-shard"), first_shard.to_string()).unwrap();
        // Bypass both runtime and engine Drop. This leaves acknowledged WAL
        // frames available to the next process without a closing checkpoint.
        std::process::exit(0);
    });
}

#[tokio::test]
async fn shared_acknowledgements_survive_process_exit() {
    verify_process_exit(false, None).await;
}

#[tokio::test]
async fn compact_shared_wal_recovers_acknowledged_records_with_torn_or_missing_data_pages() {
    verify_process_exit(true, Some(true)).await;
    verify_process_exit(true, Some(false)).await;
}

async fn verify_process_exit(compact: bool, missing_page: Option<bool>) {
    let scratch = tempdir().unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--ignored", "--exact", "shared_writer_process_fixture"])
        .env("RELAY_NATIVE_SHARED_EXIT", scratch.path());
    if compact {
        command.env("RELAY_TEST_COMPACT_WAL", "1");
    } else {
        command.env_remove("RELAY_TEST_COMPACT_WAL");
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "shared subprocess failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    let keys = fs::read_to_string(scratch.path().join("credentials")).unwrap();
    assert_eq!(keys.lines().count(), 2);
    let source_events: [Vec<ChangeEvent>; 2] =
        serde_json::from_slice(&fs::read(scratch.path().join("events.json")).unwrap()).unwrap();
    let root = scratch.path().join("live");
    if let Some(missing_page) = missing_page {
        use std::io::{Seek, SeekFrom};

        use relay_storage_native::PAGE_SIZE;
        let shard = fs::read_to_string(scratch.path().join("first-shard"))
            .unwrap()
            .parse::<u32>()
            .unwrap();
        let path = root.join(format!("shards/shard-{shard:06}/data.native"));
        let data_start = 2 * PAGE_SIZE as u64;
        let mut data = fs::OpenOptions::new().write(true).open(path).unwrap();
        assert!(data.metadata().unwrap().len() > data_start);
        if missing_page {
            data.set_len(data_start).unwrap();
        } else {
            data.seek(SeekFrom::Start(data_start + PAGE_SIZE as u64 / 2))
                .unwrap();
            data.write_all(&[0xa5; PAGE_SIZE / 2]).unwrap();
        }
        data.sync_all().unwrap();
    }
    // The default writer also reads existing compact envelopes.
    let db = Database::open(options(&root, NativeDurability::Global, 2))
        .await
        .unwrap();
    let payload = "watermark".repeat(1_100);
    for ((key, (id, expected)), expected_events) in keys
        .lines()
        .zip([("left", payload.as_str()), ("right", "right")])
        .zip(source_events)
    {
        let tenant = db.authenticate(key).await.unwrap();
        assert_eq!(
            tenant
                .get("notes".into(), "event".into())
                .await
                .unwrap()
                .unwrap()
                .body["text"],
            expected,
        );
        tenant
            .transact_idempotent(id.into(), vec![insert("event", expected)])
            .await
            .unwrap();
        assert_eq!(
            tenant
                .read_events(None, Default::default(), 5)
                .await
                .unwrap()
                .events,
            expected_events,
        );
    }
    db.close().await.unwrap();
}

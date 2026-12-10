use relay_core::{Database, Document, Error, EventFilter, Mutation, Options};
use serde_json::json;
use tempfile::tempdir;

fn insert(id: &str) -> Mutation {
    Mutation::Insert {
        collection: "messages".into(),
        document: Document {
            id: id.into(),
            body: json!({}),
        },
    }
}

#[tokio::test]
async fn event_order_filtering_atomicity_and_restore_generation() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("source");
    let db = Database::open(Options::new(&path)).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let beginning = tenant.event_head().await.unwrap();
    assert_eq!(beginning.sequence, 0);
    tenant
        .transact_idempotent("batch".into(), vec![insert("first"), insert("second")])
        .await
        .unwrap();
    assert!(matches!(
        tenant
            .transact(vec![insert("rolled-back"), insert("first")])
            .await,
        Err(Error::Conflict)
    ));
    tenant
        .transact_idempotent("batch".into(), vec![insert("first"), insert("second")])
        .await
        .unwrap();

    let first = tenant
        .read_events(Some(beginning.clone()), EventFilter::default(), 1)
        .await
        .unwrap();
    assert!(first.has_more);
    let second = tenant
        .read_events(Some(first.cursor.clone()), EventFilter::default(), 1)
        .await
        .unwrap();
    assert!(!second.has_more);
    assert_eq!(
        first.events[0].transaction_id,
        second.events[0].transaction_id
    );
    assert_ne!(first.events[0].event_id, second.events[0].event_id);
    assert!(first.events[0].sequence < second.events[0].sequence);
    let filtered = tenant
        .read_events(
            Some(beginning.clone()),
            EventFilter {
                collection: Some("messages".into()),
                record_id: Some("second".into()),
                ..Default::default()
            },
            1,
        )
        .await
        .unwrap();
    assert_eq!(filtered.events, second.events);

    let backup = temp.path().join("backup");
    let restored = temp.path().join("restored");
    db.backup(backup.clone()).await.unwrap();
    Database::restore_backup(backup, restored.clone())
        .await
        .unwrap();
    let db = Database::open(Options::new(restored)).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    assert!(matches!(
        tenant
            .read_events(Some(beginning), EventFilter::default(), 10)
            .await,
        Err(Error::ResyncRequired)
    ));
    let events = tenant
        .read_events(None, EventFilter::default(), 10)
        .await
        .unwrap();
    assert_eq!(
        events.events,
        [first.events[0].clone(), second.events[0].clone()]
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn failed_batch_positions_and_retries_match_the_committed_event_model() {
    assert_failed_batch_positions_and_retries(false).await;
    #[cfg(feature = "native-shared-wal")]
    assert_failed_batch_positions_and_retries(true).await;
}

async fn assert_failed_batch_positions_and_retries(native: bool) {
    let dir = tempdir().unwrap();
    let mut options = Options::new(dir.path());
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    tenant.transact(vec![insert("existing")]).await.unwrap();
    let origin = tenant.event_head().await.unwrap();
    let mut batches = Vec::new();
    let mut expected = Vec::new();
    for len in 1..=4 {
        for conflict in 0..len {
            let request = format!("batch-{len}-{conflict}");
            let ids: Vec<_> = (0..len).map(|i| format!("{request}-{i}")).collect();
            let mutations: Vec<_> = ids.iter().map(|id| insert(id)).collect();
            let mut invalid = mutations.clone();
            invalid[conflict] = insert("existing");
            let head = tenant.event_head().await.unwrap();
            assert!(matches!(
                tenant.transact_idempotent(request.clone(), invalid).await,
                Err(Error::Conflict)
            ));
            assert_eq!(tenant.event_head().await.unwrap(), head);
            for id in &ids {
                assert_eq!(
                    tenant.get("messages".into(), id.clone()).await.unwrap(),
                    None
                );
            }
            tenant
                .transact_idempotent(request.clone(), mutations.clone())
                .await
                .unwrap();
            expected.extend(ids);
            batches.push((request, mutations));
        }
    }
    let before = tenant
        .read_events(Some(origin.clone()), EventFilter::default(), 64)
        .await
        .unwrap();
    assert!(!before.has_more);
    assert!(
        before
            .events
            .iter()
            .map(|event| &event.record_id)
            .eq(&expected)
    );
    db.close().await.unwrap();

    let db = Database::open(options).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    for (request, mutations) in batches {
        tenant
            .transact_idempotent(request, mutations)
            .await
            .unwrap();
    }
    let after = tenant
        .read_events(Some(origin), EventFilter::default(), 64)
        .await
        .unwrap();
    assert_eq!(before.events, after.events);
    assert_eq!(before.cursor, after.cursor);
    db.close().await.unwrap();
}

#[tokio::test]
async fn durable_retention_rejects_missing_history() {
    let temp = tempdir().unwrap();
    let db = Database::open(Options::new(temp.path())).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let beginning = tenant.event_head().await.unwrap();
    tenant.transact(vec![insert("first")]).await.unwrap();
    let first = tenant.event_head().await.unwrap();
    for batch in 0..128 {
        tenant
            .transact(
                (0..32)
                    .map(|row| insert(&format!("{batch}-{row}")))
                    .collect(),
            )
            .await
            .unwrap();
    }
    assert!(matches!(
        tenant
            .read_events(Some(beginning), EventFilter::default(), 1)
            .await,
        Err(Error::ResyncRequired)
    ));
    assert_eq!(
        tenant
            .read_events(Some(first), EventFilter::default(), 1)
            .await
            .unwrap()
            .events[0]
            .record_id,
        "0-0"
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn retention_policy_changes_preserve_the_partition_event_suffix() {
    let temp = tempdir().unwrap();
    let options = Options::new(temp.path());
    let mut db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let (_, other_key) = db.provision_tenant("other".into()).await.unwrap();
    let origin = db
        .authenticate(&key)
        .await
        .unwrap()
        .event_head()
        .await
        .unwrap();
    let other_origin = db
        .authenticate(&other_key)
        .await
        .unwrap()
        .event_head()
        .await
        .unwrap();
    assert_eq!(origin.shard_id, other_origin.shard_id);

    let mut keep = 3;
    db.set_event_retention("tenant".into(), "default".into(), keep)
        .await
        .unwrap();
    let mut floor = origin.clone();
    let mut discarded = None;
    let mut live = std::collections::VecDeque::new();
    let mut other_count = 0;
    for step in 0..24 {
        if step == 12 {
            db.close().await.unwrap();
            db = Database::open(options.clone()).await.unwrap();
        }
        let tenant = db.authenticate(&key).await.unwrap();
        let other = db.authenticate(&other_key).await.unwrap();
        match step % 6 {
            0 | 1 | 3 | 4 => {
                let id = format!("event-{step}");
                other.transact(vec![insert(&id)]).await.unwrap();
                other_count += 1;
                tenant.transact(vec![insert(&id)]).await.unwrap();
                live.push_back((id, tenant.event_head().await.unwrap()));
            }
            action => {
                keep = if action == 2 { 1 } else { 4 };
                let before = tenant.event_head().await.unwrap();
                db.set_event_retention("tenant".into(), "default".into(), keep)
                    .await
                    .unwrap();
                let tenant = db.authenticate(&key).await.unwrap();
                assert_eq!(tenant.event_head().await.unwrap(), before);
            }
        }
        while live.len() > keep as usize {
            let (_, cursor) = live.pop_front().unwrap();
            discarded = Some(std::mem::replace(&mut floor, cursor));
        }
        let tenant = db.authenticate(&key).await.unwrap();
        let page = tenant
            .read_events(Some(floor.clone()), EventFilter::default(), 8)
            .await
            .unwrap();
        assert!(!page.has_more);
        assert!(
            page.events
                .iter()
                .map(|row| &row.record_id)
                .eq(live.iter().map(|(id, _)| id))
        );
        if let Some(older) = &discarded {
            assert!(matches!(
                tenant
                    .read_events(Some(older.clone()), EventFilter::default(), 8)
                    .await,
                Err(Error::ResyncRequired)
            ));
        }
        let neighbor = db.authenticate(&other_key).await.unwrap();
        let neighbor_page = neighbor
            .read_events(Some(other_origin.clone()), EventFilter::default(), 32)
            .await
            .unwrap();
        assert_eq!(neighbor_page.events.len(), other_count);
        assert!(
            neighbor_page
                .events
                .iter()
                .all(|row| row.tenant_id == "other")
        );
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn replay_cursor_matrix_agrees_with_ordered_partition_history() {
    for native in [false, true]
        .into_iter()
        .filter(|native| !native || cfg!(feature = "native-storage"))
    {
        let temp = tempdir().unwrap();
        let mut options = Options::new(temp.path());
        options.native_storage = native;
        let db = Database::open(options.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("events".into()).await.unwrap();
        let (_, other_key) = db.provision_tenant("other".into()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let other = db.authenticate(&other_key).await.unwrap();
        let origin = tenant.event_head().await.unwrap();
        let mut expected = Vec::new();
        let mut cursors = vec![(origin.clone(), 0)];
        let mut labels = Vec::new();

        for (round, size) in [1, 4, 2, 3, 1].into_iter().enumerate() {
            // The same record IDs in a neighboring scope are never returned.
            // On SQLite the intervening writes also create physical gaps.
            let records: Vec<_> = (0..size).map(|row| format!("{round}-{row}")).collect();
            let batch: Vec<_> = records
                .iter()
                .enumerate()
                .map(|(row, id)| {
                    let conversation = row.is_multiple_of(2).then_some("conversation");
                    let topic = (round + row).is_multiple_of(3).then_some("topic");
                    labels.push((conversation, topic));
                    Mutation::Insert {
                        collection: "messages".into(),
                        document: Document {
                            id: id.clone(),
                            body: json!({"conversation_id":conversation,"topic":topic}),
                        },
                    }
                })
                .collect();
            other.transact(batch.clone()).await.unwrap();
            tenant.transact(batch).await.unwrap();
            expected.extend(records);
            let head = tenant.event_head().await.unwrap();
            cursors.push((head.clone(), expected.len()));

            for (cursor, offset) in &cursors {
                let remaining = &expected[*offset..];
                for limit in [1, 2, 4] {
                    let page = tenant
                        .read_events(Some(cursor.clone()), EventFilter::default(), limit)
                        .await
                        .unwrap();
                    assert_eq!(page.has_more, remaining.len() > limit as usize);
                    assert!(
                        page.events
                            .iter()
                            .map(|event| &event.record_id)
                            .eq(remaining.iter().take(limit as usize))
                    );
                    assert!(page.events.iter().all(|event| event.tenant_id == "events"));
                    if page.has_more {
                        assert_eq!(page.cursor.sequence, page.events.last().unwrap().sequence);
                    } else {
                        assert_eq!(page.cursor, head);
                    }
                }
                for invalid in 1..8 {
                    let mut forged = cursor.clone();
                    if invalid & 1 != 0 {
                        forged.shard_id = forged.shard_id.checked_add(1).unwrap();
                    }
                    if invalid & 2 != 0 {
                        forged.generation.push('x');
                    }
                    if invalid & 4 != 0 {
                        forged.stream_id.push('x');
                    }
                    assert!(matches!(
                        tenant
                            .read_events(Some(forged), EventFilter::default(), 4)
                            .await,
                        Err(Error::ResyncRequired)
                    ));
                }
            }
            for sequence in [i64::MIN, -1, head.sequence + 1, i64::MAX] {
                let mut forged = head.clone();
                forged.sequence = sequence;
                assert!(matches!(
                    tenant
                        .read_events(Some(forged), EventFilter::default(), 4)
                        .await,
                    Err(Error::ResyncRequired)
                ));
            }
        }
        assert_replay_filters(&tenant, &origin, &expected, &labels).await;
        db.close().await.unwrap();

        // A fresh SQLite reader takes the SQL path rather than the write ring.
        let db = Database::open(options).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        assert_replay_filters(&tenant, &origin, &expected, &labels).await;
        db.close().await.unwrap();
    }
}

async fn assert_replay_filters(
    tenant: &relay_core::Tenant<'_>,
    origin: &relay_core::StreamCursor,
    ids: &[String],
    labels: &[(Option<&str>, Option<&str>)],
) {
    for requirements in 0..16 {
        let collection = (requirements & 1 != 0).then_some("messages");
        let id = (requirements & 2 != 0).then_some("1-1");
        let conversation = (requirements & 4 != 0).then_some("conversation");
        let topic = (requirements & 8 != 0).then_some("topic");
        let filter = EventFilter {
            collection: collection.map(str::to_owned),
            record_id: id.map(str::to_owned),
            conversation_id: conversation.map(str::to_owned),
            topic: topic.map(str::to_owned),
        };
        let expected: Vec<_> = ids
            .iter()
            .zip(labels)
            .filter(|(actual_id, (actual_conversation, actual_topic))| {
                (id.is_none() || id == Some(actual_id.as_str()))
                    && (conversation.is_none() || conversation == *actual_conversation)
                    && (topic.is_none() || topic == *actual_topic)
            })
            .map(|(id, _)| id.as_str())
            .collect();
        let page = tenant
            .read_events(Some(origin.clone()), filter, 16)
            .await
            .unwrap();
        assert!(!page.has_more);
        assert_eq!(
            page.events
                .iter()
                .map(|event| event.record_id.as_str())
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[tokio::test]
async fn upgrading_a_v3_shard_keeps_old_cursors_and_unlabeled_history() {
    let temp = tempdir().unwrap();
    let options = Options::new(temp.path());
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let origin = tenant.event_head().await.unwrap();
    tenant.transact(vec![insert("legacy")]).await.unwrap();
    db.close().await.unwrap();

    // Recreate the v3 outbox layout while preserving its committed data.
    let shard =
        rusqlite::Connection::open(temp.path().join("shards/shard-000001/data.db")).unwrap();
    shard
        .execute_batch(
            "
        DROP TABLE online_migrations;
        DROP TABLE IF EXISTS graph_keys;
        DROP TABLE partition_retention;
        DROP TABLE partition_streams;
        DROP TABLE memory_terms;
        DROP TABLE memory_entries;
        DROP TABLE voice_context_versions;
        DROP TABLE voice_snapshots;
        DROP TABLE voice_memories;
        DROP TABLE voice_tool_calls;
        DROP TABLE voice_turns;
        DROP TABLE voice_transitions;
        DROP TABLE voice_sessions;
        ALTER TABLE change_events DROP COLUMN conversation_id;
        ALTER TABLE change_events DROP COLUMN topic;
        ALTER TABLE change_events DROP COLUMN schema_version;
        PRAGMA user_version = 3;
    ",
        )
        .unwrap();
    drop(shard);
    let db = Database::open(options).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let old = tenant
        .read_events(Some(origin.clone()), EventFilter::default(), 8)
        .await
        .unwrap();
    assert_eq!(old.events[0].schema_version, 1);
    assert_eq!(old.events[0].record_id, "legacy");
    assert_eq!(old.events[0].topic, None);
    tenant
        .transact(vec![Mutation::Insert {
            collection: "messages".into(),
            document: Document {
                id: "new".into(),
                body: json!({"conversation_id":"room","topic":"voice"}),
            },
        }])
        .await
        .unwrap();
    let filtered = tenant
        .read_events(
            Some(origin),
            EventFilter {
                conversation_id: Some("room".into()),
                topic: Some("voice".into()),
                ..Default::default()
            },
            8,
        )
        .await
        .unwrap();
    assert_eq!(filtered.events.len(), 1);
    assert_eq!(filtered.events[0].record_id, "new");
    assert_eq!(filtered.events[0].schema_version, 2);
    db.close().await.unwrap();
}

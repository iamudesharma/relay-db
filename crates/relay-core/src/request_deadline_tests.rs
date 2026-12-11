use super::*;
use crate::with_request_deadline;
use std::sync::mpsc::{Sender, channel};
use tokio::{sync::oneshot, task::JoinHandle};

const WAIT: Duration = Duration::from_secs(5);
const EXPIRY: Duration = Duration::from_millis(250);

fn configured_backends() -> Vec<fn(&Path) -> Options> {
    vec![
        |path| Options::new(path),
        #[cfg(feature = "native-storage")]
        |path| {
            let mut options = Options::new(path);
            options.native_storage = true;
            options
        },
        #[cfg(feature = "native-shared-wal")]
        |path| {
            let mut options = Options::new(path);
            options.native_storage = true;
            options.native_durability = NativeDurability::Global;
            options
        },
    ]
}

fn insert(id: &str) -> Mutation {
    Mutation::Insert {
        collection: "notes".into(),
        document: Document {
            id: id.into(),
            body: serde_json::json!({"text": "durable"}),
        },
    }
}

async fn hold_writer(
    db: Arc<Database>,
    key: String,
    deadline: Option<Duration>,
    mutations: Vec<Mutation>,
) -> (Sender<()>, JoinHandle<Result<()>>) {
    let (started, ready) = oneshot::channel();
    let (release, resume) = channel();
    let task = tokio::spawn(async move {
        let tenant = db.authenticate(&key).await?;
        let scope = tenant.scope.clone();
        let shard = tenant.lease().await?;
        let bytes = shard.write_bytes.clone().try_acquire_owned().unwrap();
        let write = shard.writer.call(
            scope.tenant.clone(),
            WritePriority::Realtime,
            bytes,
            None,
            move |writer| {
                started.send(()).unwrap();
                resume.recv_timeout(WAIT).unwrap();
                if !mutations.is_empty() {
                    writer.transact(&scope, &mutations, None)?;
                }
                Ok(())
            },
        );
        match deadline {
            Some(time) => with_request_deadline(time, write).await,
            None => write.await,
        }
    });
    tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
    (release, task)
}

#[tokio::test]
async fn expired_queued_write_leaves_no_document_event_or_receipt() {
    for options in configured_backends() {
        let directory = tempfile::tempdir().unwrap();
        let database = Arc::new(Database::open(options(directory.path())).await.unwrap());
        let (_, key) = database.provision_tenant("tenant".into()).await.unwrap();
        let (release, blocker) = hold_writer(database.clone(), key.clone(), None, vec![]).await;
        let tenant = database.authenticate(&key).await.unwrap();
        let cursor = tenant.event_head().await.unwrap();
        let expired = with_request_deadline(
            EXPIRY,
            tenant.transact_idempotent("request".into(), vec![insert("expired")]),
        )
        .await;
        assert!(matches!(expired, Err(Error::DeadlineExceeded)));
        assert_eq!(database.write_queue_metrics()[0].1.realtime_depth, 1);
        release.send(()).unwrap();
        blocker.await.unwrap().unwrap();
        // The same key with different content can commit after the timeout.
        tenant
            .transact_idempotent("request".into(), vec![insert("retry")])
            .await
            .unwrap();
        assert!(
            tenant
                .get("notes".into(), "expired".into())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            tenant
                .get("notes".into(), "retry".into())
                .await
                .unwrap()
                .is_some()
        );
        let events = tenant
            .read_events(Some(cursor), EventFilter::default(), 10)
            .await
            .unwrap();
        assert_eq!(events.events.len(), 1);
        assert_eq!(events.events[0].record_id, "retry");
        assert_eq!(
            database.write_queue_metrics()[0].1.expired_before_execution,
            1
        );
    }
}

#[tokio::test]
async fn dropping_scoped_request_cancels_its_queued_write() {
    let directory = tempfile::tempdir().unwrap();
    let database = Arc::new(
        Database::open(Options::new(directory.path()))
            .await
            .unwrap(),
    );
    let (_, key) = database.provision_tenant("tenant".into()).await.unwrap();
    let (release, blocker) = hold_writer(database.clone(), key.clone(), None, vec![]).await;
    let caller = tokio::spawn({
        let database = database.clone();
        let key = key.clone();
        async move {
            let tenant = database.authenticate(&key).await?;
            with_request_deadline(WAIT, tenant.transact(vec![insert("cancelled")])).await
        }
    });
    tokio::time::timeout(WAIT, async {
        while database.write_queue_metrics()[0].1.realtime_depth == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    blocker.await.unwrap().unwrap();
    let tenant = database.authenticate(&key).await.unwrap();
    tenant.transact(vec![insert("later")]).await.unwrap();
    assert!(
        tenant
            .get("notes".into(), "cancelled".into())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn bulk_progress_counts_expired_and_cancelled_realtime_selections() {
    for options in configured_backends() {
        let directory = tempfile::tempdir().unwrap();
        let mut options = options(directory.path());
        options.queue_capacity = 64;
        let database = Arc::new(Database::open(options).await.unwrap());
        let (_, key) = database.provision_tenant("fairness".into()).await.unwrap();
        let tenant = database.authenticate(&key).await.unwrap();
        let origin = tenant.event_head().await.unwrap();
        let (release, blocker) = hold_writer(database.clone(), key.clone(), None, vec![]).await;
        let mut expired = std::pin::pin!(with_request_deadline(
            EXPIRY,
            tenant.transact(vec![insert("expired")]),
        ));
        let mut cancelled = Box::pin(with_request_deadline(
            WAIT,
            tenant.transact(vec![insert("cancelled")]),
        ));
        assert!(
            std::future::poll_fn(|cx| {
                assert!(expired.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(cancelled.as_mut().poll(cx).is_pending())
            })
            .await
        );
        assert_eq!(database.write_queue_metrics()[0].1.realtime_depth, 2);
        drop(cancelled);
        assert!(matches!(expired.await, Err(Error::DeadlineExceeded)));

        let bulk = tokio::spawn({
            let database = database.clone();
            let key = key.clone();
            async move {
                database
                    .authenticate(&key)
                    .await?
                    .transact_with_priority(vec![insert("bulk")], None, WritePriority::Bulk)
                    .await
            }
        });
        let realtime: Vec<_> = (0..16)
            .map(|i| {
                tokio::spawn({
                    let database = database.clone();
                    let key = key.clone();
                    async move {
                        database
                            .authenticate(&key)
                            .await?
                            .transact(vec![insert(&format!("rt-{i:02}"))])
                            .await
                    }
                })
            })
            .collect();
        tokio::time::timeout(WAIT, async {
            loop {
                let metrics = &database.write_queue_metrics()[0].1;
                if metrics.realtime_depth == 18 && metrics.bulk_depth == 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        release.send(()).unwrap();
        blocker.await.unwrap().unwrap();
        bulk.await.unwrap().unwrap();
        for request in realtime {
            request.await.unwrap().unwrap();
        }
        let events = tenant
            .read_events(Some(origin), EventFilter::default(), 32)
            .await
            .unwrap();
        assert_eq!(events.events.len(), 17);
        // The initial executing job consumed one selection. The expired and
        // cancelled entries consume two more, leaving one live foreground write.
        assert_eq!(events.events[1].record_id, "bulk");
        assert_eq!(
            database.write_queue_metrics()[0].1.expired_before_execution,
            2
        );
    }
}

#[tokio::test]
async fn byte_budget_is_shared_by_shards_and_reserves_voice_capacity() {
    let directory = tempfile::tempdir().unwrap();
    let mut options = Options::new(directory.path());
    options.initial_shards = 2;
    let database = Database::open(options).await.unwrap();
    let (first, _) = database.provision_tenant("first".into()).await.unwrap();
    let (second, key) = database.provision_tenant("second".into()).await.unwrap();
    assert_ne!(first, second);
    let lease = database.shards[&first]
        .lease(database.admit().unwrap())
        .await
        .unwrap();
    let budget = database.write_budget_metrics();
    let remaining = 8192;
    let reserved = budget.regular_limit - remaining;
    let hold = lease
        .write_bytes
        .clone()
        .try_acquire_many_owned(reserved as u32)
        .unwrap();
    assert_eq!(database.write_budget_metrics().regular_reserved, reserved);
    let tenant = database.authenticate(&key).await.unwrap();
    let mut text = String::with_capacity(remaining * 2);
    text.push('a');
    let write = Mutation::Insert {
        collection: "notes".into(),
        document: Document {
            id: "large-allocation".into(),
            body: serde_json::Value::Object(serde_json::Map::from_iter([(
                "text".into(),
                serde_json::Value::String(text),
            )])),
        },
    };
    assert!(matches!(
        tenant.transact(vec![write]).await,
        Err(Error::Overloaded)
    ));
    assert_eq!(database.write_queue_metrics()[1].1.byte_budget_rejected, 1);
    assert!(
        tenant
            .open_voice_session("voice".into(), "conversation".into(), 60)
            .await
            .is_ok()
    );
    assert!(matches!(
        tenant
            .transact_with_priority(vec![insert("spoofed")], None, WritePriority::Voice)
            .await,
        Err(Error::Invalid(_))
    ));
    drop(hold);
    assert_eq!(database.write_budget_metrics().regular_reserved, 0);
    assert!(tenant.transact(vec![insert("small")]).await.is_ok());
}

#[tokio::test]
async fn entered_write_reports_unknown_on_timeout_and_remains_atomic_after_reopen() {
    for options in configured_backends() {
        let directory = tempfile::tempdir().unwrap();
        let database = Arc::new(Database::open(options(directory.path())).await.unwrap());
        let (_, key) = database.provision_tenant("tenant".into()).await.unwrap();
        let (release, caller) = hold_writer(
            database.clone(),
            key.clone(),
            Some(EXPIRY),
            vec![insert("first"), insert("second")],
        )
        .await;
        assert!(matches!(
            caller.await.unwrap(),
            Err(Error::WriteOutcomeUnknown)
        ));
        release.send(()).unwrap();
        Arc::into_inner(database).unwrap().close().await.unwrap();

        let reopened = Database::open(options(directory.path())).await.unwrap();
        let tenant = reopened.authenticate(&key).await.unwrap();
        let records = tenant.list("notes".into(), None, 8).await.unwrap();
        assert_eq!(
            records
                .into_iter()
                .map(|record| record.id)
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
    }
}

#[cfg(feature = "native-storage")]
#[tokio::test]
async fn native_catalog_recovery_fences_cached_and_active_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let mut options = Options::new(directory.path());
    options.native_storage = true;
    let database = Database::open(options.clone()).await.unwrap();
    let (_, key) = database.provision_tenant("tenant".into()).await.unwrap();
    let active = database.authenticate(&key).await.unwrap();
    assert_eq!(database.route_cache.lock().unwrap().len(), 1);

    // The catalog engine sets the recovery latch before reporting an
    // ambiguous durable metadata mutation. Cached grants share that fence.
    database
        .catalog_recovery_required
        .as_ref()
        .unwrap()
        .store(true, Ordering::Release);
    assert!(matches!(
        database.authenticate(&key).await,
        Err(Error::ShardUnavailable)
    ));
    assert!(matches!(active.check_live(), Err(Error::ShardUnavailable)));
    assert!(matches!(
        active.transact(vec![insert("blocked")]).await,
        Err(Error::ShardUnavailable)
    ));
    drop(active);
    database.close().await.unwrap();

    let reopened = Database::open(options).await.unwrap();
    let active = reopened.authenticate(&key).await.unwrap();
    assert!(
        active
            .get("notes".into(), "blocked".into())
            .await
            .unwrap()
            .is_none()
    );
}

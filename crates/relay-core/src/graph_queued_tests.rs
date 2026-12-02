//! Deterministic execution-boundary checks, with the shard writer held by a test worker.
use super::*;
use crate::{Fact, ModelMutation, Node};

#[tokio::test]
async fn phase9_graph_rejects_a_revoked_waiting_write_and_commits_its_live_neighbor() {
    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let tmp = tempfile::tempdir().unwrap();
        let mut opts = Options::new(tmp.path().join("live"));
        opts.native_storage = native;
        let db = Arc::new(Database::open(opts).await.unwrap());
        let (_, owner_key) = db.provision_tenant("t".into()).await.unwrap();
        let owner = db.authenticate(&owner_key).await.unwrap();
        let revoked = db
            .issue_credential(
                "t".into(),
                DEFAULT_PARTITION.into(),
                Role::Writer,
                Some("graph".into()),
                600,
            )
            .await
            .unwrap();
        let lease = owner.lease().await.unwrap();
        let (began, active) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let hold = tokio::spawn({
            let db = db.clone();
            let key = owner_key.clone();
            async move {
                let t = db.authenticate(&key).await.unwrap();
                let lease = t.lease().await.unwrap();
                let bytes = lease.write_bytes.clone().try_acquire_owned().unwrap();
                lease
                    .writer
                    .call(
                        "t".into(),
                        WritePriority::Realtime,
                        bytes,
                        None,
                        move |_| {
                            began.send(()).unwrap();
                            blocked
                                .recv_timeout(Duration::from_secs(10))
                                .expect("test writer release");
                            Ok(())
                        },
                    )
                    .await
            }
        });
        active.await.unwrap();
        let submit = |key: String, id: &'static str| {
            let db = db.clone();
            tokio::spawn(async move {
                db.authenticate(&key)
                    .await
                    .unwrap()
                    .model_transact(
                        "graph".into(),
                        vec![ModelMutation::CreateNode(Node {
                            id: id.into(),
                            properties: serde_json::json!({}),
                            fact: Fact {
                                valid_from: 0,
                                valid_until: None,
                                evidence: "import".into(),
                                inferred: false,
                            },
                        })],
                        Some(id.into()),
                    )
                    .await
            })
        };
        let denied = submit(revoked.api_key, "revoked");
        let allowed = submit(owner_key.clone(), "live");
        tokio::time::timeout(Duration::from_secs(4), async {
            while lease.writer.metrics().realtime_depth != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both transactions should be waiting behind the held writer");
        db.revoke_credential(revoked.id).await.unwrap();
        release.send(()).unwrap();
        hold.await.unwrap().unwrap();
        assert!(matches!(denied.await.unwrap(), Err(Error::Unauthorized)));
        assert!(allowed.await.unwrap().unwrap().committed);
        assert!(
            owner
                .graph_node("graph".into(), "revoked".into())
                .await
                .unwrap()
                .is_none()
        );
        let page = owner
            .read_events(None, EventFilter::default(), 10)
            .await
            .unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].record_id, "live");
        // A fresh authorized write with the denied request's key must perform the mutation.
        assert!(
            submit(owner_key, "revoked")
                .await
                .unwrap()
                .unwrap()
                .committed
        );
        assert!(
            owner
                .graph_node("graph".into(), "revoked".into())
                .await
                .unwrap()
                .is_some()
        );
        drop(lease);
        drop(owner);
        Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
    }
}

#[tokio::test]
async fn phase9_graph_replay_rechecks_the_grant_after_waiting_for_a_reader() {
    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let tmp = tempfile::tempdir().unwrap();
        let mut options = Options::new(tmp.path());
        options.native_storage = native;
        options.readers_per_shard = 1;
        let db = Arc::new(Database::open(options).await.unwrap());
        let (_, key) = db.provision_tenant("private".into()).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        owner
            .model_transact(
                "graph".into(),
                vec![ModelMutation::CreateNode(Node {
                    id: "private-product".into(),
                    properties: serde_json::json!({}),
                    fact: Fact {
                        valid_from: 0,
                        valid_until: None,
                        evidence: "order".into(),
                        inferred: false,
                    },
                })],
                None,
            )
            .await
            .unwrap();
        let grant = db
            .issue_credential(
                "private".into(),
                DEFAULT_PARTITION.into(),
                Role::Reader,
                Some("graph".into()),
                600,
            )
            .await
            .unwrap();
        let lease = owner.lease().await.unwrap();
        let (began, active) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let held = tokio::spawn({
            let db = db.clone();
            async move {
                let owner = db.authenticate(&key).await.unwrap();
                let lease = owner.lease().await.unwrap();
                lease
                    .reader()
                    .call(move |_| {
                        began.send(()).unwrap();
                        blocked.recv_timeout(Duration::from_secs(10)).unwrap();
                        Ok(())
                    })
                    .await
            }
        });
        active.await.unwrap();
        let capacity = lease.reader().capacity();
        let start = |head: bool| {
            let db = db.clone();
            let key = grant.api_key.clone();
            tokio::spawn(async move {
                let reader = db.authenticate(&key).await.unwrap();
                if head {
                    reader.event_head().await.map(|_| ())
                } else {
                    reader
                        .read_events(
                            None,
                            EventFilter {
                                collection: Some("graph".into()),
                                ..Default::default()
                            },
                            5,
                        )
                        .await
                        .map(|_| ())
                }
            })
        };
        let replay = start(false);
        let head = start(true);
        tokio::time::timeout(Duration::from_secs(4), async {
            while lease.reader().capacity() != capacity - 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both reads must have reached the worker queue");
        db.revoke_credential(grant.id).await.unwrap();
        release.send(()).unwrap();
        held.await.unwrap().unwrap();
        for request in [head, replay] {
            assert!(matches!(request.await.unwrap(), Err(Error::Unauthorized)));
        }
        drop(lease);
        drop(owner);
        Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
    }
}

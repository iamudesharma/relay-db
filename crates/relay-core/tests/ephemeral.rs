use std::time::Duration;

use relay_core::{Database, Error, Options};
use serde_json::json;

#[tokio::test]
async fn ram_state_is_scoped_versioned_expiring_and_restart_local() {
    let dir = tempfile::tempdir().unwrap();
    let options = Options::new(dir.path());
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("one".into()).await.unwrap();
    let (_, other_key) = db.provision_tenant("two".into()).await.unwrap();
    let one = db.authenticate(&key).await.unwrap();
    let two = db.authenticate(&other_key).await.unwrap();
    let mut changes = one.subscribe_ephemeral().unwrap();
    let first = one
        .ephemeral_set("presence".into(), json!({"online": true}), 10_000, Some(""))
        .unwrap();
    assert!(two.ephemeral_get("presence").unwrap().is_none());
    assert!(matches!(
        one.ephemeral_set("presence".into(), json!(false), 10_000, Some("")),
        Err(Error::VersionConflict)
    ));
    let update = one
        .ephemeral_set("presence".into(), json!(false), 300, Some(&first.version))
        .unwrap();
    assert_ne!(first.version, update.version);
    let (key_name, received) = tokio::time::timeout(Duration::from_secs(2), changes.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(key_name, "presence");
    assert_eq!(received.version, update.version);
    assert_eq!(
        one.ephemeral_increment("counter".into(), 2, 10_000)
            .unwrap()
            .value,
        2
    );
    assert_eq!(
        one.ephemeral_increment("counter".into(), -1, 10_000)
            .unwrap()
            .value,
        1
    );
    assert!(
        one.read_events(None, Default::default(), 10)
            .await
            .unwrap()
            .events
            .is_empty()
    );
    tokio::time::sleep(Duration::from_millis(320)).await;
    assert!(one.ephemeral_get("presence").unwrap().is_none());
    db.close().await.unwrap();

    let db = Database::open(options).await.unwrap();
    assert!(
        db.authenticate(&key)
            .await
            .unwrap()
            .ephemeral_get("counter")
            .unwrap()
            .is_none()
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn lagged_ephemeral_subscriptions_signal_a_gap_and_entries_are_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(Options::new(dir.path())).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let mut watch = tenant.subscribe_ephemeral().unwrap();
    for index in 0..128 {
        tenant
            .ephemeral_set(format!("key{index}"), json!(index), 10_000, None)
            .unwrap();
    }
    assert!(matches!(
        tenant.ephemeral_set("extra".into(), json!(0), 10_000, None),
        Err(Error::Overloaded)
    ));
    assert!(matches!(watch.recv().await, Err(Error::EphemeralGap)));
    assert_eq!(tenant.ephemeral_get("key127").unwrap().unwrap().value, 127);
    db.close().await.unwrap();
}

#[tokio::test]
async fn skipped_text_deltas_are_recoverable_from_the_latest_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(Options::new(dir.path())).await.unwrap();
    let (_, key) = db.provision_tenant("tenant".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let mut watch = tenant.subscribe_ephemeral().unwrap();
    let part = tenant
        .ephemeral_append("partial".into(), "α", 10_000, "", 0)
        .unwrap();
    assert!(matches!(
        tenant.ephemeral_append("partial".into(), "β", 10_000, &part.version, 1),
        Err(Error::VersionConflict)
    ));
    let full = tenant
        .ephemeral_append("partial".into(), "β", 10_000, &part.version, 2)
        .unwrap();
    let received = tokio::time::timeout(Duration::from_secs(2), watch.recv())
        .await
        .unwrap()
        .unwrap()
        .1;
    assert_eq!(received.version, full.version);
    assert_eq!(received.value, "αβ");
    assert_eq!(
        tenant.ephemeral_get("partial").unwrap().unwrap().value,
        "αβ"
    );
    db.close().await.unwrap();
}

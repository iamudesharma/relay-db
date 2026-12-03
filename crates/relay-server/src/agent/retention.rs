use std::{sync::Arc, time::Duration};

use relay_core::Database;
use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior, interval_at},
};

const PERIOD: Duration = Duration::from_secs(30);
const BATCH_SIZE: u32 = 64;

pub(crate) async fn reap_memory(database: Arc<Database>, stop: watch::Receiver<bool>) {
    schedule(database, stop, PERIOD).await;
}

async fn schedule(database: Arc<Database>, mut stop: watch::Receiver<bool>, period: Duration) {
    if !database.supports_agent_memory_retention() {
        let _ = stop.changed().await;
        return;
    }

    let mut shards = database.shard_ids().collect::<Vec<_>>().into_iter().cycle();
    let mut ticks = interval_at(Instant::now() + period, period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = stop.changed() => return,
            _ = ticks.tick() => {
                let Some(shard) = shards.next() else {
                    continue;
                };
                // Do not block shutdown if a queued sweep loses its response.
                // Each transaction is bounded and storage admission still applies.
                tokio::select! {
                    _ = stop.changed() => return,
                    _ = database.sweep_expired_agent_memory(shard, BATCH_SIZE) => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use relay_core::{MemoryEntry, MemoryRequest, Options};
    use rusqlite::{Connection, OpenFlags};

    #[tokio::test]
    async fn scheduling_removes_expired_rows_and_stops_with_the_server() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(Options::new(root.path())).await.unwrap());
        let (shard, key) = db.provision_tenant("beta".into()).await.unwrap();
        db.authenticate(&key)
            .await
            .unwrap()
            .agent_memory(
                true,
                MemoryRequest::Insert {
                    collection: "notes".into(),
                    entries: vec![MemoryEntry {
                        id: "expired".into(),
                        text: r#"{"text":"expired entry","retention_until_ms":0}"#.into(),
                        tag: None,
                        embedding: vec![],
                    }],
                },
            )
            .await
            .unwrap();
        // The service SQL authorizer hides internal memory tables. Inspect
        // physical deletion directly through the disposable fixture's file.
        let shard_path = root.path().join(format!("shards/shard-{shard:06}/data.db"));
        let inspect =
            Connection::open_with_flags(shard_path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let count = || {
            inspect
                .query_row("SELECT count(*) FROM memory_entries", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap()
        };
        assert_eq!(count(), 1);
        let (trigger, stop) = watch::channel(false);
        let task = tokio::spawn(schedule(db.clone(), stop, Duration::from_millis(5)));
        tokio::time::timeout(Duration::from_secs(5), async {
            while count() != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        trigger.send(true).unwrap();
        task.await.unwrap();
        drop(inspect);
        Arc::into_inner(db)
            .unwrap_or_else(|| panic!("scheduler retained database"))
            .close()
            .await
            .unwrap();
    }
}

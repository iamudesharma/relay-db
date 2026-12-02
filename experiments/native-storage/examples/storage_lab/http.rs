//! Authenticated loopback transport using the same seeded records and storage options
//! as the embedded four-shard harness. The parent process owns the paced clients.
use std::{
    io::{self, BufRead, Write},
    sync::Arc,
    time::Instant,
};

use anyhow::{Result, bail, ensure};
use serde_json::{Value, json};

use crate::{phase83, runtime, sqlite_sync};

fn emit(value: Value) -> Result<()> {
    println!("{value}");
    io::stdout().flush()?;
    Ok(())
}

async fn expect(command: &'static str) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        io::stdin().lock().read_line(&mut line)?;
        ensure!(
            line.trim_end() == command,
            "expected benchmark control {command}"
        );
        Ok(())
    })
    .await?
}

pub(super) async fn serve(profile: &str) -> Result<()> {
    let (native, scenario) = match profile {
        "sqlite-production" => (false, "runtime83"),
        "sqlite-device" => (false, "runtime83-fullfsync"),
        "native-compact-events" => (true, "runtime83-global"),
        _ => bail!("unknown transport profile"),
    };
    sqlite_sync::install()?;
    let root = tempfile::tempdir()?;
    let db = Arc::new(runtime::open_engine(root.path(), 4, native, scenario).await?);
    let grants = runtime::seed(&db, 4, false, native).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(relay_server::serve(listener, db.clone(), 128, async {
        let _ = shutdown.await;
    }));
    // Fixture credentials travel only over this private parent pipe.
    emit(json!({"address":address, "grants":grants}))?;
    expect("start").await?;
    let time = Instant::now();
    let before = phase83::sample(&db, native, "before-http", time).await?;
    let sync = sqlite_sync::Snapshot::now();
    emit(json!({"before":before}))?;
    expect("end").await?;
    let sync = sqlite_sync::Snapshot::now().since(&sync);
    let after = phase83::sample(&db, native, "after-http", time).await?;
    emit(
        json!({"after":after,"write_queues_including_seed":db.write_queue_metrics(),"sqlite_vfs_sync":sync}),
    )?;
    expect("stop").await?;
    let _ = stop.send(());
    server.await??;
    Arc::into_inner(db)
        .ok_or_else(|| anyhow::anyhow!("server still owns the data root"))?
        .close()
        .await?;
    Ok(())
}

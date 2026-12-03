//! Small process for observing the exact bundled SQLite and Rust sync paths.
use std::{fs::OpenOptions, io::Write};

use anyhow::{Result, bail};
use rusqlite::Connection;

fn main() -> Result<()> {
    let mode = std::env::args().nth(1).unwrap_or_default();
    let root = tempfile::tempdir()?;
    let path = root.path().join("file");
    match mode.as_str() {
        "rust-all" | "rust-data" => {
            let mut file = OpenOptions::new().create_new(true).write(true).open(path)?;
            file.write_all(b"relaydb sync probe")?;
            if mode == "rust-all" {
                file.sync_all()?;
            } else {
                file.sync_data()?;
            }
        }
        "sqlite-production" | "sqlite-device" | "sqlite-normal" => {
            let db = Connection::open(path)?;
            db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")?;
            match mode.as_str() {
                "sqlite-device" => db.execute_batch(
                    "PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; PRAGMA checkpoint_fullfsync=ON;",
                )?,
                "sqlite-normal" => db.execute_batch("PRAGMA synchronous=NORMAL;")?,
                _ => db.execute_batch("PRAGMA synchronous=FULL;")?,
            }
            let synchronous: i64 = db.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
            let fullfsync: i64 = db.query_row("PRAGMA fullfsync", [], |row| row.get(0))?;
            let checkpoint_fullfsync: i64 =
                db.query_row("PRAGMA checkpoint_fullfsync", [], |row| row.get(0))?;
            db.execute_batch(
                "CREATE TABLE records(id INTEGER PRIMARY KEY);
                 INSERT INTO records VALUES (1);
                 INSERT INTO records VALUES (2);
                 PRAGMA wal_checkpoint(TRUNCATE);",
            )?;
            println!(
                "{}",
                serde_json::json!({
                    "sqlite_version": rusqlite::version(),
                    "synchronous": synchronous,
                    "fullfsync": fullfsync,
                    "checkpoint_fullfsync": checkpoint_fullfsync
                })
            );
        }
        _ => bail!(
            "expected rust-all, rust-data, sqlite-production, sqlite-device, or sqlite-normal"
        ),
    }
    Ok(())
}

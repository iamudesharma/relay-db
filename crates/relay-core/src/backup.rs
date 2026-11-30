use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};

use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, StepResult},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{Error, Result, ShardId, catalog::shard_path, database::lock_data_dir};

pub(crate) const MANIFEST: &str = "backup-manifest.json";
pub(crate) const INCOMPLETE: &str = ".relaydb-incomplete";
const MAX_MANIFEST_BYTES: u64 = 32 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: u32,
    catalog: String,
    shards: Vec<ShardSnapshot>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ShardSnapshot {
    id: ShardId,
    sha256: String,
}

pub(crate) fn snapshot(root: &Path, destination: &Path, ids: &[ShardId]) -> Result<()> {
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty());
    if parent
        .unwrap_or(Path::new("."))
        .canonicalize()?
        .starts_with(root)
    {
        return Err(Error::Invalid(
            "backup destination must be outside the data directory",
        ));
    }

    let _lock = reserve_destination(destination)?;
    let catalog = snapshot_file(&root.join("catalog.db"), &destination.join("catalog.db"))?;
    let mut shards = Vec::with_capacity(ids.len());
    for &id in ids {
        let sha256 = snapshot_file(&shard_path(root, id), &shard_path(destination, id))?;
        shards.push(ShardSnapshot { id, sha256 });
    }
    let manifest = Manifest {
        format: 1,
        catalog,
        shards,
    };
    verify_layout(destination, &manifest)?;
    let mut file = File::create_new(destination.join(MANIFEST))?;
    serde_json::to_writer_pretty(&mut file, &manifest)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    complete_destination(destination, ids.iter().copied())
}

pub(crate) fn restore(source: &Path, destination: &Path) -> Result<()> {
    if source.join(INCOMPLETE).try_exists()? {
        return Err(Error::Layout("backup creation was interrupted".into()));
    }
    let mut serialized = Vec::new();
    File::open(source.join(MANIFEST))?
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut serialized)?;
    if serialized.len() as u64 > MAX_MANIFEST_BYTES {
        return Err(Error::Layout(
            "backup manifest exceeds the size limit".into(),
        ));
    }
    let manifest: Manifest = serde_json::from_slice(&serialized)?;
    if manifest.format != 1
        || manifest.shards.is_empty()
        || manifest.shards.len() > 64
        || manifest
            .shards
            .iter()
            .map(|entry| entry.id)
            .ne(1..=manifest.shards.len() as u32)
    {
        return Err(Error::Layout(
            "unsupported backup format or shard inventory".into(),
        ));
    }

    let _lock = reserve_destination(destination)?;
    copy_verified(
        &source.join("catalog.db"),
        &destination.join("catalog.db"),
        &manifest.catalog,
    )?;
    for entry in &manifest.shards {
        copy_verified(
            &shard_path(source, entry.id),
            &shard_path(destination, entry.id),
            &entry.sha256,
        )?;
    }
    verify_layout(destination, &manifest)?;
    let catalog = Connection::open(destination.join("catalog.db"))?;
    let version: u32 = catalog.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if version >= 3 {
        catalog.execute_batch(
            "PRAGMA synchronous = FULL; UPDATE signing_key SET key=randomblob(32);",
        )?;
    }
    drop(catalog);
    for entry in &manifest.shards {
        let shard = Connection::open(shard_path(destination, entry.id))?;
        let version: u32 = shard.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version >= 3 {
            shard.execute_batch("PRAGMA synchronous = FULL;
                                 UPDATE shard_identity SET generation = lower(hex(randomblob(16)));")?;
        }
    }
    complete_destination(destination, manifest.shards.iter().map(|entry| entry.id))
}

fn reserve_destination(destination: &Path) -> Result<File> {
    let mut directory = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory.create(destination)?;
    let lock = lock_data_dir(destination)?;
    if destination.join("catalog.db").try_exists()? || destination.join("shards").try_exists()? {
        return Err(Error::Layout(
            "destination was initialized concurrently".into(),
        ));
    }
    File::create_new(destination.join(INCOMPLETE))?.sync_all()?;
    sync_directory(destination)?;
    if let Some(parent) = destination.parent() {
        sync_directory(if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        })?;
    }
    Ok(lock)
}

fn complete_destination(
    destination: &Path,
    shards: impl IntoIterator<Item = ShardId>,
) -> Result<()> {
    for id in shards {
        let path = shard_path(destination, id);
        sync_directory(path.parent().expect("shard file has a parent"))?;
    }
    sync_directory(&destination.join("shards"))?;
    sync_directory(destination)?;
    fs::remove_file(destination.join(INCOMPLETE))?;
    sync_directory(destination)?;
    Ok(())
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
fn sync_directory(_: &Path) -> Result<()> {
    Ok(())
}

fn snapshot_file(source: &Path, destination: &Path) -> Result<String> {
    fs::create_dir_all(destination.parent().expect("backup file has a parent"))?;
    let source = Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut target = Connection::open(destination)?;
    if !matches!(
        Backup::new(&source, &mut target)?.step(-1)?,
        StepResult::Done
    ) {
        return Err(Error::Layout(
            "SQLite could not finish snapshotting the source".into(),
        ));
    }
    // Archive each snapshot as a standalone SQLite file.
    let mode: String = target.query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))?;
    if mode != "delete" {
        return Err(Error::Layout(
            "backup snapshot did not enter DELETE journal mode".into(),
        ));
    }
    drop(target);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(destination)?;
    file.sync_all()?;
    digest(file)
}

fn copy_verified(source: &Path, destination: &Path, expected: &str) -> Result<()> {
    if !source.symlink_metadata()?.file_type().is_file()
        || source.with_extension("db-wal").try_exists()?
        || source.with_extension("db-journal").try_exists()?
    {
        return Err(Error::Layout(
            "backup contains a non-standalone database file".into(),
        ));
    }
    fs::create_dir_all(destination.parent().expect("restore file has a parent"))?;
    let mut target = File::create_new(destination)?;
    io::copy(&mut File::open(source)?, &mut target)?;
    target.sync_all()?;
    if digest(File::open(destination)?)? != expected {
        return Err(Error::Layout(format!(
            "backup checksum mismatch for {}",
            source.display()
        )));
    }
    Ok(())
}

fn digest(mut file: File) -> Result<String> {
    let mut hash = Sha256::new();
    io::copy(&mut file, &mut hash)?;
    Ok(hex::encode(hash.finalize()))
}

fn verify_layout(root: &Path, manifest: &Manifest) -> Result<()> {
    let catalog = verified_db(&root.join("catalog.db"), 0x52444341)?;
    let mut statement = catalog.prepare("PRAGMA foreign_key_check")?;
    if statement.exists([])? {
        return Err(Error::Layout(
            "backup contains invalid catalog references".into(),
        ));
    }
    let mut statement = catalog.prepare("SELECT id FROM shards ORDER BY id")?;
    let ids = statement
        .query_map([], |row| row.get::<_, ShardId>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if ids
        .into_iter()
        .ne(manifest.shards.iter().map(|entry| entry.id))
    {
        return Err(Error::Layout(
            "backup shard inventory disagrees with the catalog".into(),
        ));
    }

    for entry in &manifest.shards {
        let shard = verified_db(&shard_path(root, entry.id), 0x52445348)?;
        let actual: ShardId =
            shard.query_row("SELECT id FROM shard_identity", [], |row| row.get(0))?;
        if actual != entry.id {
            return Err(Error::Layout(format!(
                "backup contains the wrong shard for {}",
                entry.id
            )));
        }
    }
    Ok(())
}

fn verified_db(path: &Path, application_id: u32) -> Result<Connection> {
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    connection.execute_batch("PRAGMA trusted_schema = OFF;")?;
    let stored_id: u32 = connection.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let version: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let integrity: String =
        connection.pragma_query_value(None, "integrity_check", |row| row.get(0))?;
    if stored_id != application_id
        || !(2..=9).contains(&version)
        || (application_id == 0x52444341 && version > 4)
        || integrity != "ok"
    {
        return Err(Error::Layout(format!(
            "backup integrity check failed for {}",
            path.display()
        )));
    }
    Ok(connection)
}

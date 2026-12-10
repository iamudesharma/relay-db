use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

#[cfg(feature = "sqlite-backend")]
use std::fs::OpenOptions;

#[cfg(feature = "sqlite-backend")]
use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, StepResult},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[cfg(feature = "native-storage")]
use crate::{
    database::{NATIVE_LAYOUT, native_shard_path},
    native_adapter::RestoredCursorIdentity,
};

use crate::{
    Error, Result, ShardId,
    catalog::{Catalog, shard_path},
    database::lock_data_dir,
};

pub(crate) const MANIFEST: &str = "backup-manifest.json";
pub(crate) const INCOMPLETE: &str = ".relaydb-incomplete";
const MAX_MANIFEST_BYTES: u64 = 32 * 1024;
const SQLITE_CATALOG_ARCHIVE: &str = "catalog.db";
#[cfg(feature = "native-storage")]
const NATIVE_CATALOG_ARCHIVE: &str = "catalog.archive";

/// Publication state of an archive directory. Restore independently verifies integrity.
pub fn backup_is_published(directory: &Path) -> Result<bool> {
    match fs::symlink_metadata(directory.join(INCOMPLETE)) {
        Ok(_) => return Ok(false),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let manifest = fs::symlink_metadata(directory.join(MANIFEST));
    match manifest {
        Ok(metadata) => Ok(metadata.is_file()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: u32,
    catalog: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_catalog: Option<NativeArchive>,
    shards: Vec<ShardSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    durability: Option<serde_json::Value>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ShardSnapshot {
    id: ShardId,
    sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native: Option<NativeSnapshot>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NativeSnapshot {
    generation: String,
    source_sequence: u64,
    records: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NativeArchive {
    source_sequence: u64,
    records: u64,
}

impl Manifest {
    fn native_shards(&self) -> bool {
        self.format >= 2
    }

    fn verify_inventory(&self, ids: Vec<ShardId>) -> Result<()> {
        if ids.into_iter().ne(self.shards.iter().map(|entry| entry.id)) {
            return Err(Error::Layout(
                "backup shard inventory disagrees with the catalog".into(),
            ));
        }
        Ok(())
    }
}

pub(crate) fn snapshot(
    catalog: &Catalog,
    root: &Path,
    destination: &Path,
    ids: &[ShardId],
    native: bool,
    #[cfg(feature = "native-storage")] budget: Option<
        std::sync::Arc<relay_storage_native::MemoryBudget>,
    >,
    #[cfg(feature = "native-shared-wal")] domains: Option<&crate::native_durability::Domains>,
) -> Result<()> {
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

    #[cfg(feature = "native-shared-wal")]
    let durability = domains
        .map(|domains| {
            domains.verify_healthy()?;
            Ok::<_, Error>(serde_json::to_value(&domains.layout)?)
        })
        .transpose()?;
    #[cfg(not(feature = "native-shared-wal"))]
    let durability = None;
    let _lock = reserve_destination(destination)?;
    let (catalog_hash, native_catalog) = if catalog.is_native() {
        #[cfg(feature = "native-storage")]
        {
            catalog.validate_native()?;
            let archive = destination.join(NATIVE_CATALOG_ARCHIVE);
            let info = catalog.backup_native(&archive)?;
            (
                digest(File::open(&archive)?)?,
                Some(NativeArchive {
                    source_sequence: info.source_sequence,
                    records: info.records,
                }),
            )
        }
        #[cfg(not(feature = "native-storage"))]
        return Err(Error::Invalid("native storage was not compiled in"));
    } else {
        (
            snapshot_sqlite_file(
                &root.join(SQLITE_CATALOG_ARCHIVE),
                &destination.join(SQLITE_CATALOG_ARCHIVE),
            )?,
            None,
        )
    };
    let mut shards = Vec::with_capacity(ids.len());
    for &id in ids {
        if native {
            #[cfg(feature = "native-storage")]
            {
                #[cfg(feature = "native-shared-wal")]
                let shared = domains
                    .map(|domains| domains.shard(id, false))
                    .transpose()?;
                #[cfg(not(feature = "native-shared-wal"))]
                let shared = None;
                let shard = if let Some(shard) = shared {
                    shard
                } else {
                    let live = native_shard_path(root, id);
                    if !live.is_file() {
                        return Err(Error::Layout("cataloged native shard is missing".into()));
                    }
                    // Only a scan cursor and one archive page of rows are active here.
                    let config = relay_storage_native::Config {
                        cache_pages: 16,
                        memory_budget: budget.clone(),
                        ..Default::default()
                    };
                    crate::NativeShard::open_with_config(&live, id, config)?
                };
                let archive = shard_path(destination, id).with_file_name("shard.archive");
                fs::create_dir_all(archive.parent().expect("archive parent"))?;
                let info = shard.engine().backup_to(&archive).map_err(native_error)?;
                #[cfg(test)]
                tests::interrupt("backup-shard");
                shards.push(ShardSnapshot {
                    id,
                    sha256: digest(File::open(&archive)?)?,
                    native: Some(NativeSnapshot {
                        generation: shard
                            .generation()?
                            .ok_or(Error::Layout("native generation missing".into()))?,
                        source_sequence: info.source_sequence,
                        records: info.records,
                    }),
                });
            }
            #[cfg(not(feature = "native-storage"))]
            return Err(Error::Invalid("native storage was not compiled in"));
        } else {
            let sha256 = snapshot_sqlite_file(&shard_path(root, id), &shard_path(destination, id))?;
            shards.push(ShardSnapshot {
                id,
                sha256,
                native: None,
            });
        }
    }
    let manifest = Manifest {
        format: if native_catalog.is_some() {
            4
        } else if durability.is_some() {
            3
        } else if native {
            2
        } else {
            1
        },
        catalog: catalog_hash,
        native_catalog,
        shards,
        durability,
    };
    if manifest.native_catalog.is_some() {
        manifest.verify_inventory(catalog.shard_ids()?)?;
    } else {
        verify_sqlite_catalog(destination, &manifest)?;
    }
    verify_sqlite_shards(destination, &manifest)?;
    let mut file = File::create_new(destination.join(MANIFEST))?;
    serde_json::to_writer_pretty(&mut file, &manifest)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    #[cfg(all(test, feature = "native-storage"))]
    tests::interrupt("backup-before-publish");
    complete_destination(destination, ids.iter().copied())
}

fn read_manifest(source: &Path) -> Result<Manifest> {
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
    if !(1..=4).contains(&manifest.format)
        || (manifest.format == 4) != manifest.native_catalog.is_some()
        || (manifest.format == 3 && manifest.durability.is_none())
        || (manifest.format < 3 && manifest.durability.is_some())
        || manifest
            .shards
            .iter()
            .any(|entry| manifest.native_shards() != entry.native.is_some())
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

    Ok(manifest)
}

#[cfg(all(feature = "native-storage", feature = "sqlite-backend"))]
#[path = "layout_migration.rs"]
mod layout_migration;

pub(crate) fn restore(source: &Path, destination: &Path) -> Result<()> {
    let manifest = read_manifest(source)?;
    if manifest.native_shards() && !cfg!(feature = "native-storage") {
        return Err(Error::Invalid("native storage was not compiled in"));
    }
    if manifest.native_catalog.is_none() && !cfg!(feature = "sqlite-backend") {
        return Err(Error::Invalid(
            "this archive requires a build with SQLite compatibility",
        ));
    }
    if manifest.durability.is_some() && !cfg!(feature = "native-shared-wal") {
        return Err(Error::Invalid(
            "shared native durability was not compiled in",
        ));
    }
    #[cfg(feature = "native-shared-wal")]
    let layout = shared_layout(&manifest)?;
    let _lock = reserve_destination(destination)?;
    if manifest.native_catalog.is_some() {
        #[cfg(feature = "native-storage")]
        {
            restore_native_catalog(source, destination, &manifest)?;
            let catalog = Catalog::open(destination, true)?;
            catalog.validate_native()?;
            manifest.verify_inventory(catalog.shard_ids()?)?;
            catalog.rotate_signing_key()?;
        }
    } else {
        copy_verified(
            &source.join(SQLITE_CATALOG_ARCHIVE),
            &destination.join(SQLITE_CATALOG_ARCHIVE),
            &manifest.catalog,
        )?;
        verify_sqlite_catalog(destination, &manifest)?;
        #[cfg(feature = "sqlite-backend")]
        reset_legacy_signing_key(destination)?;
    }
    #[cfg(feature = "native-storage")]
    let native_config = crate::Options::new(destination).native_config;
    #[cfg(feature = "native-shared-wal")]
    let mut domains = layout
        .map(|layout| {
            crate::native_durability::Domains::open(
                destination,
                layout,
                &relay_storage_native::Config {
                    cache_pages: 16,
                    dirty_cache_pages: 0,
                    ..native_config.clone()
                },
                crate::native_durability::default_domain_config(),
                &[],
            )
        })
        .transpose()?;
    for entry in &manifest.shards {
        #[cfg(feature = "native-storage")]
        if let Some(meta) = &entry.native {
            restore_native_shard(
                source,
                destination,
                entry,
                meta,
                &native_config,
                RestoredCursorIdentity::Rotate,
                #[cfg(feature = "native-shared-wal")]
                domains.as_mut(),
            )?;
            continue;
        }
        copy_verified(
            &shard_path(source, entry.id),
            &shard_path(destination, entry.id),
            &entry.sha256,
        )?;
    }
    verify_sqlite_shards(destination, &manifest)?;
    #[cfg(feature = "native-storage")]
    if manifest.native_shards() && manifest.durability.is_none() {
        write_native_marker(destination)?;
    }
    #[cfg(feature = "native-shared-wal")]
    if let Some(domains) = domains {
        domains.layout.write(destination)?;
        drop(domains);
    }
    #[cfg(feature = "sqlite-backend")]
    for entry in manifest
        .shards
        .iter()
        .filter(|entry| entry.native.is_none())
    {
        let shard = Connection::open(shard_path(destination, entry.id))?;
        let version: u32 = shard.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version >= 3 {
            shard.execute_batch("PRAGMA synchronous = FULL;
                                 UPDATE shard_identity SET generation = lower(hex(randomblob(16)));")?;
        }
    }
    #[cfg(all(test, feature = "native-storage"))]
    tests::interrupt("restore-before-publish");
    complete_destination(destination, manifest.shards.iter().map(|entry| entry.id))
}

#[cfg(feature = "native-storage")]
fn restore_native_catalog(source: &Path, destination: &Path, manifest: &Manifest) -> Result<()> {
    let meta = manifest
        .native_catalog
        .as_ref()
        .ok_or(Error::Invalid("missing native catalog archive metadata"))?;
    let staged = destination.join(NATIVE_CATALOG_ARCHIVE);
    copy_verified(
        &source.join(NATIVE_CATALOG_ARCHIVE),
        &staged,
        &manifest.catalog,
    )?;
    let info = Catalog::restore_native(&staged, destination)?;
    if (info.source_sequence, info.records) != (meta.source_sequence, meta.records) {
        return Err(Error::Layout(
            "native catalog archive frontier or record count mismatch".into(),
        ));
    }
    fs::remove_file(staged)?;
    Ok(())
}

#[cfg(feature = "native-storage")]
fn restore_native_shard(
    source: &Path,
    destination: &Path,
    entry: &ShardSnapshot,
    meta: &NativeSnapshot,
    config: &relay_storage_native::Config,
    identity: RestoredCursorIdentity,
    #[cfg(feature = "native-shared-wal")] domains: Option<&mut crate::native_durability::Domains>,
) -> Result<()> {
    let staged = shard_path(destination, entry.id).with_file_name("shard.archive");
    copy_verified(
        &shard_path(source, entry.id).with_file_name("shard.archive"),
        &staged,
        &entry.sha256,
    )?;
    #[cfg(feature = "native-shared-wal")]
    let shared_info = domains
        .map(|domains| domains.restore(entry.id, &staged, &meta.generation, identity))
        .transpose()?;
    #[cfg(not(feature = "native-shared-wal"))]
    let shared_info = None;
    let info = if let Some(info) = shared_info {
        info
    } else {
        let path = native_shard_path(destination, entry.id);
        let info =
            relay_storage_native::Engine::restore_new_with_config(&staged, &path, config.clone())
                .map_err(native_error)?;
        crate::NativeShard::finish_restore(
            &path,
            entry.id,
            &meta.generation,
            config.clone(),
            identity,
        )?;
        info
    };
    if (info.source_sequence, info.records) != (meta.source_sequence, meta.records) {
        return Err(Error::Layout(
            "native archive frontier or record count mismatch".into(),
        ));
    }
    #[cfg(test)]
    tests::interrupt("restore-shard");
    fs::remove_file(staged)?;
    Ok(())
}

#[cfg(feature = "native-storage")]
fn write_native_marker(root: &Path) -> Result<()> {
    let mut marker = File::create_new(root.join("native-layout"))?;
    marker.write_all(NATIVE_LAYOUT)?;
    marker.sync_all()?;
    Ok(())
}

#[cfg(feature = "native-shared-wal")]
fn shared_layout(manifest: &Manifest) -> Result<Option<crate::native_durability::Layout>> {
    let Some(durability) = &manifest.durability else {
        return Ok(None);
    };
    let layout: crate::native_durability::Layout = serde_json::from_value(durability.clone())?;
    layout.groups()?;
    if layout.shard_count as usize != manifest.shards.len() {
        return Err(Error::Layout("backup durability inventory mismatch".into()));
    }
    Ok(Some(layout))
}

#[cfg(feature = "sqlite-backend")]
fn reset_legacy_signing_key(root: &Path) -> Result<()> {
    let catalog = Connection::open(root.join(SQLITE_CATALOG_ARCHIVE))?;
    let version: u32 = catalog.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if version >= 3 {
        catalog.execute_batch(
            "PRAGMA synchronous = FULL; UPDATE signing_key SET key=randomblob(32);",
        )?;
    }
    Ok(())
}

/// Preserve an interrupted destination intact and free its original path for a retry.
pub(crate) fn quarantine_incomplete(destination: &Path) -> Result<PathBuf> {
    if !destination.symlink_metadata()?.file_type().is_dir()
        || !destination
            .join(INCOMPLETE)
            .symlink_metadata()?
            .file_type()
            .is_file()
    {
        return Err(Error::Layout(
            "expected an interrupted backup or restore".into(),
        ));
    }
    let _lock = lock_data_dir(destination)?;
    if !destination.join(INCOMPLETE).try_exists()? {
        return Err(Error::Layout("backup or restore has completed".into()));
    }
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut token = [0; 16];
    getrandom::fill(&mut token).map_err(|_| Error::Random)?;
    let quarantine = parent.join(format!(".relaydb-interrupted-{}", hex::encode(token)));
    fs::create_dir(&quarantine)?;
    let preserved = quarantine.join("interrupted");
    fs::rename(destination, &preserved)?;
    sync_directory(&quarantine)?;
    sync_directory(parent)?;
    Ok(preserved)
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
    if destination.join(SQLITE_CATALOG_ARCHIVE).try_exists()?
        || destination.join("shards").try_exists()?
    {
        return Err(Error::Layout(
            "destination was initialized concurrently".into(),
        ));
    }
    #[cfg(feature = "native-storage")]
    if destination
        .join(crate::catalog::CATALOG_NATIVE_FILE)
        .try_exists()?
    {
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

#[cfg(feature = "sqlite-backend")]
fn snapshot_sqlite_file(source: &Path, destination: &Path) -> Result<String> {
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

#[cfg(not(feature = "sqlite-backend"))]
fn snapshot_sqlite_file(_: &Path, _: &Path) -> Result<String> {
    Err(Error::Invalid("SQLite compatibility was not compiled in"))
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

#[cfg(feature = "sqlite-backend")]
fn verify_sqlite_catalog(root: &Path, manifest: &Manifest) -> Result<()> {
    let catalog = verified_db(
        &root.join(SQLITE_CATALOG_ARCHIVE),
        crate::catalog::APPLICATION_ID,
    )?;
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
    manifest.verify_inventory(ids)
}

#[cfg(not(feature = "sqlite-backend"))]
fn verify_sqlite_catalog(_: &Path, _: &Manifest) -> Result<()> {
    Err(Error::Invalid("SQLite compatibility was not compiled in"))
}

#[cfg(feature = "sqlite-backend")]
fn verify_sqlite_shards(root: &Path, manifest: &Manifest) -> Result<()> {
    for entry in manifest
        .shards
        .iter()
        .filter(|entry| entry.native.is_none())
    {
        let shard = verified_db(
            &shard_path(root, entry.id),
            crate::sqlite::SHARD_APPLICATION_ID,
        )?;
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

#[cfg(not(feature = "sqlite-backend"))]
fn verify_sqlite_shards(_: &Path, manifest: &Manifest) -> Result<()> {
    if !manifest.native_shards() {
        return Err(Error::Invalid("SQLite compatibility was not compiled in"));
    }
    Ok(())
}

#[cfg(feature = "sqlite-backend")]
fn verified_db(path: &Path, application_id: u32) -> Result<Connection> {
    let max_version = match application_id {
        crate::catalog::APPLICATION_ID => crate::catalog::SCHEMA_VERSION,
        crate::sqlite::SHARD_APPLICATION_ID => crate::sqlite::SHARD_SCHEMA_VERSION,
        _ => return Err(Error::Invalid("unknown backup application ID")),
    };
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    connection.execute_batch("PRAGMA trusted_schema = OFF;")?;
    let stored_id: u32 = connection.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let version: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let integrity: String =
        connection.pragma_query_value(None, "integrity_check", |row| row.get(0))?;
    if stored_id != application_id || !(2..=max_version).contains(&version) || integrity != "ok" {
        return Err(Error::Layout(format!(
            "backup integrity check failed for {}",
            path.display()
        )));
    }
    Ok(connection)
}

#[cfg(feature = "native-storage")]
fn native_error(error: relay_storage_native::Error) -> Error {
    match error {
        relay_storage_native::Error::Io(error) => Error::Io(error),
        error => Error::Layout(error.to_string()),
    }
}

#[cfg(all(test, feature = "native-storage"))]
mod tests {
    use super::*;
    use crate::{Database, Options};
    const STAGE: &str = "RELAY_TEST_CATALOG_BACKUP_STAGE";
    const DIRECTORY: &str = "RELAY_TEST_CATALOG_BACKUP_ROOT";
    pub(super) fn interrupt(stage: &str) {
        if std::env::var(STAGE).as_deref() == Ok(stage) {
            std::process::exit(73);
        }
    }

    #[cfg(feature = "sqlite-backend")]
    #[tokio::test]
    async fn legacy_native_archive_converts_to_a_fresh_native_catalog() {
        use crate::{DEFAULT_PARTITION, Document, Mutation, Role};

        if let Some(directory) = std::env::var_os(DIRECTORY) {
            let root = Path::new(&directory);
            let mut options = Options::new(root.join("converted"));
            options.native_storage = true;
            Database::convert_storage_backup(root.join("backup"), options)
                .await
                .unwrap();
            panic!("expected legacy catalog conversion failpoint");
        }
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let archive = root.join("backup");
        let mut options = Options::new(root.join("source"));
        options.native_storage = true;
        options.initial_shards = 2;
        #[cfg(feature = "native-shared-wal")]
        {
            options.native_durability = crate::NativeDurability::Global;
        }
        let source = Database::open(options.clone()).await.unwrap();
        let (_, key) = source.provision_tenant("legacy".into()).await.unwrap();
        let (_, purge_key) = source.provision_tenant("purge_me".into()).await.unwrap();
        let revoked = source
            .issue_credential(
                "legacy".into(),
                DEFAULT_PARTITION.into(),
                Role::Reader,
                None,
                3600,
            )
            .await
            .unwrap();
        source.revoke_credential(revoked.id).await.unwrap();
        let tenant = source.authenticate(&key).await.unwrap();
        let mutations = vec![Mutation::Insert {
            collection: "notes".into(),
            document: Document {
                id: "document".into(),
                body: serde_json::json!({"name": "legacy archive"}),
            },
        }];
        tenant
            .transact_idempotent("receipt".into(), mutations.clone())
            .await
            .unwrap();
        source
            .authenticate(&purge_key)
            .await
            .unwrap()
            .transact(mutations.clone())
            .await
            .unwrap();
        let events = tenant
            .read_events(None, Default::default(), 5)
            .await
            .unwrap();
        let (ack, resume) = tenant
            .acknowledge(
                "consumer".into(),
                "filter".into(),
                events.cursor.clone(),
                Default::default(),
            )
            .await
            .unwrap();
        let signing_key = source.token_signing_key().await.unwrap();
        source.backup(archive.clone()).await.unwrap();

        // Build a legacy manifest from the same verified shard archives and the
        // SQLite representation of their catalog. The old format used no catalog
        // metadata besides the SHA-256 of its standalone SQLite file.
        let stage = root.join("stage");
        let sqlite = root.join("sqlite-catalog");
        fs::create_dir(&stage).unwrap();
        fs::create_dir(&sqlite).unwrap();
        let mut manifest = read_manifest(&archive).unwrap();
        restore_native_catalog(&archive, &stage, &manifest).unwrap();
        let native = Catalog::open(&stage, true).unwrap();
        let mut catalog = Catalog::open(&sqlite, false).unwrap();
        native.transfer_to(&mut catalog).unwrap();
        catalog.begin_purge("purge_me").unwrap();
        drop(catalog);
        manifest.catalog = snapshot_sqlite_file(
            &sqlite.join(SQLITE_CATALOG_ARCHIVE),
            &archive.join(SQLITE_CATALOG_ARCHIVE),
        )
        .unwrap();
        manifest.format = if manifest.durability.is_some() { 3 } else { 2 };
        manifest.native_catalog = None;
        fs::remove_file(archive.join(NATIVE_CATALOG_ARCHIVE)).unwrap();
        fs::write(
            archive.join(MANIFEST),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        let archive_hash = digest(File::open(archive.join(MANIFEST)).unwrap()).unwrap();

        options.data_dir = root.join("legacy-restored");
        Database::restore_backup(archive.clone(), options.data_dir.clone())
            .await
            .unwrap();
        assert!(options.data_dir.join(SQLITE_CATALOG_ARCHIVE).is_file());
        assert!(Database::open(options.clone()).await.is_err());

        options.data_dir = root.join("converted");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "backup::tests::legacy_native_archive_converts_to_a_fresh_native_catalog",
            ])
            .env(DIRECTORY, root)
            .env(STAGE, "convert-shard")
            .output()
            .unwrap();
        assert_eq!(
            status.status.code(),
            Some(73),
            "{}",
            String::from_utf8_lossy(&status.stderr)
        );
        assert!(matches!(
            Database::open(options.clone()).await,
            Err(Error::Layout(_))
        ));
        let preserved = Database::quarantine_interrupted_backup(options.data_dir.clone())
            .await
            .unwrap();
        assert!(preserved.join(INCOMPLETE).is_file());
        let mut conversion = Options::new(&options.data_dir);
        conversion.native_storage = true;
        Database::convert_storage_backup(archive.clone(), conversion)
            .await
            .unwrap();
        assert_eq!(
            digest(File::open(archive.join(MANIFEST)).unwrap()).unwrap(),
            archive_hash
        );
        assert!(!options.data_dir.join(SQLITE_CATALOG_ARCHIVE).exists());
        assert!(
            options
                .data_dir
                .join(crate::catalog::CATALOG_NATIVE_FILE)
                .is_file()
        );
        let restored = Database::open(options).await.unwrap();
        assert_eq!(restored.token_signing_key().await.unwrap(), signing_key);
        assert!(matches!(
            restored.authenticate(&purge_key).await,
            Err(Error::Unauthorized)
        ));
        let (_, recreated) = restored.provision_tenant("purge_me".into()).await.unwrap();
        assert!(
            restored
                .authenticate(&recreated)
                .await
                .unwrap()
                .get("notes".into(), "document".into())
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            restored.authenticate(&revoked.api_key).await,
            Err(Error::Unauthorized)
        ));
        let tenant = restored.authenticate(&key).await.unwrap();
        assert_eq!(
            tenant
                .get("notes".into(), "document".into())
                .await
                .unwrap()
                .unwrap()
                .body["name"],
            "legacy archive"
        );
        assert!(
            tenant
                .transact_idempotent("receipt".into(), mutations)
                .await
                .unwrap()
                .committed
        );
        let replay = tenant
            .read_events(None, Default::default(), 5)
            .await
            .unwrap();
        assert_eq!(replay.events, events.events);
        assert_eq!(replay.cursor, events.cursor);
        assert_eq!(
            tenant
                .subscription_checkpoint("consumer".into(), "filter".into())
                .await
                .unwrap(),
            Some(ack),
        );
        tenant
            .consume_resume("consumer".into(), "filter".into(), resume.clone())
            .await
            .unwrap();
        assert!(matches!(
            tenant
                .consume_resume("consumer".into(), "filter".into(), resume)
                .await,
            Err(Error::Unauthorized)
        ));
        assert!(
            tenant
                .read_events(Some(events.cursor), Default::default(), 5)
                .await
                .unwrap()
                .events
                .is_empty()
        );
        restored.close().await.unwrap();
    }

    #[tokio::test]
    async fn native_catalog_archive_rejects_catalog_and_manifest_corruption() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let archive = root.join("backup");
        let mut options = Options::new(root.join("source"));
        options.native_storage = true;
        let source = Database::open(options.clone()).await.unwrap();
        source.provision_tenant("test".into()).await.unwrap();
        source.backup(archive.clone()).await.unwrap();
        let mut manifest = read_manifest(&archive).unwrap();
        let native_archive = archive.join(NATIVE_CATALOG_ARCHIVE);
        assert!(native_archive.is_file());
        assert!(!archive.join(SQLITE_CATALOG_ARCHIVE).exists());

        let meta = manifest.native_catalog.as_mut().unwrap();
        meta.records += 1;
        fs::write(
            archive.join(MANIFEST),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        options.data_dir = root.join("wrong_count");
        let error = Database::restore_backup(archive.clone(), options.data_dir.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::Layout(reason) if reason.contains("catalog archive frontier"))
        );
        assert!(Database::open(options.clone()).await.is_err());

        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(native_archive)
            .unwrap();
        file.write_all(b"tampered").unwrap();
        drop(file);
        options.data_dir = root.join("wrong_digest");
        let error = Database::restore_backup(archive, options.data_dir.clone())
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Layout(reason) if reason.contains("checksum mismatch")));
        assert!(Database::open(options).await.is_err());
    }

    #[cfg(feature = "sqlite-backend")]
    #[tokio::test]
    async fn interrupted_conversion_can_be_quarantined_then_retried_in_either_direction() {
        if let Some(path) = std::env::var_os(DIRECTORY) {
            let root = Path::new(&path);
            let mut options = Options::new(root.join("destination"));
            options.native_storage = std::env::var_os("RELAY_TEST_CONVERT_NATIVE").is_some();
            Database::convert_storage_backup(root.join("backup"), options)
                .await
                .unwrap();
            panic!("expected conversion failpoint");
        }
        for native in [true, false] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let mut source = Options::new(root.join("source"));
            source.native_storage = !native;
            source.initial_shards = 2;
            let db = Database::open(source.clone()).await.unwrap();
            let (_, token) = db.provision_tenant("sample".into()).await.unwrap();
            db.backup(root.join("backup")).await.unwrap();
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child.args(["--exact","backup::tests::interrupted_conversion_can_be_quarantined_then_retried_in_either_direction"])
                .env(DIRECTORY,root).env(STAGE,"convert-shard").env_remove("RELAY_TEST_CONVERT_NATIVE");
            if native {
                child.env("RELAY_TEST_CONVERT_NATIVE", "1");
            }
            let evidence = child.output().unwrap();
            assert_eq!(
                evidence.status.code(),
                Some(73),
                "{}",
                String::from_utf8_lossy(&evidence.stderr)
            );
            let mut target = Options::new(root.join("destination"));
            target.native_storage = native;
            assert!(matches!(
                Database::open(target.clone()).await,
                Err(Error::Layout(_))
            ));
            let archived = Database::quarantine_interrupted_backup(target.data_dir.clone())
                .await
                .unwrap();
            assert!(archived.join(INCOMPLETE).is_file());
            Database::convert_storage_backup(root.join("backup"), target.clone())
                .await
                .unwrap();
            for live in [target, source] {
                let reopened = Database::open(live).await.unwrap();
                assert_eq!(reopened.authenticate(&token).await.unwrap().id(), "sample");
                reopened.close().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn abrupt_native_backup_and_restore_can_be_retried_at_the_same_paths() {
        fn native(root: &Path) -> Options {
            let mut options = Options::new(root);
            options.native_storage = true;
            options.initial_shards = 2;
            options
        }
        if let Some(path) = std::env::var_os(DIRECTORY) {
            let root = Path::new(&path);
            match std::env::var(STAGE).as_deref() {
                Ok("backup-shard") => Database::open(native(&root.join("live")))
                    .await
                    .unwrap()
                    .backup(root.join("backup"))
                    .await
                    .unwrap(),
                Ok("restore-shard") => {
                    Database::restore_backup(root.join("backup"), root.join("restore"))
                        .await
                        .unwrap()
                }
                Ok("backup-before-publish") => Database::open(native(&root.join("live")))
                    .await
                    .unwrap()
                    .backup(root.join("late-backup"))
                    .await
                    .unwrap(),
                Ok("restore-before-publish") => {
                    Database::restore_backup(root.join("late-backup"), root.join("late-restore"))
                        .await
                        .unwrap()
                }
                _ => panic!("unknown interruption"),
            }
            panic!("child completed before the interruption");
        }
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let db = Database::open(native(&root.join("live"))).await.unwrap();
        let (placement, key) = db.provision_tenant("restart".into()).await.unwrap();
        db.close().await.unwrap();
        for (stage, name, source) in [
            ("backup-shard", "backup", None),
            ("restore-shard", "restore", Some("backup")),
            ("backup-before-publish", "late-backup", None),
            (
                "restore-before-publish",
                "late-restore",
                Some("late-backup"),
            ),
        ] {
            const TEST: &str =
                "backup::tests::abrupt_native_backup_and_restore_can_be_retried_at_the_same_paths";
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", TEST])
                .env(DIRECTORY, root)
                .env(STAGE, stage)
                .output()
                .unwrap();
            assert_eq!(
                child.status.code(),
                Some(73),
                "{}",
                String::from_utf8_lossy(&child.stderr)
            );
            let destination = root.join(name);
            assert!(destination.join(INCOMPLETE).is_file());
            if source.is_none() {
                assert!(!backup_is_published(&destination).unwrap());
                assert!(read_manifest(&destination).is_err());
                assert_eq!(destination.join(MANIFEST).is_file(), name == "late-backup");
            }
            assert!(Database::open(native(&destination)).await.is_err());
            let preserved = Database::quarantine_interrupted_backup(destination.clone())
                .await
                .unwrap();
            assert!(preserved.join(INCOMPLETE).is_file());
            if let Some(source) = source {
                Database::restore_backup(root.join(source), destination.clone())
                    .await
                    .unwrap();
                let db = Database::open(native(&destination)).await.unwrap();
                assert_eq!(db.authenticate(&key).await.unwrap().shard_id(), placement);
                db.close().await.unwrap();
            } else {
                Database::open(native(&root.join("live")))
                    .await
                    .unwrap()
                    .backup(destination.clone())
                    .await
                    .unwrap();
                assert!(backup_is_published(&destination).unwrap());
            }
        }
    }

    #[cfg(all(feature = "native-shared-wal", unix))]
    #[tokio::test]
    async fn abrupt_shared_restore_preserves_the_archive_and_can_be_retried() {
        use crate::{Document, Mutation, NativeDurability};

        fn global(root: &Path) -> Options {
            let mut options = Options::new(root);
            options.native_storage = true;
            options.native_durability = NativeDurability::Global;
            options.initial_shards = 2;
            options
        }
        if let Some(path) = std::env::var_os(DIRECTORY) {
            let root = Path::new(&path);
            Database::restore_backup(root.join("backup"), root.join("restore"))
                .await
                .unwrap();
            panic!("restore completed before the interruption");
        }

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let archive = root.join("backup");
        let destination = root.join("restore");
        let db = Database::open(global(&root.join("live"))).await.unwrap();
        let mut credentials = Vec::new();
        for name in ["first", "second"] {
            let (shard, key) = db.provision_tenant(name.into()).await.unwrap();
            db.authenticate(&key)
                .await
                .unwrap()
                .transact(vec![Mutation::Insert {
                    collection: "notes".into(),
                    document: Document {
                        id: "restored".into(),
                        body: serde_json::json!({"name": name}),
                    },
                }])
                .await
                .unwrap();
            credentials.push((shard, key, name));
        }
        assert_ne!(credentials[0].0, credentials[1].0);
        db.backup(archive.clone()).await.unwrap();
        let manifest: Manifest =
            serde_json::from_reader(File::open(archive.join(MANIFEST)).unwrap()).unwrap();
        assert_eq!(manifest.format, 4);
        assert!(manifest.native_catalog.is_some());
        assert!(manifest.durability.is_some());

        const TEST: &str =
            "backup::tests::abrupt_shared_restore_preserves_the_archive_and_can_be_retried";
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST])
            .env(DIRECTORY, root)
            .env(STAGE, "restore-shard")
            .output()
            .unwrap();
        assert_eq!(
            child.status.code(),
            Some(73),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        assert!(destination.join(INCOMPLETE).is_file());
        assert!(
            destination
                .join("durability/domain-01/domain.meta")
                .is_file()
        );
        assert!(
            shard_path(&destination, 1)
                .with_file_name("shard.archive")
                .is_file()
        );
        assert!(matches!(
            Database::open(global(&destination)).await,
            Err(Error::Layout(_))
        ));
        let preserved = Database::quarantine_interrupted_backup(destination.clone())
            .await
            .unwrap();
        assert!(preserved.join(INCOMPLETE).is_file());
        Database::restore_backup(archive, destination.clone())
            .await
            .unwrap();
        let db = Database::open(global(&destination)).await.unwrap();
        assert_eq!(db.native_durability_stats()[0].shards, [1, 2]);
        for (shard, key, name) in credentials {
            let tenant = db.authenticate(&key).await.unwrap();
            assert_eq!(tenant.shard_id(), shard);
            let record = tenant
                .get("notes".into(), "restored".into())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(record.body["name"], name);
        }
        db.close().await.unwrap();
    }
}

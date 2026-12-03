//! Offline cross-backend conversion of verified backups into new, fenced roots.
use super::*;
use crate::{Database, NativeShard, Options, native_adapter::transfer, sqlite::SqliteWriter};

impl Database {
    /// Convert a verified archive into the other storage backend, or replace a legacy
    /// SQLite catalog while preserving its native shards and durability layout.
    /// The destination must be new. Cross-backend conversions regenerate identities.
    /// Catalog-only conversion preserves stream and signer identities for offline cutover.
    pub async fn convert_storage_backup(source: PathBuf, destination: Options) -> Result<()> {
        tokio::task::spawn_blocking(move || convert(&source, destination))
            .await
            .map_err(|_| Error::WorkerStopped)?
    }
}

fn convert(source: &Path, options: Options) -> Result<()> {
    let manifest = read_manifest(source)?;
    let root = &options.data_dir;
    let catalog_only =
        manifest.native_shards() && manifest.native_catalog.is_none() && options.native_storage;
    if !catalog_only && manifest.native_shards() == options.native_storage {
        return Err(Error::Invalid(
            "conversion requires a different backend or a legacy SQLite catalog with native shards",
        ));
    }
    let parent = root
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    if parent.canonicalize()?.starts_with(source.canonicalize()?) {
        return Err(Error::Invalid(
            "conversion destination must be outside the backup",
        ));
    }
    #[cfg(feature = "native-shared-wal")]
    let source_layout = shared_layout(&manifest)?;
    #[cfg(not(feature = "native-shared-wal"))]
    if manifest.durability.is_some() {
        return Err(Error::Invalid(
            "shared native durability was not compiled in",
        ));
    }

    #[cfg(feature = "native-shared-wal")]
    let destination_layout = if catalog_only {
        if options.native_durability != crate::NativeDurability::Independent
            && source_layout
                .as_ref()
                .is_none_or(|layout| layout.durability != options.native_durability)
        {
            return Err(Error::Invalid(
                "catalog-only conversion preserves the archive durability layout",
            ));
        }
        source_layout
    } else if options.native_durability != crate::NativeDurability::Independent {
        if !options.native_storage {
            return Err(Error::Invalid("shared WAL requires a native destination"));
        }
        Some(crate::native_durability::Layout {
            shard_count: manifest.shards.len() as u32,
            durability: options.native_durability,
        })
    } else {
        None
    };

    let _destination_lock = reserve_destination(root)?;
    let stage = root.join(".convert");
    fs::create_dir(&stage)?;
    let ids = convert_catalog(
        source,
        root,
        &stage,
        &manifest,
        options.native_storage,
        catalog_only,
    )?;
    #[cfg(feature = "native-shared-wal")]
    let mut domains = destination_layout
        .map(|layout| {
            crate::native_durability::Domains::open(
                root,
                layout,
                &options.native_config,
                options.native_shared_wal,
                &[],
            )
        })
        .transpose()?;
    let reference = if !manifest.native_shards() {
        let path = stage.join("reference.db");
        drop(SqliteWriter::open(
            &path,
            1,
            true,
            Default::default(),
            false,
        )?);
        Some(Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?)
    } else {
        None
    };
    for entry in &manifest.shards {
        if catalog_only {
            restore_native_shard(
                source,
                root,
                entry,
                entry
                    .native
                    .as_ref()
                    .ok_or(Error::Invalid("missing native archive metadata"))?,
                &options.native_config,
                RestoredCursorIdentity::Preserve,
                #[cfg(feature = "native-shared-wal")]
                domains.as_mut(),
            )?;
            #[cfg(test)]
            tests::interrupt("convert-shard");
            continue;
        }
        let id = entry.id;
        let source_path = shard_path(source, id);
        let target = shard_path(root, id);
        fs::create_dir_all(target.parent().expect("shard parent"))?;
        let staged_shard = stage.join(format!("shard-{id}"));
        fs::create_dir(&staged_shard)?;
        if options.native_storage {
            let staged_db = staged_shard.join("source.db");
            copy_verified(&source_path, &staged_db, &entry.sha256)?;
            drop(verified_db(&staged_db, 0x52445348)?);
            // Upgrade compatible older schemas only in the private verified copy.
            drop(SqliteWriter::open(
                &staged_db,
                id,
                false,
                Default::default(),
                false,
            )?);
            let sql = Connection::open_with_flags(&staged_db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            verify_shard_schema(&sql, reference.as_ref().expect("SQLite source schema"))?;
            if sql
                .prepare("SELECT 1 FROM online_migrations LIMIT 1")?
                .exists([])?
            {
                return Err(Error::Layout(
                    "SQLite-only maintenance metadata blocks conversion".into(),
                ));
            }
            #[cfg(feature = "native-shared-wal")]
            let shared = domains
                .as_ref()
                .map(|domains| domains.shard(id, true))
                .transpose()?;
            #[cfg(not(feature = "native-shared-wal"))]
            let shared = None;
            let native = match shared {
                Some(shard) => shard,
                None => NativeShard::open_with_config(
                    &native_shard_path(root, id),
                    id,
                    options.native_config.clone(),
                )?,
            };
            transfer::into_native(&sql, &native)?;
            native.engine().checkpoint().map_err(native_error)?;
        } else {
            let archive = staged_shard.join("shard.archive");
            copy_verified(
                &source_path.with_file_name("shard.archive"),
                &archive,
                &entry.sha256,
            )?;
            let data = staged_shard.join("source.native");
            let meta = entry
                .native
                .as_ref()
                .ok_or(Error::Invalid("missing native archive metadata"))?;
            let info = relay_storage_native::Engine::restore_new_with_config(
                &archive,
                &data,
                options.native_config.clone(),
            )
            .map_err(native_error)?;
            if (info.source_sequence, info.records) != (meta.source_sequence, meta.records) {
                return Err(Error::Layout("source archive frontier mismatch".into()));
            }
            NativeShard::finish_restore(
                &data,
                id,
                &meta.generation,
                options.native_config.clone(),
                RestoredCursorIdentity::Rotate,
            )?;
            let native = NativeShard::open_with_config(&data, id, options.native_config.clone())?;
            drop(SqliteWriter::open(
                &target,
                id,
                true,
                Default::default(),
                false,
            )?);
            let mut sql = crate::sqlite::open_writer(&target)?;
            sql.execute_batch("PRAGMA temp_store=FILE; PRAGMA temp.cache_size=-512;")?;
            let tx = sql.transaction()?;
            transfer::into_sqlite(&native, &tx)?;
            tx.commit()?;
            sql.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
            drop(sql);
            drop(verified_db(&target, 0x52445348)?);
            OpenOptions::new().write(true).open(&target)?.sync_all()?;
        }
        #[cfg(test)]
        tests::interrupt("convert-shard");
        fs::remove_dir_all(staged_shard)?;
    }
    drop(reference);
    // Only the reference schema files we created remain after the per-shard staging cleanup.
    fs::remove_dir_all(stage)?;
    if options.native_storage {
        #[cfg(feature = "native-shared-wal")]
        if let Some(domains) = domains {
            domains.verify_healthy()?;
            domains.layout.write(root)?;
        }
        if !root.join("native-layout").exists() {
            write_native_marker(root)?;
        }
    }
    complete_destination(root, ids)
}

fn convert_catalog(
    source: &Path,
    root: &Path,
    stage: &Path,
    manifest: &Manifest,
    native_destination: bool,
    catalog_only: bool,
) -> Result<Vec<ShardId>> {
    let native_source = manifest.native_catalog.is_some();
    if native_source {
        restore_native_catalog(source, stage, manifest)?;
    } else {
        copy_verified(
            &source.join(SQLITE_CATALOG_ARCHIVE),
            &stage.join(SQLITE_CATALOG_ARCHIVE),
            &manifest.catalog,
        )?;
        verify_sqlite_catalog(stage, manifest)?;
    }
    let catalog = Catalog::open(stage, native_source)?;
    if native_source {
        catalog.validate_native()?;
    }
    let ids = catalog.shard_ids()?;
    manifest.verify_inventory(ids.clone())?;
    // Legacy Native does not support partition moves. A pending purge is safe to
    // resume only when the destination retains exactly the same Native shard data.
    if !catalog.pending_moves()?.is_empty()
        || (!catalog_only && catalog.next_pending_purge()?.is_some())
    {
        return Err(Error::Layout(
            "unfinished catalog maintenance blocks conversion".into(),
        ));
    }
    let mut target = Catalog::open(root, native_destination)?;
    catalog.transfer_to(&mut target)?;
    if native_destination {
        target.validate_native()?;
    }
    manifest.verify_inventory(target.shard_ids()?)?;
    if !catalog_only {
        target.rotate_signing_key()?;
    }
    Ok(ids)
}

// Compare the upgraded source to a fresh schema created by this build. Custom indexes,
// triggers or constraints can affect future writes even when the corresponding tables
// currently contain no records. Conversion preserves only stock schema semantics.
fn verify_shard_schema(source: &Connection, reference: &Connection) -> Result<()> {
    const QUERY: &str = "SELECT type, name, sql FROM sqlite_schema
        WHERE name NOT GLOB 'sqlite_*' ORDER BY type, name";
    let mut expected = reference.prepare(QUERY)?;
    let mut actual = source.prepare(QUERY)?;
    let mut expected = expected.query([])?;
    let mut actual = actual.query([])?;
    loop {
        match (expected.next()?, actual.next()?) {
            (None, None) => return Ok(()),
            (Some(a), Some(b))
                if a.get_ref(0)? == b.get_ref(0)?
                    && a.get_ref(1)? == b.get_ref(1)?
                    && a.get_ref(2)? == b.get_ref(2)? => {}
            (_, Some(row)) => {
                return Err(Error::Layout(format!(
                    "unsupported or changed SQLite shard schema object {}",
                    row.get::<_, String>(1)?
                )));
            }
            _ => return Err(Error::Layout("missing SQLite shard schema object".into())),
        }
    }
}

//! Tenant purge below the quiesced runtime's durable catalog intent.
use std::{collections::BTreeMap, path::Path, sync::Arc};

use relay_storage_native::{CommitOptions, Priority, WriteBatch};
use sha2::{Digest, Sha256};

use super::{
    NativeShard, TAG_DOCUMENT, TAG_EVENT, TAG_FLOOR, TAG_HEAD, TAG_IDEMPOTENCY, TAG_RETENTION,
    TAG_REVISION, map_native, prefix_end, scoped,
};
use crate::{Error, Result, ShardId, catalog::Catalog, lifecycle::Slot, storage::Scope};

pub(super) const FENCE_TAG: u8 = 0xf3;
pub(super) const FENCE_KEY_BYTES: usize = 32;
pub(super) const FENCE_BYTES: usize = 16;
const PAGE: usize = 16;

pub(super) fn fence_key(scope: &Scope) -> [u8; FENCE_KEY_BYTES + 1] {
    let digest = Sha256::digest(scoped(FENCE_TAG, scope));
    let mut key = [FENCE_TAG; FENCE_KEY_BYTES + 1];
    key[1..].copy_from_slice(&digest);
    key
}

pub(crate) fn resume(
    root: &Path,
    catalog: &mut Catalog,
    slots: &BTreeMap<ShardId, Arc<Slot>>,
) -> Result<()> {
    while let Some(tenant) = catalog.next_pending_purge()? {
        run(root, catalog, slots, &tenant)?;
    }
    Ok(())
}

pub(crate) fn run(
    root: &Path,
    catalog: &mut Catalog,
    slots: &BTreeMap<ShardId, Arc<Slot>>,
    tenant: &str,
) -> Result<()> {
    crate::derived_vector_files::purge(root, tenant)?;
    catalog.visit_partitions(tenant, |partition, id| {
        let shard = slots
            .get(&id)
            .ok_or_else(|| {
                Error::Layout("native purge partition routes to an absent shard".into())
            })?
            .native_for_maintenance()?;
        let scope = Scope {
            tenant: tenant.to_owned(),
            partition,
        };
        shard.purge_scope(&scope)
    })?;
    catalog.finish_purge(tenant)
}

impl NativeShard {
    pub(super) fn delete_purge_prefix(&self, prefix: &[u8], tenant: &str) -> Result<()> {
        let end = prefix_end(prefix).ok_or_else(|| Error::Layout("invalid purge prefix".into()))?;
        loop {
            // Each batch removes the earliest remaining keys for this prefix.
            // A recovery starts here without trusting an external cursor.
            let (records, _charge) = self
                .engine
                .snapshot()
                .range_charged(Some(prefix), Some(&end), PAGE)
                .map_err(map_native)?;
            if records.is_empty() {
                return Ok(());
            }
            let mut batch = WriteBatch::new();
            for (key, _) in records {
                batch.delete(key);
            }
            self.engine
                .commit(batch, CommitOptions::new(Priority::Bulk, tenant))
                .map_err(map_native)?;
        }
    }

    fn purge_scope(&self, scope: &Scope) -> Result<()> {
        // Secondary postings use hashed collection names. Clear them before
        // their owning schemas, keeping the list recoverable on failure.
        self.purge_declared_indexes(scope)?;
        for tag in [
            TAG_DOCUMENT,
            TAG_EVENT,
            TAG_HEAD,
            TAG_FLOOR,
            TAG_REVISION,
            TAG_IDEMPOTENCY,
            TAG_RETENTION,
        ]
        // These include all representable formats even in a build without
        // graph operations. Graph keys are physically scope-prefixed.
        .into_iter()
        .chain(0x30..=0x3b)
        .chain(0x41..=0x50)
        {
            self.delete_purge_prefix(&scoped(tag, scope), &scope.tenant)?;
        }

        // Keep a hashed fence for this name. Reprovisioning the same partition
        // must not accept a cursor from the old tenant or disturb other streams.
        let mut fence = [0; FENCE_BYTES];
        getrandom::fill(&mut fence).map_err(|_| Error::Random)?;
        let mut batch = WriteBatch::new();
        batch.put(fence_key(scope), fence);
        self.engine
            .commit(batch, CommitOptions::new(Priority::Bulk, &scope.tenant))
            .map_err(map_native)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Document, Mutation, NativeShard};
    use relay_storage_native::{Engine, FaultVfs, FileVfs};
    use serde_json::json;

    fn put(number: usize) -> Mutation {
        Mutation::Insert {
            collection: "docs".into(),
            document: Document {
                id: format!("record-{number:03}"),
                body: json!({"value":number}),
            },
        }
    }

    #[test]
    fn native_purge_batches_resume_after_wal_barrier_failure() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("data");
        let data = Arc::new(FileVfs::open(&path).unwrap());
        let wal = Arc::new(FaultVfs::new(Arc::new(
            FileVfs::open(&root.path().join("data-wal")).unwrap(),
        )));
        let engine =
            Arc::new(Engine::open_with_vfs(data, wal.clone(), Default::default()).unwrap());
        let shard = NativeShard::with_engine(1, engine, None).unwrap();
        shard.validate_identity(true).unwrap();
        for batch in 0..3 {
            shard
                .transact(
                    "tenant",
                    "default",
                    (batch * PAGE..(batch + 1) * PAGE).map(put).collect(),
                    None,
                )
                .unwrap();
        }
        shard
            .transact("other", "default", vec![put(0)], None)
            .unwrap();
        let scope = crate::native_adapter::scope("tenant", "default");
        // Allow the first page and fail the next durable barrier. The failed
        // page may be replayed if the WAL entry reached the device.
        wal.fail_syncs_after(wal.syncs() + 1);
        assert!(shard.purge_scope(&scope).is_err());
        drop(shard);

        let shard = NativeShard::open(&path, 1).unwrap();
        let remaining = shard.list("tenant", "default", "docs", None, 100).unwrap();
        assert!(!remaining.is_empty());
        assert!(remaining.len() <= 2 * PAGE);
        shard.purge_scope(&scope).unwrap();
        assert!(
            shard
                .list("tenant", "default", "docs", None, 100)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            shard
                .list("other", "default", "docs", None, 100)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn native_purge_removes_both_declared_index_generations() {
        use crate::{IndexDefinition, IndexField, IndexKind};

        let root = tempfile::tempdir().unwrap();
        let shard = NativeShard::open(&root.path().join("data"), 1).unwrap();
        let scope = crate::native_adapter::scope("tenant", "default");
        shard
            .transact("tenant", "default", (0..12).map(put).collect(), None)
            .unwrap();
        let definition = IndexDefinition {
            name: "by-value".into(),
            unique: true,
            fields: vec![IndexField {
                field: "value".into(),
                kind: IndexKind::Signed,
            }],
        };
        for rebuild in [false, true] {
            let mut done = false;
            for _ in 0..8 {
                done = shard
                    .index_build_step(&scope, "docs", &definition, rebuild)
                    .unwrap();
                if done {
                    break;
                }
            }
            assert!(done);
        }
        let raw_postings = b"\xffrelay/index/";
        assert_eq!(
            shard.engine.scan_prefix(raw_postings, 32).unwrap().len(),
            24
        );
        shard.purge_scope(&scope).unwrap();
        assert!(
            shard
                .engine
                .scan_prefix(raw_postings, 32)
                .unwrap()
                .is_empty()
        );
    }
}

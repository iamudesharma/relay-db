//! A bounded publication over one immutable IVF generation. The entries
//! shadow changed base rows and name live vectors in the authoritative view.
use super::*;
use crate::retrieval::journal::{Dirty, HISTORY, JOURNAL};
use std::collections::BTreeMap;

const MAGIC: &[u8; 8] = b"RLYVQD01";
const MAX_FILE_BYTES: usize = 64 << 10;
const MAX_ENTRIES: usize = 256;
pub(super) const WORK_BYTES: usize = 192 << 10;

#[derive(Clone, Copy, Serialize, Deserialize)]
struct Presence {
    base: bool,
    current: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Delta {
    scope_fingerprint: [u8; 32],
    base_chain: [u8; 32],
    epoch: String,
    base_head: i64,
    pub(super) head: i64,
    entries: BTreeMap<String, Presence>,
    #[serde(skip)]
    pub(super) bytes: u64,
}

pub(super) fn path(published: &Path) -> PathBuf {
    published.with_extension("vq-delta")
}

pub(super) fn staging(path: &Path) -> PathBuf {
    path.with_extension("vq-delta-building")
}

impl Delta {
    pub(super) fn empty(base: &Metadata) -> Self {
        Self {
            scope_fingerprint: base.scope_fingerprint,
            base_chain: base.chain,
            epoch: base.stamp.epoch.clone(),
            base_head: base.stamp.head,
            head: base.stamp.head,
            entries: BTreeMap::new(),
            bytes: 0,
        }
    }

    pub(super) fn open(path: &Path, base: &Metadata) -> Result<Option<Self>> {
        match fs::symlink_metadata(path) {
            Ok(meta) if meta.is_file() => {}
            Ok(_) => return Err(invalid()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let mut file = File::open(path)?;
        let length = file.metadata()?.len();
        if !((MAGIC.len() + 32) as u64..=MAX_FILE_BYTES as u64).contains(&length) {
            return Err(invalid());
        }
        let mut data = vec![0; length as usize];
        file.read_exact(&mut data)?;
        if !data.starts_with(MAGIC) || file.read(&mut [0])? != 0 {
            return Err(invalid());
        }
        let (contents, digest) = data.split_at(data.len() - 32);
        if Sha256::digest(contents)[..] != *digest {
            return Err(invalid());
        }
        let mut delta: Self = serde_json::from_slice(&contents[MAGIC.len()..])?;
        if delta.scope_fingerprint != base.scope_fingerprint
            || delta.base_chain != base.chain
            || delta.epoch != base.stamp.epoch
            || delta.base_head != base.stamp.head
            || delta.head <= delta.base_head
            || delta.entries.len() > MAX_ENTRIES
        {
            return Err(invalid());
        }
        for (id, presence) in &delta.entries {
            crate::native_adapter::models::name(id)?;
            if !presence.base && !presence.current {
                return Err(invalid());
            }
        }
        delta.rows(base)?;
        delta.bytes = data.len() as u64;
        Ok(Some(delta))
    }

    pub(super) fn open_at(path: &Path, base: &Metadata, head: i64) -> Result<Self> {
        match Self::open(path, base)? {
            Some(changes) if changes.head <= head => Ok(changes),
            other => {
                // A newer sidecar can appear after this read pinned its view.
                // Derive the older overlay from the opened base when covered.
                let mut changes = Self::empty(base);
                changes.bytes = other.map_or(0, |changes| changes.bytes);
                Ok(changes)
            }
        }
    }

    pub(super) fn catch_up<S: CatalogRead>(
        &mut self,
        view: &View<'_, S>,
        stamp: &Stamp,
        ctl: &GraphControl,
    ) -> Result<usize> {
        if self.head >= stamp.head || stamp.head - self.head > HISTORY {
            return Err(Error::ResyncRequired);
        }
        let journal_entries = (stamp.head - self.head) as usize;
        for n in self.head + 1..=stamp.head {
            ctl.check()?;
            view.read_allowance(SCRATCH);
            let raw = view
                .store
                .key(&view.space.key(JOURNAL, &[&(n % HISTORY).to_string()]))?
                .ok_or(Error::ResyncRequired)?;
            let change: Dirty = serde_json::from_slice(&raw)?;
            if !change.vector {
                continue;
            }
            let (before, after) = change.vector_presence.ok_or(Error::ResyncRequired)?;
            crate::native_adapter::models::name(&change.id)?;
            let base = match self.entries.get(&change.id) {
                Some(entry) if entry.current != before => return Err(Error::ResyncRequired),
                Some(entry) => entry.base,
                None => before,
            };
            if base || after {
                self.entries.insert(
                    change.id,
                    Presence {
                        base,
                        current: after,
                    },
                );
            } else {
                self.entries.remove(&change.id);
            }
            if self.entries.len() > MAX_ENTRIES {
                return Err(Error::ResyncRequired);
            }
        }
        self.head = stamp.head;
        Ok(journal_entries)
    }

    pub(super) fn rows(&self, base: &Metadata) -> Result<usize> {
        let deleted = self
            .entries
            .values()
            .filter(|p| p.base && !p.current)
            .count();
        let inserted = self
            .entries
            .values()
            .filter(|p| !p.base && p.current)
            .count();
        base.rows
            .checked_sub(deleted)
            .map(|count| count + inserted)
            .filter(|count| *count <= base.stamp.definition.max_records)
            .ok_or(Error::Overloaded)
    }

    pub(super) fn shadows(&self, id: &str) -> bool {
        self.entries.contains_key(id)
    }

    pub(super) fn live(&self) -> impl Iterator<Item = &str> {
        self.entries
            .iter()
            .filter(|(_, p)| p.current)
            .map(|(id, _)| id.as_str())
    }

    pub(super) fn count(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn publish(
        &mut self,
        path: &Path,
        directory: &Path,
        ctl: &GraphControl,
    ) -> Result<()> {
        let pending = staging(path);
        remove_file(&pending)?;
        let mut data = MAGIC.to_vec();
        serde_json::to_writer(&mut data, self)?;
        let digest = Sha256::digest(&data);
        data.extend_from_slice(&digest);
        self.bytes = data.len() as u64;
        if data.len() > MAX_FILE_BYTES || self.bytes > budget(directory, 1, ctl)? {
            return Err(Error::Overloaded);
        }
        let mut file = create_private(&pending)?;
        let cleanup = Staging(pending);
        file.write_all(&data)?;
        file.sync_all()?;
        drop(file);
        ctl.check()?;
        fs::rename(&cleanup.0, path)?;
        sync_dir(directory)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph_store::{ReadStore, Space};
    use std::sync::{Arc, atomic::AtomicBool};
    use std::time::{Duration, Instant};

    struct Keys(BTreeMap<Vec<u8>, Vec<u8>>);
    impl ReadStore for Keys {
        fn primary(&self, _: &str, _: &str) -> Result<Option<(i64, Value)>> {
            unreachable!()
        }
        fn key(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
            Ok(self.0.get(key).cloned())
        }
        fn range(&self, _: &[u8], _: &[u8], _: usize) -> Result<crate::graph_store::GraphRows> {
            unreachable!()
        }
    }
    impl CatalogRead for Keys {
        fn ids(&self, _: &str, _: &str, _: usize) -> Result<Vec<String>> {
            unreachable!()
        }
    }

    #[test]
    fn a_newer_sidecar_cannot_change_the_journal_view_of_a_pinned_reader() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("index.vq-delta");
        let ctl = GraphControl {
            cancelled: Arc::new(AtomicBool::new(false)),
            authorized: Arc::new(AtomicBool::new(true)),
            expires_at: None,
            deadline: Instant::now() + Duration::from_secs(10),
        };
        let scope = crate::storage::Scope {
            tenant: "shop".into(),
            partition: "default".into(),
        };
        let space = Space {
            scope: &scope,
            collection: "vecs",
        };
        let definition = serde_json::from_value(serde_json::json!({
            "model":"test", "model_version":"1", "dimensions":16,
            "source":"vectors", "vector_storage":"disk_ivf_int8"
        }))
        .unwrap();
        let base = Metadata {
            stamp: Stamp {
                epoch: "epoch".into(),
                head: 0,
                definition,
            },
            scope_fingerprint: [1; 32],
            chain: [2; 32],
            rows: 0,
            payload_bytes: 0,
            directory_bytes: Some(0),
        };
        let mut old = base.stamp.clone();
        old.head = 1;
        let mut new = old.clone();
        new.head = 2;
        let first = space.key(JOURNAL, &["1"]);
        let second = space.key(JOURNAL, &["2"]);
        fn insertion(id: &str) -> Vec<u8> {
            serde_json::to_vec(&Dirty {
                id: id.into(),
                vector: true,
                row: true,
                vector_presence: Some((false, true)),
            })
            .unwrap()
        }
        let older_view = View {
            space,
            store: Keys(BTreeMap::from([(first.clone(), insertion("old"))])),
        };
        let newer_view = View {
            space,
            store: Keys(BTreeMap::from([
                (first, insertion("old")),
                (second, insertion("new")),
            ])),
        };
        let mut published = Delta::empty(&base);
        published.catch_up(&newer_view, &new, &ctl).unwrap();
        published.publish(&path, directory.path(), &ctl).unwrap();
        let mut pinned = Delta::open_at(&path, &base, old.head).unwrap();
        assert_eq!(pinned.head, base.stamp.head);
        assert_eq!(pinned.bytes, published.bytes);
        assert_eq!(pinned.catch_up(&older_view, &old, &ctl).unwrap(), 1);
        assert_eq!(pinned.live().collect::<Vec<_>>(), ["old"]);
        assert_eq!(pinned.rows(&base).unwrap(), 1);
        assert!(!pinned.shadows("new"));
        assert_eq!(
            Delta::open_at(&path, &base, new.head)
                .unwrap()
                .live()
                .collect::<Vec<_>>(),
            ["new", "old"]
        );
    }
}

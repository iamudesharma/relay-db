//! Catalog ownership for fixed, independently ordered native durability groups.
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{ErrorKind, Read, Write},
    path::Path,
    sync::Arc,
};

use relay_storage_native::{
    Config,
    shared_wal::{DomainConfig, DomainStats, LogPosition, RetentionReason, SharedDomain},
};
use serde::{Deserialize, Serialize};

use crate::{Error, NativeShard, Options, Result, ShardId, database::native_shard_path};

const MARKER: &[u8] = b"relay-native-catalog-shared-v1\n";
const MAX_MARKER_BYTES: u64 = 4096;
const MAX_GROUP_SHARDS: usize = 32;

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "groups")]
pub enum NativeDurability {
    /// One separate native WAL per physical shard.
    #[default]
    Independent,
    /// Explicit physical shard membership, in local WAL shard order per group.
    Grouped(Vec<Vec<ShardId>>),
    /// One shared native WAL for the full physical shard inventory.
    Global,
}

#[derive(Clone, Debug)]
pub struct NativeDurabilityStats {
    pub group: u32,
    pub shards: Vec<ShardId>,
    pub stats: DomainStats,
    /// Synchronized envelope positions by physical catalog shard ID.
    pub positions: BTreeMap<ShardId, LogPosition>,
    /// Checkpointed envelope sequence by physical catalog shard ID.
    pub checkpoint_frontiers: BTreeMap<ShardId, u64>,
}

/// Bounded operator-only view. Member IDs refer to physical catalog shards.
#[derive(Debug, Serialize)]
pub struct NativeWalRetention {
    pub group: u32,
    pub first_segment: u64,
    pub active_segment: u64,
    pub retained_bytes: u64,
    pub limit_bytes: u64,
    pub checkpoint_frontiers: BTreeMap<ShardId, u64>,
    pub segments: Vec<NativeSegmentRetention>,
    pub has_more: bool,
}

#[derive(Debug, Serialize)]
pub struct NativeSegmentRetention {
    pub segment: u64,
    pub bytes: u64,
    pub reason: &'static str,
    pub required_frontiers: BTreeMap<ShardId, u64>,
    pub lagging_shards: Vec<ShardId>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Layout {
    pub(crate) shard_count: u32,
    pub(crate) durability: NativeDurability,
}

impl Layout {
    pub(crate) fn groups(&self) -> Result<Vec<Vec<ShardId>>> {
        if !(1..=64).contains(&self.shard_count) {
            return Err(Error::Layout("invalid shared physical shard count".into()));
        }
        let groups = match &self.durability {
            NativeDurability::Independent => {
                return Err(Error::Layout("expected cataloged shared durability".into()));
            }
            NativeDurability::Grouped(groups) => groups.clone(),
            NativeDurability::Global => vec![(1..=self.shard_count).collect()],
        };
        if groups.is_empty()
            || groups.len() > self.shard_count as usize
            || groups
                .iter()
                .any(|group| group.is_empty() || group.len() > MAX_GROUP_SHARDS)
        {
            return Err(Error::Layout(
                "shared durability groups require 1–32 shards each".into(),
            ));
        }
        let mut members = groups.iter().flatten().copied().collect::<Vec<_>>();
        members.sort_unstable();
        if members.into_iter().ne(1..=self.shard_count) {
            return Err(Error::Layout(
                "shared durability groups must cover each physical shard exactly once".into(),
            ));
        }
        Ok(groups)
    }

    pub(crate) fn configure(root: &Path, options: &Options) -> Result<Self> {
        let path = root.join("native-layout");
        match File::open(path) {
            Ok(file) => {
                if (root.join("durability").try_exists()? || root.join("shards").try_exists()?)
                    && !crate::database::catalog_exists(root)?
                {
                    return Err(Error::Layout(
                        "shared durability requires its original catalog".into(),
                    ));
                }
                let mut bytes = Vec::new();
                file.take(MAX_MARKER_BYTES + 1).read_to_end(&mut bytes)?;
                let body = bytes
                    .strip_prefix(MARKER)
                    .filter(|_| bytes.len() as u64 <= MAX_MARKER_BYTES)
                    .ok_or_else(|| {
                        Error::Layout("data root uses another durability layout".into())
                    })?;
                let layout: Self = serde_json::from_slice(body)
                    .map_err(|_| Error::Layout("invalid shared durability layout".into()))?;
                layout.groups()?;
                if layout.durability != options.native_durability
                    || layout.shard_count < options.initial_shards
                {
                    return Err(Error::Layout(
                        "requested durability groups differ from the persisted layout".into(),
                    ));
                }
                Ok(layout)
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                if crate::database::catalog_exists(root)?
                    || root.join("shards").try_exists()?
                    || root.join("durability").try_exists()?
                {
                    return Err(Error::Layout(
                        "shared native durability requires a fresh or matching data root".into(),
                    ));
                }
                let layout = Self {
                    shard_count: options.initial_shards,
                    durability: options.native_durability.clone(),
                };
                layout.groups()?;
                layout.write(root)?;
                Ok(layout)
            }
            Err(e) => Err(e.into()),
        }
    }

    pub(crate) fn write(&self, root: &Path) -> Result<()> {
        let path = root.join("native-layout");
        let staged = root.join("native-layout.pending");
        let mut file = File::create(&staged)?;
        file.write_all(MARKER)?;
        serde_json::to_writer(&mut file, self)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(staged, path)?;
        sync_directory(root)
    }
}

pub(crate) fn default_domain_config() -> DomainConfig {
    DomainConfig {
        segment_bytes: 16 << 20,
        retained_bytes: 512 << 20,
        group_delay: std::time::Duration::ZERO,
        ..DomainConfig::default()
    }
}

struct Group {
    id: u32,
    shards: Vec<ShardId>,
    domain: Arc<SharedDomain>,
}

pub(crate) struct Domains {
    pub(crate) layout: Layout,
    groups: Vec<Group>,
}

impl Domains {
    pub(crate) fn open(
        root: &Path,
        layout: Layout,
        config: &Config,
        domain_config: DomainConfig,
        existing: &[ShardId],
    ) -> Result<Self> {
        let groups = layout.groups()?;
        if existing.last().is_some_and(|id| *id > layout.shard_count) {
            return Err(Error::Layout(
                "catalog contains a shard outside the durability layout".into(),
            ));
        }
        let parent = root.join("durability");
        fs::create_dir_all(&parent)?;
        let plans = groups.iter().enumerate().map(|(index, ids)| {
            (
                (index + 1) as u32,
                parent.join(format!("domain-{:02}", index + 1)),
                ids,
                ids.iter()
                    .map(|&id| native_shard_path(root, id))
                    .collect::<Vec<_>>(),
            )
        });
        // Validate the existing inventory before any domain starts replaying.
        for (_, path, ids, data_paths) in plans.clone() {
            if ids.iter().any(|id| existing.contains(id))
                && (!path.join("domain.meta").is_file()
                    || data_paths.iter().any(|path| !path.is_file()))
            {
                return Err(Error::Layout(
                    "cataloged shared WAL or physical shard is missing".into(),
                ));
            }
        }
        let groups = plans
            .map(|(id, path, ids, data_paths)| {
                for data in &data_paths {
                    fs::create_dir_all(data.parent().expect("shard parent"))?;
                }
                let domain = SharedDomain::open_with_paths(
                    &path,
                    DomainConfig {
                        shards: ids.len() as u32,
                        ..domain_config
                    },
                    config.clone(),
                    &data_paths,
                )
                .map_err(crate::native_adapter::map_native)?;
                Ok(Group {
                    id,
                    shards: ids.clone(),
                    domain: Arc::new(domain),
                })
            })
            .collect::<Result<_>>()?;
        sync_directory(&parent)?;
        sync_directory(&root.join("shards"))?;
        sync_directory(root)?;
        Ok(Self { layout, groups })
    }

    fn group(&self, id: ShardId) -> Result<(&Group, u32)> {
        self.groups
            .iter()
            .find_map(|g| {
                g.shards
                    .iter()
                    .position(|&shard| shard == id)
                    .map(|index| (g, (index + 1) as u32))
            })
            .ok_or(Error::NotFound)
    }

    pub(crate) fn shard(&self, id: ShardId, initialize: bool) -> Result<NativeShard> {
        let (group, local_id) = self.group(id)?;
        let engine = group
            .domain
            .shard_handle(local_id)
            .map_err(crate::native_adapter::map_native)?;
        NativeShard::from_shared(id, engine, group.domain.clone(), initialize)
    }

    pub(crate) fn restore(
        &mut self,
        id: ShardId,
        archive: &Path,
        generation: &str,
        identity: crate::native_adapter::RestoredCursorIdentity,
    ) -> Result<relay_storage_native::BackupInfo> {
        let (gid, local_id) = {
            let (group, local_id) = self.group(id)?;
            (group.id, local_id)
        };
        let group = &mut self.groups[(gid - 1) as usize];
        let domain = Arc::get_mut(&mut group.domain).expect("private restore domain");
        let info = domain
            .restore_initial_archive(local_id, archive)
            .map_err(crate::native_adapter::map_native)?;
        let engine = domain
            .shard(local_id)
            .map_err(crate::native_adapter::map_native)?;
        NativeShard::finish_restore_engine(engine, id, generation, identity)?;
        Ok(info)
    }

    pub(crate) fn verify_healthy(&self) -> Result<()> {
        for group in &self.groups {
            group
                .domain
                .shard(1)
                .map_err(crate::native_adapter::map_native)?;
        }
        Ok(())
    }

    pub(crate) async fn retention(
        &self,
        group: u32,
        after: Option<u64>,
        limit: usize,
    ) -> Result<NativeWalRetention> {
        if !(1..=16).contains(&limit) {
            return Err(Error::Invalid("retention page limit must be 1 to 16"));
        }
        let g = self
            .groups
            .iter()
            .find(|g| g.id == group)
            .ok_or(Error::NotFound)?;
        let domain = Arc::clone(&g.domain);
        let page = tokio::task::spawn_blocking(move || domain.retention(after, limit))
            .await
            .map_err(|_| Error::WorkerStopped)?
            .map_err(crate::native_adapter::map_native)?;
        let physical = |member: u32| g.shards[(member - 1) as usize];
        let segments = page
            .segments
            .into_iter()
            .map(|row| {
                let lagging_shards = row
                    .required
                    .iter()
                    .filter(|(member, end)| page.checkpoint_frontiers[member] < **end)
                    .map(|(member, _)| physical(*member))
                    .collect();
                NativeSegmentRetention {
                    segment: row.segment,
                    bytes: row.bytes,
                    reason: match row.reason {
                        RetentionReason::Active => "active",
                        RetentionReason::AwaitingMemberCheckpoint => "awaiting_member_checkpoint",
                        RetentionReason::CoveredAwaitingReclamation => {
                            "covered_awaiting_reclamation"
                        }
                    },
                    required_frontiers: row
                        .required
                        .into_iter()
                        .map(|(id, seq)| (physical(id), seq))
                        .collect(),
                    lagging_shards,
                }
            })
            .collect();
        Ok(NativeWalRetention {
            group,
            first_segment: page.first,
            active_segment: page.active,
            retained_bytes: page.retained_bytes,
            limit_bytes: page.limit_bytes,
            checkpoint_frontiers: page
                .checkpoint_frontiers
                .into_iter()
                .map(|(id, seq)| (physical(id), seq))
                .collect(),
            segments,
            has_more: page.has_more,
        })
    }

    pub(crate) fn stats(&self) -> Vec<NativeDurabilityStats> {
        self.groups
            .iter()
            .map(|g| NativeDurabilityStats {
                group: g.id,
                shards: g.shards.clone(),
                stats: g.domain.stats(),
                positions: g
                    .domain
                    .positions()
                    .into_iter()
                    .map(|(local, position)| (g.shards[(local - 1) as usize], position))
                    .collect(),
                checkpoint_frontiers: g
                    .domain
                    .checkpoint_frontiers()
                    .into_iter()
                    .map(|(local, position)| (g.shards[(local - 1) as usize], position))
                    .collect(),
            })
            .collect()
    }
}

#[cfg(unix)]
pub(crate) fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
pub(crate) fn sync_directory(_: &Path) -> Result<()> {
    Ok(())
}

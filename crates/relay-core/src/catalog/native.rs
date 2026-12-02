use std::{
    cell::Cell,
    marker::PhantomData,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use relay_storage_native::{
    BackupInfo, CommitOptions, Config, Engine, MemoryBudget, Snapshot, WriteBatch,
};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use super::{CATALOG_NATIVE_FILE, Route, records::*};
use crate::{
    AuditEntry, CredentialPage, CredentialSummary, DEFAULT_PARTITION, Error, IssuedCredential,
    Result, Role, ShardId, ShardPlacement, StreamCursor,
    credentials::{Grant, unix_seconds},
    native_adapter::map_native,
    rebalance::PartitionMove,
    storage::Scope,
};

mod agents;
#[cfg(test)]
mod tests;
#[cfg(feature = "sqlite-backend")]
mod transfer;
mod validate;

const FORMAT: &[u8] = b"relaydb-native-catalog-v1";
const VERSION: &[u8] = &[0];
const SIGNING_KEY: &[u8] = &[1];
const AUDIT_HIGH_WATER: &[u8] = &[2];
const ROOT_IDENTITY: &[u8] = &[3];
const SHARD: u8 = 10;
const TENANT: u8 = 11;
const PARTITION: u8 = 12;
const CREDENTIAL: u8 = 13;
const SCOPE_CREDENTIAL: u8 = 14;
const PURGE: u8 = 15;
const MOVE: u8 = 16;
const GRAPH_GRANT: u8 = 17;
const CHECKPOINT: u8 = 18;
const AGENT: u8 = 19;
const BINDING: u8 = 20;
const ACTIVE_AGENT_CREDENTIAL: u8 = 21;
const AUDIT: u8 = 22;
const TENANT_AUDIT: u8 = 23;
const SCAN_BATCH: usize = 32;

pub(super) struct NativeCatalog {
    engine: Engine,
    // The catalog worker serializes read/modify/write operations, as does the
    // exclusive root owner while restoring or converting an offline catalog.
    _serial: PhantomData<Cell<()>>,
    recovery_required: Arc<AtomicBool>,
}

impl NativeCatalog {
    pub(super) fn open(root: &Path, budget: Option<Arc<MemoryBudget>>) -> Result<Self> {
        let path = root.join(CATALOG_NATIVE_FILE);
        let exists = path.try_exists()?;
        if !exists && root.join("catalog.db").try_exists()? {
            return Err(Error::Layout(
                "this root has a SQLite catalog; offline native catalog conversion is required"
                    .into(),
            ));
        }
        let shards = root.join("shards");
        let has_shards = shards.try_exists()? && shards.read_dir()?.next().transpose()?.is_some();
        if !exists && has_shards {
            return Err(Error::Layout(
                "native catalog is absent while shard directories exist".into(),
            ));
        }
        let engine = Engine::open_with_config(path, config(budget)).map_err(map_native)?;
        let catalog = Self {
            engine,
            _serial: PhantomData,
            recovery_required: Arc::new(AtomicBool::new(false)),
        };
        // Engine initialization can reach disk before the first catalog commit.
        // An empty recovered engine can resume bootstrap only before shards exist.
        if catalog.engine.sequence() == 0 && !has_shards {
            let mut batch = WriteBatch::new();
            batch.put(VERSION, FORMAT);
            batch.put(SIGNING_KEY, random_bytes::<32>()?);
            batch.put(ROOT_IDENTITY, random_bytes::<16>()?);
            catalog.commit(batch)?;
        }
        if catalog.engine.get(VERSION).map_err(map_native)?.as_deref() != Some(FORMAT) {
            return Err(Error::Layout(
                "invalid or unsupported native catalog format".into(),
            ));
        }
        catalog.signing_key()?;
        Ok(catalog)
    }

    pub(super) fn backup(&self, archive: &Path) -> Result<BackupInfo> {
        self.ensure_available()?;
        self.engine.backup_to(archive).map_err(map_native)
    }

    pub(super) fn restore(archive: &Path, root: &Path) -> Result<BackupInfo> {
        Engine::restore_new_with_config(archive, root.join(CATALOG_NATIVE_FILE), config(None))
            .map_err(map_native)
    }

    pub(super) fn root_identity(&self) -> Result<[u8; 16]> {
        self.engine
            .get(ROOT_IDENTITY)
            .map_err(map_native)?
            .and_then(|value| value.try_into().ok())
            .ok_or_else(invalid_catalog)
    }

    pub(super) fn rotate_signing_key(&self) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.put(SIGNING_KEY, random_bytes::<32>()?);
        self.commit(batch)
    }

    pub(super) fn recovery_fence(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.recovery_required)
    }

    pub(super) fn ensure_available(&self) -> Result<()> {
        if self.recovery_required.load(Ordering::Acquire) {
            return Err(Error::ShardUnavailable);
        }
        Ok(())
    }

    fn get<T: DeserializeOwned>(&self, key: &[u8]) -> Result<Option<T>> {
        self.engine
            .get(key)
            .map_err(map_native)?
            .as_deref()
            .map(decode)
            .transpose()
    }

    fn exists(&self, key: &[u8]) -> Result<bool> {
        Ok(self.engine.get(key).map_err(map_native)?.is_some())
    }

    fn commit(&self, batch: WriteBatch) -> Result<()> {
        self.ensure_available()?;
        if batch.is_empty() {
            return Ok(());
        }
        match self.engine.commit(batch, CommitOptions::default()) {
            Ok(_) => Ok(()),
            // I/O may fail after appending an otherwise complete commit. Drain
            // cached authorization routes before returning the unknown outcome.
            Err(_) if self.engine.requires_recovery() => {
                self.recovery_required.store(true, Ordering::Release);
                Err(Error::WriteOutcomeUnknown)
            }
            Err(error) if error.is_storage_full() => Err(Error::StorageFull),
            Err(error) => Err(map_native(error)),
        }
    }

    pub(super) fn shard_ids(&self) -> Result<Vec<ShardId>> {
        let mut shards = Vec::new();
        self.visit(&[SHARD], |_, value| {
            shards.push(decode::<Shard>(value)?.id);
            Ok(())
        })?;
        Ok(shards)
    }

    pub(super) fn publish_shard(&self, id: ShardId) -> Result<()> {
        let key = number_key(SHARD, &id.to_be_bytes());
        if self.exists(&key)? {
            return Err(Error::Conflict);
        }
        let mut batch = WriteBatch::new();
        put(
            &mut batch,
            key,
            &Shard {
                id,
                weight: 1,
                partitions: 0,
            },
        )?;
        self.commit(batch)
    }

    pub(super) fn pending_moves(&self) -> Result<Vec<PartitionMove>> {
        let mut moves = Vec::new();
        self.visit(&[MOVE], |_, value| {
            let Move {
                tenant,
                partition,
                source,
                target,
            } = decode(value)?;
            moves.push(PartitionMove {
                scope: Scope { tenant, partition },
                source,
                target,
            });
            Ok(())
        })?;
        Ok(moves)
    }

    #[cfg(feature = "sqlite-backend")]
    pub(super) fn begin_move(&self, record: &PartitionMove) -> Result<()> {
        let Scope { tenant, partition } = &record.scope;
        if self.partition_shard(tenant, partition)? != record.source
            || record.source == record.target
        {
            return Err(Error::Conflict);
        }
        self.shard(record.target)?;
        let key = key(MOVE, &[tenant, partition]);
        if self.exists(&key)? {
            return Err(Error::Conflict);
        }
        let mut batch = WriteBatch::new();
        put(
            &mut batch,
            key,
            &Move {
                tenant: tenant.clone(),
                partition: partition.clone(),
                source: record.source,
                target: record.target,
            },
        )?;
        self.commit(batch)
    }

    #[cfg(feature = "sqlite-backend")]
    pub(super) fn cut_over(&mut self, record: &PartitionMove) -> Result<()> {
        let Scope { tenant, partition } = &record.scope;
        let mut placement = self.partition(tenant, partition)?.ok_or(Error::Conflict)?;
        if placement.shard != record.source {
            return Err(Error::Conflict);
        }
        let mut src = self.shard(record.source)?;
        let mut dest = self.shard(record.target)?;
        src.partitions = src.partitions.checked_sub(1).ok_or_else(invalid_catalog)?;
        dest.partitions = dest.partitions.checked_add(1).ok_or(Error::Overloaded)?;
        placement.shard = dest.id;
        let mut batch = WriteBatch::new();
        put(&mut batch, key(PARTITION, &[tenant, partition]), &placement)?;
        put(&mut batch, number_key(SHARD, &src.id.to_be_bytes()), &src)?;
        put(&mut batch, number_key(SHARD, &dest.id.to_be_bytes()), &dest)?;
        self.stage_audit(
            &mut batch,
            "partition_move",
            tenant,
            partition,
            &format!("{} to {}", record.source, record.target),
        )?;
        self.commit(batch)
    }

    #[cfg(feature = "sqlite-backend")]
    pub(super) fn finish_move(&self, scope: &Scope) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.delete(key(MOVE, &[&scope.tenant, &scope.partition]));
        self.commit(batch)
    }

    pub(super) fn visit_credential_ids(
        &self,
        tenant: &str,
        partition: Option<&str>,
        mut visit: impl FnMut(String),
    ) -> Result<()> {
        let prefix = match partition {
            Some(partition) => key(SCOPE_CREDENTIAL, &[tenant, partition]),
            None => key(SCOPE_CREDENTIAL, &[tenant]),
        };
        self.visit(&prefix, |_, value| {
            visit(decode(value)?);
            Ok(())
        })
    }

    pub(super) fn credential_page(
        &self,
        tenant: &str,
        partition: &str,
        after: &str,
        limit: u32,
    ) -> Result<CredentialPage> {
        self.partition_shard(tenant, partition)?;
        let snapshot = self.engine.snapshot();
        let rows = page(
            &snapshot,
            &key(SCOPE_CREDENTIAL, &[tenant, partition]),
            Some(key(SCOPE_CREDENTIAL, &[tenant, partition, after])),
            limit as usize + 1,
        )?;
        let mut credentials = Vec::with_capacity(rows.len());
        for (_, value) in rows {
            let credential = self
                .credential(&decode::<String>(&value)?)?
                .ok_or_else(invalid_catalog)?;
            credentials.push(CredentialSummary {
                id: credential.id,
                role: credential.role,
                collection: credential.collection,
                expires_at: credential.expires_at,
                revoked_at: credential.revoked_at,
            });
        }
        let next_after = if credentials.len() > limit as usize {
            credentials.pop();
            credentials.last().map(|credential| credential.id.clone())
        } else {
            None
        };
        Ok(CredentialPage {
            credentials,
            next_after,
        })
    }

    pub(super) fn next_pending_purge(&self) -> Result<Option<String>> {
        self.engine
            .snapshot()
            .scan_prefix(&[PURGE], 1)
            .map_err(map_native)?
            .into_iter()
            .next()
            .map(|(_, value)| decode(&value))
            .transpose()
    }

    pub(super) fn visit_partitions(
        &self,
        tenant: &str,
        mut visit: impl FnMut(String, ShardId) -> Result<()>,
    ) -> Result<()> {
        self.visit(&key(PARTITION, &[tenant]), |_, bytes| {
            let partition: Partition = decode(bytes)?;
            visit(partition.id, partition.shard)
        })
    }

    pub(super) fn begin_purge(&self, tenant: &str) -> Result<()> {
        if !self.exists(&key(TENANT, &[tenant]))? {
            return Err(Error::NotFound);
        }
        let mut batch = WriteBatch::new();
        put(&mut batch, key(PURGE, &[tenant]), tenant)?;
        self.commit(batch)
    }

    pub(super) fn finish_purge(&mut self, tenant: &str) -> Result<()> {
        // Keep authorization fenced until all bounded deletions have committed.
        // The caller purges shard data first. A retry may see fewer partitions,
        // but every partition removed here has already finished its shard purge.
        if !self.exists(&key(PURGE, &[tenant]))? {
            return Err(Error::NotFound);
        }
        if !self
            .engine
            .snapshot()
            .scan_prefix(&key(MOVE, &[tenant]), 1)
            .map_err(map_native)?
            .is_empty()
        {
            return Err(Error::Conflict);
        }
        self.clear_prefix(&key(GRAPH_GRANT, &[tenant]))?;
        let credential_prefix = key(SCOPE_CREDENTIAL, &[tenant]);
        loop {
            let rows = self
                .engine
                .snapshot()
                .scan_prefix(&credential_prefix, SCAN_BATCH)
                .map_err(map_native)?;
            if rows.is_empty() {
                break;
            }
            let mut batch = WriteBatch::new();
            for (scope_key, bytes) in rows {
                let id: String = decode(&bytes)?;
                self.clear_prefix(&key(CHECKPOINT, &[&id]))?;
                if let Some(binding) = self.binding(&id)? {
                    batch.delete(active_key(&binding));
                    batch.delete(key(BINDING, &[&id]));
                }
                batch.delete(key(CREDENTIAL, &[&id]));
                batch.delete(scope_key);
            }
            self.commit(batch)?;
        }
        self.clear_prefix(&key(AGENT, &[tenant]))?;
        let tenant_audit = key(TENANT_AUDIT, &[tenant]);
        loop {
            let rows = self
                .engine
                .snapshot()
                .scan_prefix(&tenant_audit, SCAN_BATCH)
                .map_err(map_native)?;
            if rows.is_empty() {
                break;
            }
            let mut batch = WriteBatch::new();
            for (scoped, bytes) in rows {
                let id: i64 = decode(&bytes)?;
                batch.delete(number_key(AUDIT, &id.to_be_bytes()));
                batch.delete(scoped);
            }
            self.commit(batch)?;
        }
        let partition_prefix = key(PARTITION, &[tenant]);
        loop {
            let rows = self
                .engine
                .snapshot()
                .scan_prefix(&partition_prefix, SCAN_BATCH)
                .map_err(map_native)?;
            if rows.is_empty() {
                break;
            }
            let mut counts = std::collections::BTreeMap::<ShardId, u32>::new();
            let mut batch = WriteBatch::new();
            for (key, bytes) in rows {
                let partition: Partition = decode(&bytes)?;
                *counts.entry(partition.shard).or_default() += 1;
                batch.delete(key);
            }
            for (id, count) in counts {
                let mut shard = self.shard(id)?;
                shard.partitions = shard
                    .partitions
                    .checked_sub(count)
                    .ok_or_else(invalid_catalog)?;
                put(&mut batch, number_key(SHARD, &id.to_be_bytes()), &shard)?;
            }
            self.commit(batch)?;
        }
        let mut batch = WriteBatch::new();
        batch.delete(key(TENANT, &[tenant]));
        batch.delete(key(PURGE, &[tenant]));
        self.stage_audit(&mut batch, "tenant_purge", "", "", "")?;
        self.commit(batch)
    }

    fn clear_prefix(&self, prefix: &[u8]) -> Result<()> {
        loop {
            let rows = self
                .engine
                .snapshot()
                .scan_prefix(prefix, SCAN_BATCH)
                .map_err(map_native)?;
            if rows.is_empty() {
                return Ok(());
            }
            let mut batch = WriteBatch::new();
            for (key, _) in rows {
                batch.delete(key);
            }
            self.commit(batch)?;
        }
    }

    pub(super) fn record_admin(
        &self,
        action: &str,
        tenant: &str,
        resource: &str,
        detail: &str,
    ) -> Result<()> {
        let mut batch = WriteBatch::new();
        self.stage_audit(&mut batch, action, tenant, resource, detail)?;
        self.commit(batch)
    }

    fn stage_audit(
        &self,
        batch: &mut WriteBatch,
        action: &str,
        tenant: &str,
        resource: &str,
        detail: &str,
    ) -> Result<()> {
        self.stage_audits(batch, &[(action, tenant, resource, detail)])
    }

    fn stage_audits(
        &self,
        batch: &mut WriteBatch,
        entries: &[(&str, &str, &str, &str)],
    ) -> Result<()> {
        let mut id: i64 = self.get(AUDIT_HIGH_WATER)?.unwrap_or(0);
        let occurred_at = unix_seconds()? as i64;
        for &(action, tenant, resource, detail) in entries {
            id = id.checked_add(1).ok_or(Error::Overloaded)?;
            let entry = Audit {
                id,
                occurred_at,
                action: action.to_owned(),
                tenant: tenant.to_owned(),
                resource: resource.to_owned(),
                detail: detail.to_owned(),
            };
            put_audit(batch, &entry)?;
        }
        put(batch, AUDIT_HIGH_WATER.to_vec(), &id)
    }

    pub(super) fn audit_entries(&self, after: i64, limit: u32) -> Result<Vec<AuditEntry>> {
        let start = number_key(AUDIT, &after.max(0).to_be_bytes());
        page(
            &self.engine.snapshot(),
            &[AUDIT],
            Some(start),
            limit as usize,
        )?
        .into_iter()
        .map(|(_, bytes)| decode::<Audit>(&bytes).map(Into::into))
        .collect()
    }

    fn shard(&self, id: ShardId) -> Result<Shard> {
        self.get(&number_key(SHARD, &id.to_be_bytes()))?
            .ok_or(Error::NotFound)
    }

    pub(super) fn set_weight(&mut self, id: ShardId, weight: u32) -> Result<()> {
        if !(1..=100).contains(&weight) {
            return Err(Error::Invalid("shard weight must be 1–100"));
        }
        let mut shard = self.shard(id)?;
        shard.weight = weight;
        let mut batch = WriteBatch::new();
        put(&mut batch, number_key(SHARD, &id.to_be_bytes()), &shard)?;
        self.stage_audit(
            &mut batch,
            "shard_weight",
            "",
            &id.to_string(),
            &weight.to_string(),
        )?;
        self.commit(batch)
    }

    pub(super) fn placement(&self) -> Result<Vec<ShardPlacement>> {
        let mut out = Vec::new();
        self.visit(&[SHARD], |_, bytes| {
            let Shard {
                id,
                weight,
                partitions,
            } = decode(bytes)?;
            out.push(ShardPlacement {
                shard: id,
                weight,
                partitions,
            });
            Ok(())
        })?;
        Ok(out)
    }

    pub(super) fn agent_token_issued(
        &self,
        credential: &str,
        scopes: &str,
        expires_at: u64,
    ) -> Result<()> {
        let route = self.authenticate_id(credential)?;
        let detail = serde_json::to_string(&serde_json::json!({
            "scopes": scopes.split_ascii_whitespace().collect::<Vec<_>>(),
            "expires_at": expires_at,
        }))?;
        self.record_admin("agent_token_issue", &route.tenant, credential, &detail)
    }

    pub(super) fn provision(&mut self, tenant: &str) -> Result<(ShardId, String)> {
        let tenant_key = key(TENANT, &[tenant]);
        if self.exists(&tenant_key)? {
            return Err(Error::Conflict);
        }
        let mut batch = WriteBatch::new();
        put(&mut batch, tenant_key, tenant)?;
        self.insert_partition(batch, tenant, DEFAULT_PARTITION, None)
    }

    pub(super) fn provision_partition(
        &mut self,
        tenant: &str,
        partition: &str,
        user: &str,
    ) -> Result<(ShardId, String)> {
        if !self.exists(&key(TENANT, &[tenant]))? || self.exists(&key(PURGE, &[tenant]))? {
            return Err(Error::NotFound);
        }
        self.insert_partition(WriteBatch::new(), tenant, partition, Some(user))
    }

    fn insert_partition(
        &self,
        mut batch: WriteBatch,
        tenant: &str,
        partition: &str,
        user: Option<&str>,
    ) -> Result<(ShardId, String)> {
        if self.partition(tenant, partition)?.is_some() {
            return Err(Error::Conflict);
        }
        let mut selected: Option<Shard> = None;
        self.visit(&[SHARD], |_, value| {
            let shard: Shard = decode(value)?;
            if shard.weight == 0 {
                return Err(invalid_catalog());
            }
            if selected.as_ref().is_none_or(|best| {
                u64::from(shard.partitions) * u64::from(best.weight)
                    < u64::from(best.partitions) * u64::from(shard.weight)
            }) {
                selected = Some(shard);
            }
            Ok(())
        })?;
        let mut shard = selected.ok_or(Error::NotFound)?;
        let (credential, token) =
            self.new_credential(tenant, partition, Role::Writer, None, None)?;
        put(
            &mut batch,
            key(PARTITION, &[tenant, partition]),
            &Partition {
                tenant: tenant.to_owned(),
                id: partition.to_owned(),
                user: user.map(str::to_owned),
                shard: shard.id,
                key_hash: credential.key_hash,
            },
        )?;
        shard.partitions = shard.partitions.checked_add(1).ok_or(Error::Overloaded)?;
        put(
            &mut batch,
            number_key(SHARD, &shard.id.to_be_bytes()),
            &shard,
        )?;
        put_credential(&mut batch, &credential)?;
        self.commit(batch)?;
        Ok((shard.id, token))
    }

    pub(super) fn authenticate(&self, hash: [u8; 32]) -> Result<Route> {
        let id = hex::encode(&hash[..16]);
        let credential = self.credential(&id)?.ok_or(Error::Unauthorized)?;
        // IDs contain only the first half of the digest. The full digest remains
        // the authority. Fold differences before testing the equality.
        let difference = credential
            .key_hash
            .iter()
            .zip(hash)
            .fold(0, |diff, (left, right)| diff | (left ^ right));
        if difference != 0 {
            return Err(Error::Unauthorized);
        }
        self.route(credential)
    }

    pub(super) fn authenticate_id(&self, id: &str) -> Result<Route> {
        self.route(self.credential(id)?.ok_or(Error::Unauthorized)?)
    }

    fn route(&self, credential: Credential) -> Result<Route> {
        let Credential {
            id,
            tenant,
            partition,
            role,
            collection,
            expires_at,
            revoked_at,
            ..
        } = credential;
        let now = unix_seconds()?;
        if revoked_at.is_some()
            || expires_at.is_some_and(|expiry| expiry <= now)
            || self.exists(&key(PURGE, &[&tenant]))?
        {
            return Err(Error::Unauthorized);
        }
        let placement = self
            .partition(&tenant, &partition)?
            .ok_or(Error::Unauthorized)?;
        let agent_id = if let Some(binding) = self.binding(&id)? {
            let identity = self
                .get::<super::agent_identity::AgentIdentity>(&key(
                    AGENT,
                    &[&tenant, &partition, &binding.agent_id],
                ))?
                .ok_or(Error::Unauthorized)?;
            if identity.disabled_at.is_some()
                || binding.tenant != tenant
                || binding.partition != partition
            {
                return Err(Error::Unauthorized);
            }
            Some(binding.agent_id)
        } else {
            None
        };
        Ok(Route {
            tenant,
            partition,
            user: placement.user,
            shard: placement.shard,
            grant: Grant {
                id,
                agent_id,
                role,
                collection,
                expires_at,
            },
        })
    }

    fn credential(&self, id: &str) -> Result<Option<Credential>> {
        self.get(&key(CREDENTIAL, &[id]))
    }

    fn binding(&self, id: &str) -> Result<Option<AgentBinding>> {
        self.get(&key(BINDING, &[id]))
    }

    fn partition(&self, tenant: &str, partition: &str) -> Result<Option<Partition>> {
        self.get(&key(PARTITION, &[tenant, partition]))
    }

    fn require_active_partition(&self, tenant: &str, partition: &str) -> Result<()> {
        if self.exists(&key(PURGE, &[tenant]))? {
            return Err(Error::NotFound);
        }
        self.partition_shard(tenant, partition)?;
        Ok(())
    }

    fn new_credential(
        &self,
        tenant: &str,
        partition: &str,
        role: Role,
        collection: Option<&str>,
        expires_at: Option<u64>,
    ) -> Result<(Credential, String)> {
        let api_key = hex::encode(random_bytes::<32>()?);
        let key_hash = Sha256::digest(api_key.as_bytes()).into();
        let id = credential_id(&key_hash);
        if self.exists(&key(CREDENTIAL, &[&id]))? {
            return Err(Error::Conflict);
        }
        Ok((
            Credential {
                id,
                tenant: tenant.to_owned(),
                partition: partition.to_owned(),
                key_hash,
                role,
                collection: collection.map(str::to_owned),
                expires_at,
                revoked_at: None,
            },
            api_key,
        ))
    }

    fn stage_issue(
        &self,
        batch: &mut WriteBatch,
        scope: &Scope,
        role: Role,
        collection: Option<&str>,
        ttl_secs: u64,
    ) -> Result<IssuedCredential> {
        self.require_active_partition(&scope.tenant, &scope.partition)?;
        let expires_at = unix_seconds()?
            .checked_add(ttl_secs)
            .ok_or(Error::Invalid("invalid credential expiry"))?;
        let (credential, api_key) = self.new_credential(
            &scope.tenant,
            &scope.partition,
            role,
            collection,
            Some(expires_at),
        )?;
        put_credential(batch, &credential)?;
        Ok(IssuedCredential {
            id: credential.id,
            api_key,
            expires_at,
        })
    }

    pub(super) fn issue(
        &mut self,
        tenant: &str,
        partition: &str,
        role: Role,
        collection: Option<&str>,
        ttl_secs: u64,
    ) -> Result<IssuedCredential> {
        let mut batch = WriteBatch::new();
        let scope = Scope {
            tenant: tenant.to_owned(),
            partition: partition.to_owned(),
        };
        let issued = self.stage_issue(&mut batch, &scope, role, collection, ttl_secs)?;
        self.stage_audit(
            &mut batch,
            "credential_issue",
            tenant,
            &issued.id,
            role.as_str(),
        )?;
        self.commit(batch)?;
        Ok(issued)
    }

    fn stage_revoke(
        &self,
        batch: &mut WriteBatch,
        credential: &mut Credential,
        now: u64,
    ) -> Result<()> {
        if credential.revoked_at.is_none() {
            credential.revoked_at = Some(now);
            put_credential(batch, credential)?;
            if let Some(binding) = self.binding(&credential.id)? {
                batch.delete(active_key(&binding));
            }
        }
        Ok(())
    }

    pub(super) fn revoke(&mut self, id: &str) -> Result<()> {
        let mut credential = self.credential(id)?.ok_or(Error::NotFound)?;
        let mut batch = WriteBatch::new();
        self.stage_revoke(&mut batch, &mut credential, unix_seconds()?)?;
        self.stage_audit(&mut batch, "credential_revoke", &credential.tenant, id, "")?;
        self.commit(batch)
    }

    pub(super) fn signing_key(&self) -> Result<[u8; 32]> {
        self.engine
            .get(SIGNING_KEY)
            .map_err(map_native)?
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(invalid_catalog)
    }

    pub(super) fn partitions(&self, tenant: &str, after: &str) -> Result<Vec<(String, ShardId)>> {
        page(
            &self.engine.snapshot(),
            &key(PARTITION, &[tenant]),
            Some(key(PARTITION, &[tenant, after])),
            32,
        )?
        .into_iter()
        .map(|(_, bytes)| decode::<Partition>(&bytes).map(|row| (row.id, row.shard)))
        .collect()
    }

    pub(super) fn partition_shard(&self, tenant: &str, partition: &str) -> Result<ShardId> {
        self.partition(tenant, partition)?
            .map(|partition| partition.shard)
            .ok_or(Error::NotFound)
    }

    #[cfg(feature = "native-multimodel")]
    pub(super) fn set_graph_catalog_access(
        &mut self,
        tenant: &str,
        credential: &str,
        partition: &str,
        collection: &str,
        allow: bool,
    ) -> Result<()> {
        let key = key(GRAPH_GRANT, &[tenant, credential, partition, collection]);
        let mut batch = WriteBatch::new();
        if allow {
            let now = unix_seconds()?;
            let grant = self
                .credential(credential)?
                .filter(|grant| {
                    grant.tenant == tenant
                        && grant
                            .collection
                            .as_deref()
                            .is_none_or(|value| value == collection)
                        && grant.revoked_at.is_none()
                        && grant.expires_at.is_none_or(|expiry| expiry > now)
                })
                .ok_or(Error::NotFound)?;
            self.require_active_partition(tenant, partition)?;
            if self.exists(&key)? {
                return Ok(());
            }
            put(
                &mut batch,
                key,
                &GraphGrant {
                    tenant: grant.tenant,
                    credential: grant.id,
                    partition: partition.to_owned(),
                    collection: collection.to_owned(),
                },
            )?;
        } else if self.exists(&key)? {
            batch.delete(key);
        } else {
            return Ok(());
        }
        self.stage_audit(
            &mut batch,
            if allow {
                "graph_catalog_grant"
            } else {
                "graph_catalog_revoke"
            },
            tenant,
            credential,
            &serde_json::to_string(&(partition, collection))?,
        )?;
        self.commit(batch)
    }

    #[cfg(feature = "native-multimodel")]
    pub(super) fn check_graph_catalog_access(
        &self,
        tenant: &str,
        credential: &str,
        partitions: &[String],
        collection: &str,
    ) -> Result<()> {
        for partition in partitions {
            if !self.exists(&key(
                GRAPH_GRANT,
                &[tenant, credential, partition, collection],
            ))? {
                return Err(Error::Forbidden);
            }
        }
        Ok(())
    }

    pub(super) fn checkpoint(
        &self,
        credential: &str,
        consumer: &str,
        filter_hash: &str,
    ) -> Result<Option<StreamCursor>> {
        match self.get::<SavedCheckpoint>(&key(CHECKPOINT, &[credential, consumer]))? {
            Some(saved) if saved.filter_hash == filter_hash => Ok(Some(saved.cursor)),
            Some(_) => Err(Error::Conflict),
            None => Ok(None),
        }
    }

    pub(super) fn save_checkpoint(
        &self,
        credential: &str,
        consumer: &str,
        filter_hash: &str,
        cursor: &StreamCursor,
    ) -> Result<(StreamCursor, String)> {
        let previous = self.checkpoint(credential, consumer, filter_hash)?;
        if previous.is_none() {
            let count = self
                .engine
                .snapshot()
                .scan_prefix(&key(CHECKPOINT, &[credential]), 128)
                .map_err(map_native)?
                .len();
            if count >= 128 {
                return Err(Error::Overloaded);
            }
        }
        if self.credential(credential)?.is_none() {
            return Err(Error::Unauthorized);
        }
        let cursor = previous
            .filter(|old| old.stream_id == cursor.stream_id && old.sequence >= cursor.sequence)
            .unwrap_or_else(|| cursor.clone());
        let nonce = hex::encode(random_bytes::<16>()?);
        let mut batch = WriteBatch::new();
        put(
            &mut batch,
            key(CHECKPOINT, &[credential, consumer]),
            &SavedCheckpoint {
                credential: credential.to_owned(),
                consumer: consumer.to_owned(),
                filter_hash: filter_hash.to_owned(),
                cursor: cursor.clone(),
                nonce: Some(nonce.clone()),
            },
        )?;
        self.commit(batch)?;
        Ok((cursor, nonce))
    }

    pub(super) fn consume_resume(
        &self,
        credential: &str,
        consumer: &str,
        filter_hash: &str,
        nonce: &str,
    ) -> Result<()> {
        let key = key(CHECKPOINT, &[credential, consumer]);
        let mut saved: SavedCheckpoint = self.get(&key)?.ok_or(Error::Unauthorized)?;
        if saved.filter_hash != filter_hash || saved.nonce.as_deref() != Some(nonce) {
            return Err(Error::Unauthorized);
        }
        saved.nonce = None;
        let mut batch = WriteBatch::new();
        put(&mut batch, key, &saved)?;
        self.commit(batch)
    }

    fn visit(
        &self,
        prefix: &[u8],
        mut visitor: impl FnMut(&[u8], &[u8]) -> Result<()>,
    ) -> Result<()> {
        let snapshot = self.engine.snapshot();
        let mut after = None;
        loop {
            let rows = page(&snapshot, prefix, after, SCAN_BATCH)?;
            if rows.is_empty() {
                return Ok(());
            }
            for (key, value) in &rows {
                visitor(key, value)?;
            }
            after = rows.into_iter().last().map(|(key, _)| key);
        }
    }
}

fn config(budget: Option<Arc<MemoryBudget>>) -> Config {
    Config {
        memory_budget: budget.or_else(|| Some(Arc::new(MemoryBudget::new(16 * 1024 * 1024)))),
        cache_pages: 128,
        dirty_cache_pages: 32,
        max_pending_bytes: 2 * 1024 * 1024,
        max_queue: 16,
        per_tenant_queue: 16,
        max_snapshot_retained_pages: 2048,
        checkpoint_bytes: 4 * 1024 * 1024,
        ..Config::default()
    }
}

fn credential_id(hash: &[u8; 32]) -> String {
    hex::encode(&hash[..16])
}

fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|_| Error::Random)?;
    Ok(bytes)
}

fn invalid_catalog() -> Error {
    Error::Layout("native catalog metadata is invalid".into())
}

fn key(tag: u8, components: &[&str]) -> Vec<u8> {
    let mut key = vec![tag];
    for component in components {
        // Public identifiers reject NUL. Escape it anyway to keep transferred
        // legacy component strings unambiguous without sacrificing byte order.
        for byte in component.bytes() {
            key.push(byte);
            if byte == 0 {
                key.push(255);
            }
        }
        key.extend_from_slice(&[0, 0]);
    }
    key
}

fn number_key(tag: u8, number: &[u8]) -> Vec<u8> {
    let mut key = vec![tag];
    key.extend_from_slice(number);
    key
}

fn page(
    snapshot: &Snapshot,
    prefix: &[u8],
    after: Option<Vec<u8>>,
    limit: usize,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut end = prefix.to_vec();
    let pos = end
        .iter()
        .rposition(|byte| *byte < 255)
        .ok_or_else(invalid_catalog)?;
    end.truncate(pos + 1);
    end[pos] += 1;
    let start = after.map(|mut after| {
        after.push(0);
        after
    });
    snapshot
        .range(Some(start.as_deref().unwrap_or(prefix)), Some(&end), limit)
        .map_err(map_native)
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|_| invalid_catalog())
}

fn put<T: Serialize + ?Sized>(batch: &mut WriteBatch, key: Vec<u8>, row: &T) -> Result<()> {
    batch.put(key, serde_json::to_vec(row)?);
    Ok(())
}

fn put_credential(batch: &mut WriteBatch, credential: &Credential) -> Result<()> {
    put(batch, key(CREDENTIAL, &[&credential.id]), credential)?;
    put(
        batch,
        key(
            SCOPE_CREDENTIAL,
            &[&credential.tenant, &credential.partition, &credential.id],
        ),
        &credential.id,
    )
}

fn active_key(binding: &AgentBinding) -> Vec<u8> {
    key(
        ACTIVE_AGENT_CREDENTIAL,
        &[
            &binding.tenant,
            &binding.partition,
            &binding.agent_id,
            &binding.credential,
        ],
    )
}

fn put_audit(batch: &mut WriteBatch, entry: &Audit) -> Result<()> {
    put(batch, number_key(AUDIT, &entry.id.to_be_bytes()), entry)?;
    if !entry.tenant.is_empty() {
        put(batch, tenant_audit_key(&entry.tenant, entry.id), &entry.id)?;
    }
    Ok(())
}

fn tenant_audit_key(tenant: &str, id: i64) -> Vec<u8> {
    let mut key = key(TENANT_AUDIT, &[tenant]);
    key.extend_from_slice(&id.to_be_bytes());
    key
}

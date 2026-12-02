use std::sync::atomic::Ordering;

use super::{ActiveGrants, Database, RouteCache, validate_name};
use crate::{
    AgentIdentity, AgentIdentityPage, Error, IssuedCredential, Result, Role, ShardId,
    WritePriority, storage::Scope,
};

fn identity_scope(tenant: String, partition: String) -> Result<Scope> {
    validate_name(&tenant)?;
    validate_name(&partition)?;
    Ok(Scope { tenant, partition })
}

pub(super) fn invalidate_keys(
    ids: &[String],
    grants: &ActiveGrants,
    routes: &RouteCache,
    revoked: &tokio::sync::watch::Sender<()>,
) {
    if ids.is_empty() {
        return;
    }
    {
        let mut grants = grants.lock().expect("active grants mutex poisoned");
        for id in ids {
            if let Some(live) = grants.remove(id).and_then(|grant| grant.upgrade()) {
                live.store(false, Ordering::Release);
            }
        }
    }
    routes.lock().expect("route cache mutex poisoned").clear();
    revoked.send_replace(());
}

impl Database {
    /// Create a partition-local identity. Adoption keeps the legacy private namespace.
    pub async fn create_agent_identity(
        &self,
        tenant: String,
        partition: String,
        adopt: Option<String>,
    ) -> Result<AgentIdentity> {
        let _admission = self.admit()?;
        let scope = identity_scope(tenant, partition)?;
        if let Some(credential) = adopt.as_deref() {
            validate_name(credential)?;
        }
        self.catalog
            .call_mutation(move |catalog| catalog.create_agent_identity(scope, adopt))
            .await
    }

    /// List a page of agent identity metadata as the local owner.
    pub async fn agent_identities(
        &self,
        tenant: String,
        partition: String,
        after: Option<String>,
        limit: u32,
    ) -> Result<AgentIdentityPage> {
        let _admission = self.admit()?;
        let scope = identity_scope(tenant, partition)?;
        if let Some(after) = after.as_deref() {
            validate_name(after)?;
        }
        if !(1..=64).contains(&limit) {
            return Err(Error::Invalid("identity page size must be 1 to 64"));
        }
        self.catalog
            .call(move |catalog| {
                catalog.agent_identities(scope, after.as_deref().unwrap_or_default(), limit)
            })
            .await
    }

    /// Issue a new key for a registered identity without changing its memory namespace.
    pub async fn issue_agent_identity_credential(
        &self,
        tenant: String,
        partition: String,
        id: String,
        role: Role,
        collection: Option<String>,
        ttl_secs: u64,
    ) -> Result<IssuedCredential> {
        let _admission = self.admit()?;
        let scope = identity_scope(tenant, partition)?;
        validate_name(&id)?;
        if let Some(collection) = collection.as_deref() {
            validate_name(collection)?;
        }
        if role == Role::TenantReader {
            return Err(Error::Invalid(
                "agent identity keys must be limited to one partition",
            ));
        }
        if !(1..=2_592_000).contains(&ttl_secs) {
            return Err(Error::Invalid("credential TTL must be 1 second to 30 days"));
        }
        let grants = self.active_grants.clone();
        let routes = self.route_cache.clone();
        let revoked = self.revoked.clone();
        self.catalog
            .call_mutation(move |catalog| {
                let (issued, expired) = catalog.issue_agent_identity_credential(
                    scope,
                    &id,
                    role,
                    collection.as_deref(),
                    ttl_secs,
                )?;
                invalidate_keys(&expired, &grants, &routes, &revoked);
                Ok(issued)
            })
            .await
    }

    /// Disable or re-enable a registered identity. Disabling revokes its keys permanently.
    pub async fn set_agent_identity_enabled(
        &self,
        tenant: String,
        partition: String,
        id: String,
        enabled: bool,
    ) -> Result<()> {
        let _admission = self.admit()?;
        let scope = identity_scope(tenant, partition)?;
        validate_name(&id)?;
        let grants = self.active_grants.clone();
        let routes = self.route_cache.clone();
        let revoked = self.revoked.clone();
        self.catalog
            .call_mutation(move |catalog| {
                let affected = catalog.set_agent_identity_enabled(scope, &id, enabled)?;
                invalidate_keys(&affected, &grants, &routes, &revoked);
                Ok(())
            })
            .await
    }

    /// Whether this database can schedule physical deletion of expired agent memories.
    pub fn supports_agent_memory_retention(&self) -> bool {
        !self.native_storage
    }

    /// Remove at most `limit` expired agent memories from one SQLite shard.
    pub async fn sweep_expired_agent_memory(&self, shard: ShardId, limit: u32) -> Result<usize> {
        self.require_sqlite_maintenance()?;
        if !(1..=128).contains(&limit) {
            return Err(Error::Invalid("agent memory sweep limit must be 1 to 128"));
        }
        let lease = self
            .shards
            .get(&shard)
            .ok_or(Error::NotFound)?
            .lease(self.admit()?)
            .await?;
        let bytes = 1024 + 32 * limit;
        let bulk = lease
            .bulk_bytes
            .clone()
            .try_acquire_many_owned(bytes)
            .map_err(|_| lease.writer.reject_byte_budget())?;
        let total = lease
            .write_bytes
            .clone()
            .try_acquire_many_owned(bytes)
            .map_err(|_| lease.writer.reject_byte_budget())?;
        lease
            .writer
            .call(
                String::new(),
                WritePriority::Bulk,
                total,
                Some(bulk),
                move |writer| {
                    writer.sweep_expired_agent_memory(crate::agent_retention::now_ms()?, limit)
                },
            )
            .await
    }
}

#[cfg(feature = "native-storage")]
impl super::Tenant<'_> {
    pub(super) async fn run_native_agent_memory(
        &self,
        request: crate::MemoryRequest,
    ) -> Result<crate::MemoryResult> {
        use crate::{
            MemoryRequest, MemoryResult,
            agent_retention::{expiry, now_ms},
        };

        let records = match &request {
            MemoryRequest::Insert { entries, .. }
            | MemoryRequest::Replace { entries, .. }
            | MemoryRequest::Upsert { entries, .. } => entries.as_slice(),
            _ => &[],
        };
        if records.iter().any(|entry| expiry(&entry.text).is_some()) {
            return Err(Error::Invalid(
                "agent memory retention requires SQLite shards",
            ));
        }
        if !records.is_empty() {
            // Layout conversion preserves memory metadata. A native write must
            // respect imported deadlines even though this backend cannot schedule them.
            let MemoryResult::Records { entries } = self
                .run_memory(MemoryRequest::Get {
                    collection: request.collection().into(),
                    ids: records.iter().map(|entry| entry.id.clone()).collect(),
                })
                .await?
            else {
                return Err(Error::WorkerStopped);
            };
            if entries.iter().any(|entry| expiry(&entry.text).is_some()) {
                return Err(Error::Invalid(
                    "editing retained agent memory requires SQLite shards",
                ));
            }
        }
        let read = request.is_read();
        let mut result = self.run_memory(request).await?;
        if read {
            let now = now_ms()?;
            match &mut result {
                MemoryResult::Records { entries } => {
                    entries.retain(|entry| expiry(&entry.text).is_none_or(|until| until > now))
                }
                MemoryResult::Matches { hits } => {
                    hits.retain(|hit| expiry(&hit.text).is_none_or(|until| until > now))
                }
                _ => {}
            }
        }
        Ok(result)
    }
}

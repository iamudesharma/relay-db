use std::path::{Path, PathBuf};

use crate::{
    Error, IssuedCredential, Result, Role, ShardId, StreamCursor, credentials::Grant,
    rebalance::PartitionMove, storage::Scope,
};

#[path = "agent_identity.rs"]
pub(crate) mod agent_identity;
#[cfg(feature = "native-storage")]
mod native;
#[cfg(feature = "native-storage")]
mod records;
#[cfg(feature = "sqlite-backend")]
mod sqlite;

use agent_identity::{AgentIdentity, AgentIdentityPage};

#[cfg(feature = "sqlite-backend")]
pub(crate) const APPLICATION_ID: u32 = 0x52444341;
#[cfg(feature = "sqlite-backend")]
pub(crate) const SCHEMA_VERSION: u32 = 8;
pub(crate) const CATALOG_NATIVE_FILE: &str = "catalog.native";

pub(crate) struct Catalog(Backend);

enum Backend {
    #[cfg(feature = "sqlite-backend")]
    Sqlite(sqlite::SqliteCatalog),
    #[cfg(feature = "native-storage")]
    Native(native::NativeCatalog),
    #[cfg(not(any(feature = "sqlite-backend", feature = "native-storage")))]
    Unavailable,
}

#[derive(Clone)]
pub(crate) struct Route {
    pub tenant: String,
    pub partition: String,
    pub user: Option<String>,
    pub shard: ShardId,
    pub grant: Grant,
}

macro_rules! dispatch {
    ($backend:expr, $operation:ident($($arg:expr),*)) => {
        match $backend {
            #[cfg(feature = "sqlite-backend")]
            Backend::Sqlite(catalog) => catalog.$operation($($arg),*),
            #[cfg(feature = "native-storage")]
            Backend::Native(catalog) => {
                catalog.ensure_available()?;
                catalog.$operation($($arg),*)
            },
            #[cfg(not(any(feature = "sqlite-backend", feature = "native-storage")))]
            Backend::Unavailable => {
                let _ = ($($arg,)*);
                Err(Error::Invalid("this build contains no storage backend"))
            }
        }
    };
}

impl Catalog {
    pub fn open(root: &Path, native: bool) -> Result<Self> {
        #[cfg(feature = "native-storage")]
        if native {
            return Self::open_native_with_budget(root, None);
        }
        #[cfg(feature = "sqlite-backend")]
        let has_native_catalog = Self::check_format_conflict(root)?;
        #[cfg(feature = "sqlite-backend")]
        if !native {
            if has_native_catalog {
                return Err(Error::Layout(
                    "native catalog requires the native backend or offline conversion".into(),
                ));
            }
            let catalog = Self(Backend::Sqlite(sqlite::SqliteCatalog::open(root)?));
            catalog.root_identity()?;
            return Ok(catalog);
        }
        let _ = (root, native);
        Err(Error::Invalid(
            "selected storage backend is absent from this build",
        ))
    }

    #[cfg(feature = "native-storage")]
    pub fn open_native_with_budget(
        root: &Path,
        budget: Option<std::sync::Arc<relay_storage_native::MemoryBudget>>,
    ) -> Result<Self> {
        Self::check_format_conflict(root)?;
        let catalog = Self(Backend::Native(native::NativeCatalog::open(root, budget)?));
        catalog.root_identity()?;
        Ok(catalog)
    }

    fn check_format_conflict(root: &Path) -> Result<bool> {
        let has_native_catalog = root.join(CATALOG_NATIVE_FILE).try_exists()?;
        if has_native_catalog && root.join("catalog.db").try_exists()? {
            return Err(Error::Layout(
                "multiple catalog formats exist in the database root".into(),
            ));
        }
        Ok(has_native_catalog)
    }

    pub fn is_native(&self) -> bool {
        match &self.0 {
            #[cfg(feature = "native-storage")]
            Backend::Native(_) => true,
            #[cfg(any(feature = "sqlite-backend", not(feature = "native-storage")))]
            _ => false,
        }
    }

    #[cfg(feature = "native-storage")]
    pub fn backup_native(&self, archive_file: &Path) -> Result<relay_storage_native::BackupInfo> {
        match &self.0 {
            Backend::Native(catalog) => catalog.backup(archive_file),
            #[cfg(feature = "sqlite-backend")]
            Backend::Sqlite(_) => Err(Error::Invalid("backup requires the native catalog")),
        }
    }

    #[cfg(feature = "native-storage")]
    pub fn restore_native(
        archive_file: &Path,
        root: &Path,
    ) -> Result<relay_storage_native::BackupInfo> {
        native::NativeCatalog::restore(archive_file, root)
    }

    #[cfg(all(feature = "sqlite-backend", feature = "native-storage"))]
    pub fn transfer_to(&self, target: &mut Self) -> Result<()> {
        match (&self.0, &mut target.0) {
            (Backend::Sqlite(source), Backend::Native(target)) => target.import_from(source),
            (Backend::Native(source), Backend::Sqlite(target)) => target.import_from(source),
            _ => Err(Error::Invalid(
                "catalog transfer requires different storage backends",
            )),
        }
    }

    #[cfg(feature = "native-storage")]
    pub fn validate_native(&self) -> Result<()> {
        match &self.0 {
            Backend::Native(catalog) => catalog.validate(),
            #[cfg(feature = "sqlite-backend")]
            Backend::Sqlite(_) => Err(Error::Invalid("validation requires the native catalog")),
        }
    }

    pub fn root_identity(&self) -> Result<[u8; 16]> {
        dispatch!(&self.0, root_identity())
    }

    pub fn recovery_fence(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicBool>> {
        match &self.0 {
            #[cfg(feature = "native-storage")]
            Backend::Native(catalog) => Some(catalog.recovery_fence()),
            #[cfg(any(feature = "sqlite-backend", not(feature = "native-storage")))]
            _ => None,
        }
    }

    #[cfg(feature = "native-storage")]
    pub fn rotate_signing_key(&self) -> Result<()> {
        dispatch!(&self.0, rotate_signing_key())
    }

    pub fn shard_ids(&self) -> Result<Vec<ShardId>> {
        dispatch!(&self.0, shard_ids())
    }
    pub fn publish_shard(&self, id: ShardId) -> Result<()> {
        dispatch!(&self.0, publish_shard(id))
    }
    pub fn pending_moves(&self) -> Result<Vec<PartitionMove>> {
        dispatch!(&self.0, pending_moves())
    }
    #[cfg(feature = "sqlite-backend")]
    pub fn begin_move(&self, record: &PartitionMove) -> Result<()> {
        dispatch!(&self.0, begin_move(record))
    }
    #[cfg(feature = "sqlite-backend")]
    pub fn cut_over(&mut self, record: &PartitionMove) -> Result<()> {
        dispatch!(&mut self.0, cut_over(record))
    }
    #[cfg(feature = "sqlite-backend")]
    pub fn finish_move(&self, scope: &Scope) -> Result<()> {
        dispatch!(&self.0, finish_move(scope))
    }
    #[cfg(feature = "sqlite-backend")]
    pub fn credential_ids(&self, tenant: &str, partition: Option<&str>) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        self.visit_credential_ids(tenant, partition, |id| ids.push(id))?;
        Ok(ids)
    }
    pub fn visit_credential_ids(
        &self,
        tenant: &str,
        partition: Option<&str>,
        visit: impl FnMut(String),
    ) -> Result<()> {
        dispatch!(&self.0, visit_credential_ids(tenant, partition, visit))
    }
    pub fn credential_page(
        &self,
        tenant: &str,
        partition: &str,
        after: &str,
        limit: u32,
    ) -> Result<crate::CredentialPage> {
        dispatch!(&self.0, credential_page(tenant, partition, after, limit))
    }
    pub fn next_pending_purge(&self) -> Result<Option<String>> {
        dispatch!(&self.0, next_pending_purge())
    }
    pub fn visit_partitions(
        &self,
        tenant: &str,
        visit: impl FnMut(String, ShardId) -> Result<()>,
    ) -> Result<()> {
        dispatch!(&self.0, visit_partitions(tenant, visit))
    }
    pub fn begin_purge(&self, tenant: &str) -> Result<()> {
        dispatch!(&self.0, begin_purge(tenant))
    }
    pub fn finish_purge(&mut self, tenant: &str) -> Result<()> {
        dispatch!(&mut self.0, finish_purge(tenant))
    }
    pub fn record_admin(
        &self,
        action: &str,
        tenant: &str,
        resource: &str,
        detail: &str,
    ) -> Result<()> {
        dispatch!(&self.0, record_admin(action, tenant, resource, detail))
    }
    pub fn set_weight(&mut self, shard: ShardId, weight: u32) -> Result<()> {
        dispatch!(&mut self.0, set_weight(shard, weight))
    }
    pub fn placement(&self) -> Result<Vec<crate::ShardPlacement>> {
        dispatch!(&self.0, placement())
    }
    pub fn agent_token_issued(
        &self,
        credential: &str,
        scopes: &str,
        expires_at: u64,
    ) -> Result<()> {
        dispatch!(&self.0, agent_token_issued(credential, scopes, expires_at))
    }
    pub fn audit_entries(&self, after: i64, limit: u32) -> Result<Vec<crate::AuditEntry>> {
        dispatch!(&self.0, audit_entries(after, limit))
    }
    pub fn provision(&mut self, tenant: &str) -> Result<(ShardId, String)> {
        dispatch!(&mut self.0, provision(tenant))
    }
    pub fn provision_partition(
        &mut self,
        tenant: &str,
        partition: &str,
        user: &str,
    ) -> Result<(ShardId, String)> {
        dispatch!(&mut self.0, provision_partition(tenant, partition, user))
    }
    pub fn authenticate(&self, hash: [u8; 32]) -> Result<Route> {
        dispatch!(&self.0, authenticate(hash))
    }
    pub fn authenticate_id(&self, id: &str) -> Result<Route> {
        dispatch!(&self.0, authenticate_id(id))
    }
    pub fn issue(
        &mut self,
        tenant: &str,
        partition: &str,
        role: Role,
        collection: Option<&str>,
        ttl_secs: u64,
    ) -> Result<IssuedCredential> {
        dispatch!(
            &mut self.0,
            issue(tenant, partition, role, collection, ttl_secs)
        )
    }
    pub fn revoke(&mut self, id: &str) -> Result<()> {
        dispatch!(&mut self.0, revoke(id))
    }
    pub fn signing_key(&self) -> Result<[u8; 32]> {
        dispatch!(&self.0, signing_key())
    }
    pub fn partitions(&self, tenant: &str, after: &str) -> Result<Vec<(String, ShardId)>> {
        dispatch!(&self.0, partitions(tenant, after))
    }
    pub fn partition_shard(&self, tenant: &str, partition: &str) -> Result<ShardId> {
        dispatch!(&self.0, partition_shard(tenant, partition))
    }
    #[cfg(feature = "native-multimodel")]
    pub fn set_graph_catalog_access(
        &mut self,
        tenant: &str,
        credential: &str,
        partition: &str,
        collection: &str,
        allow: bool,
    ) -> Result<()> {
        dispatch!(
            &mut self.0,
            set_graph_catalog_access(tenant, credential, partition, collection, allow)
        )
    }
    #[cfg(feature = "native-multimodel")]
    pub fn check_graph_catalog_access(
        &self,
        tenant: &str,
        credential: &str,
        partitions: &[String],
        collection: &str,
    ) -> Result<()> {
        dispatch!(
            &self.0,
            check_graph_catalog_access(tenant, credential, partitions, collection)
        )
    }
    pub fn checkpoint(
        &self,
        credential: &str,
        consumer: &str,
        filter_hash: &str,
    ) -> Result<Option<StreamCursor>> {
        dispatch!(&self.0, checkpoint(credential, consumer, filter_hash))
    }
    pub fn save_checkpoint(
        &self,
        credential: &str,
        consumer: &str,
        filter_hash: &str,
        cursor: &StreamCursor,
    ) -> Result<(StreamCursor, String)> {
        dispatch!(
            &self.0,
            save_checkpoint(credential, consumer, filter_hash, cursor)
        )
    }
    pub fn consume_resume(
        &self,
        credential: &str,
        consumer: &str,
        filter_hash: &str,
        nonce: &str,
    ) -> Result<()> {
        dispatch!(
            &self.0,
            consume_resume(credential, consumer, filter_hash, nonce)
        )
    }
    pub fn create_agent_identity(
        &mut self,
        scope: Scope,
        adopt: Option<String>,
    ) -> Result<AgentIdentity> {
        dispatch!(&mut self.0, create_agent_identity(scope, adopt))
    }
    pub fn agent_identities(
        &self,
        scope: Scope,
        after: &str,
        limit: u32,
    ) -> Result<AgentIdentityPage> {
        dispatch!(&self.0, agent_identities(scope, after, limit))
    }
    pub fn issue_agent_identity_credential(
        &mut self,
        scope: Scope,
        id: &str,
        role: Role,
        collection: Option<&str>,
        ttl_secs: u64,
    ) -> Result<(IssuedCredential, Vec<String>)> {
        dispatch!(
            &mut self.0,
            issue_agent_identity_credential(scope, id, role, collection, ttl_secs)
        )
    }
    pub fn set_agent_identity_enabled(
        &mut self,
        scope: Scope,
        id: &str,
        enabled: bool,
    ) -> Result<Vec<String>> {
        dispatch!(&mut self.0, set_agent_identity_enabled(scope, id, enabled))
    }
}

pub(crate) fn shard_path(root: &Path, id: ShardId) -> PathBuf {
    root.join("shards")
        .join(format!("shard-{id:06}"))
        .join("data.db")
}

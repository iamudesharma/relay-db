//! Bounded process-local RelayQL templates on the authenticated command service.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use relay_core::{
    Error, Result, ShardId, Tenant,
    document_query::relayql::{self, PreparedRelayQl, SchemaStamp},
};
use relay_protocol::Command;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

const MAX_HANDLES: usize = 256;
const MAX_PER_CREDENTIAL: usize = 8;
const MAX_INFLIGHT: usize = 32;
const MAX_TTL_MS: u32 = 60_000;

pub(super) struct Registry {
    handles: Mutex<HashMap<String, Arc<Entry>>>,
    inflight: Semaphore,
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            handles: Mutex::default(),
            inflight: Semaphore::new(MAX_INFLIGHT),
        }
    }
}

struct Entry {
    template: PreparedRelayQl,
    schema: SchemaStamp,
    expires: Instant,
    tenant: String,
    partition: String,
    credential: String,
    user: Option<String>,
    shard: ShardId,
}

impl Entry {
    fn owned_by(&self, tenant: &Tenant<'_>) -> bool {
        self.tenant == tenant.id()
            && self.partition == tenant.partition_id()
            && self.credential == tenant.credential_id()
            && self.user.as_deref() == tenant.user_id()
            && self.shard == tenant.shard_id()
    }
}

impl Registry {
    fn checked_handle(
        &self,
        tenant: &Tenant<'_>,
        handle: &str,
        remove: bool,
    ) -> Result<Arc<Entry>> {
        if handle.len() != 32 || !handle.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(Error::Invalid("invalid prepared RelayQL handle"));
        }
        let mut entries = self.handles.lock().expect("RelayQL registry poisoned");
        let entry = entries
            .get(handle)
            .filter(|entry| entry.owned_by(tenant))
            .ok_or(Error::PreparedQueryStale)?;
        if entry.expires <= Instant::now() {
            entries.remove(handle);
            return Err(Error::PreparedQueryStale);
        }
        if remove {
            Ok(entries.remove(handle).expect("registered RelayQL handle"))
        } else {
            Ok(Arc::clone(entry))
        }
    }

    pub(super) async fn dispatch(&self, tenant: &Tenant<'_>, command: Command) -> Result<Value> {
        tenant.check_live()?;
        if let Command::RelayQlInvalidate { handle } = command {
            self.checked_handle(tenant, &handle, true)?;
            return Ok(json!({"invalidated": true}));
        }
        let _permit = self.inflight.try_acquire().map_err(|_| Error::Overloaded)?;
        match command {
            Command::RelayQlPrepare {
                statement,
                scan_limit,
                parameter_types,
                ttl_ms,
            } => {
                let ttl_ms = ttl_ms.unwrap_or(MAX_TTL_MS);
                if !(1..=MAX_TTL_MS).contains(&ttl_ms) {
                    return Err(Error::Invalid("prepared RelayQL TTL out of bounds"));
                }
                let template = relayql::prepare(&statement, scan_limit, parameter_types)?;
                let schema = tenant
                    .relayql_schema_stamp(template.collection().into())
                    .await?;
                let mut random = [0; 16];
                getrandom::fill(&mut random).map_err(|_| Error::Random)?;
                let handle = hex::encode(random);
                let current = Instant::now();
                let entry = Entry {
                    template,
                    schema,
                    expires: current + Duration::from_millis(ttl_ms.into()),
                    tenant: tenant.id().into(),
                    partition: tenant.partition_id().into(),
                    credential: tenant.credential_id().into(),
                    user: tenant.user_id().map(str::to_owned),
                    shard: tenant.shard_id(),
                };
                let mut entries = self.handles.lock().expect("RelayQL registry poisoned");
                entries.retain(|_, entry| entry.expires > current);
                if entries.len() >= MAX_HANDLES
                    || entries
                        .values()
                        .filter(|e| e.credential == entry.credential)
                        .count()
                        >= MAX_PER_CREDENTIAL
                {
                    return Err(Error::Overloaded);
                }
                if entries.contains_key(&handle) {
                    return Err(Error::Random);
                }
                entries.insert(handle.clone(), Arc::new(entry));
                Ok(json!({"version": 1, "handle": handle, "ttl_ms": ttl_ms}))
            }
            Command::RelayQlExecute {
                handle,
                parameters,
                timeout_ms,
            } => {
                if timeout_ms.is_some_and(|ms| {
                    ms == 0 || Duration::from_millis(ms.into()) > super::REQUEST_DEADLINE
                }) {
                    return Err(Error::Invalid("RelayQL timeout exceeds command bounds"));
                }
                let entry = self.checked_handle(tenant, &handle, false)?;
                // A request already admitted holds its immutable template while
                // invalidation stops later requests. No registry lock spans I/O.
                let result = entry
                    .template
                    .execute(tenant, entry.schema, &parameters)
                    .await;
                if matches!(result, Err(Error::PreparedQueryStale)) {
                    let _ = self.checked_handle(tenant, &handle, true);
                }
                Ok(serde_json::to_value(result?)?)
            }
            _ => Err(Error::Invalid("expected a prepared RelayQL operation")),
        }
    }
}

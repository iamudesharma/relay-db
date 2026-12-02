use super::*;
use std::collections::BTreeMap;

use crate::catalog::agent_identity::{AgentIdentity, MAX_LIVE_CREDENTIALS};

impl NativeCatalog {
    pub(in crate::catalog) fn validate(&self) -> Result<()> {
        self.ensure_available()?;
        self.root_identity()?;
        self.signing_key()?;
        let mut placements = BTreeMap::<ShardId, (u32, u32)>::new();
        self.visit(&[SHARD], |stored, value| {
            let row: Shard = decode(value)?;
            if !(1..=100).contains(&row.weight) || placements.len() >= 64 {
                return Err(invalid_catalog());
            }
            placements.insert(row.id, (row.partitions, 0));
            check_key(stored, &number_key(SHARD, &row.id.to_be_bytes()))
        })?;
        self.visit(&[TENANT], |stored, value| {
            check_key(stored, &key(TENANT, &[&decode::<String>(value)?]))
        })?;
        self.visit(&[PARTITION], |stored, value| {
            let row: Partition = decode(value)?;
            self.require(&key(TENANT, &[&row.tenant]))?;
            let (_, counted) = placements.get_mut(&row.shard).ok_or_else(invalid_catalog)?;
            *counted = counted.checked_add(1).ok_or_else(invalid_catalog)?;
            check_key(stored, &key(PARTITION, &[&row.tenant, &row.id]))
        })?;
        if placements
            .values()
            .any(|(expected, counted)| expected != counted)
        {
            return Err(invalid_catalog());
        }
        self.visit(&[CREDENTIAL], |stored, value| {
            let row: Credential = decode(value)?;
            if row.id != credential_id(&row.key_hash) {
                return Err(invalid_catalog());
            }
            self.require(&key(PARTITION, &[&row.tenant, &row.partition]))?;
            self.require(&key(
                SCOPE_CREDENTIAL,
                &[&row.tenant, &row.partition, &row.id],
            ))?;
            check_key(stored, &key(CREDENTIAL, &[&row.id]))
        })?;
        self.visit(&[SCOPE_CREDENTIAL], |stored, value| {
            let credential = self
                .credential(&decode::<String>(value)?)?
                .ok_or_else(invalid_catalog)?;
            check_key(
                stored,
                &key(
                    SCOPE_CREDENTIAL,
                    &[&credential.tenant, &credential.partition, &credential.id],
                ),
            )
        })?;
        self.visit(&[PURGE], |stored, value| {
            let tenant: String = decode(value)?;
            self.require(&key(TENANT, &[&tenant]))?;
            check_key(stored, &key(PURGE, &[&tenant]))
        })?;
        self.visit(&[MOVE], |stored, value| {
            let row: Move = decode(value)?;
            let shard = self
                .partition(&row.tenant, &row.partition)?
                .ok_or_else(invalid_catalog)?
                .shard;
            if row.source == row.target
                || !placements.contains_key(&row.source)
                || !placements.contains_key(&row.target)
                || (row.source != shard && row.target != shard)
            {
                return Err(invalid_catalog());
            }
            check_key(stored, &key(MOVE, &[&row.tenant, &row.partition]))
        })?;
        self.visit(&[GRAPH_GRANT], |stored, value| {
            let row: GraphGrant = decode(value)?;
            let credential = self
                .credential(&row.credential)?
                .ok_or_else(invalid_catalog)?;
            if row.tenant != credential.tenant
                || credential
                    .collection
                    .as_ref()
                    .is_some_and(|name| *name != row.collection)
            {
                return Err(invalid_catalog());
            }
            self.require(&key(PARTITION, &[&row.tenant, &row.partition]))?;
            check_key(
                stored,
                &key(
                    GRAPH_GRANT,
                    &[
                        &row.tenant,
                        &row.credential,
                        &row.partition,
                        &row.collection,
                    ],
                ),
            )
        })?;
        self.visit(&[CHECKPOINT], |stored, value| {
            let row: SavedCheckpoint = decode(value)?;
            self.require(&key(CREDENTIAL, &[&row.credential]))?;
            if !placements.contains_key(&row.cursor.shard_id) {
                return Err(invalid_catalog());
            }
            check_key(stored, &key(CHECKPOINT, &[&row.credential, &row.consumer]))
        })?;
        self.visit(&[AGENT], |stored, value| {
            let r: AgentIdentity = decode(value)?;
            self.require(&key(PARTITION, &[&r.tenant, &r.partition]))?;
            let active = self
                .engine
                .snapshot()
                .scan_prefix(
                    &key(ACTIVE_AGENT_CREDENTIAL, &[&r.tenant, &r.partition, &r.id]),
                    MAX_LIVE_CREDENTIALS + 1,
                )
                .map_err(map_native)?;
            if active.len() > MAX_LIVE_CREDENTIALS
                || (r.disabled_at.is_some() && !active.is_empty())
            {
                return Err(invalid_catalog());
            }
            check_key(stored, &key(AGENT, &[&r.tenant, &r.partition, &r.id]))
        })?;
        self.visit(&[BINDING], |stored, value| {
            let row: AgentBinding = decode(value)?;
            let credential = self
                .credential(&row.credential)?
                .ok_or_else(invalid_catalog)?;
            if row.tenant != credential.tenant || row.partition != credential.partition {
                return Err(invalid_catalog());
            }
            self.require(&key(AGENT, &[&row.tenant, &row.partition, &row.agent_id]))?;
            if credential.revoked_at.is_none() != self.exists(&active_key(&row))? {
                return Err(invalid_catalog());
            }
            check_key(stored, &key(BINDING, &[&row.credential]))
        })?;
        self.visit(&[ACTIVE_AGENT_CREDENTIAL], |stored, value| {
            let row = self
                .binding(&decode::<String>(value)?)?
                .ok_or_else(invalid_catalog)?;
            check_key(stored, &active_key(&row))
        })?;
        let audit_high_water: i64 = self.get(AUDIT_HIGH_WATER)?.unwrap_or(0);
        self.visit(&[AUDIT], |stored, value| {
            let row: Audit = decode(value)?;
            if row.id <= 0 || row.id > audit_high_water {
                return Err(invalid_catalog());
            }
            if !row.tenant.is_empty() {
                self.require(&tenant_audit_key(&row.tenant, row.id))?;
            }
            check_key(stored, &number_key(AUDIT, &row.id.to_be_bytes()))
        })?;
        self.visit(&[TENANT_AUDIT], |stored, value| {
            let id = decode::<i64>(value)?;
            let row: Audit = self
                .get(&number_key(AUDIT, &id.to_be_bytes()))?
                .ok_or_else(invalid_catalog)?;
            check_key(stored, &tenant_audit_key(&row.tenant, id))
        })
    }

    fn require(&self, key: &[u8]) -> Result<()> {
        if self.exists(key)? {
            Ok(())
        } else {
            Err(invalid_catalog())
        }
    }
}

fn check_key(stored: &[u8], expected: &[u8]) -> Result<()> {
    if stored == expected {
        Ok(())
    } else {
        Err(invalid_catalog())
    }
}

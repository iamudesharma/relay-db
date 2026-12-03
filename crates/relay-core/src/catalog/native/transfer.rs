use super::*;
use crate::catalog::{agent_identity::AgentIdentity, sqlite::SqliteCatalog};

impl NativeCatalog {
    pub(in crate::catalog) fn export(
        &self,
        mut visit: impl FnMut(Record) -> Result<()>,
    ) -> Result<()> {
        self.ensure_available()?;
        macro_rules! rows {
            ($tag:ident, $variant:ident, $kind:ty) => {
                self.visit(&[$tag], |_, value| {
                    visit(Record::$variant(decode::<$kind>(value)?))
                })?;
            };
        }
        rows!(SHARD, Shard, Shard);
        rows!(TENANT, Tenant, String);
        rows!(PARTITION, Partition, Partition);
        rows!(CREDENTIAL, Credential, Credential);
        rows!(PURGE, Purge, String);
        rows!(MOVE, Move, Move);
        rows!(GRAPH_GRANT, GraphGrant, GraphGrant);
        rows!(CHECKPOINT, Checkpoint, SavedCheckpoint);
        rows!(AGENT, Agent, AgentIdentity);
        rows!(BINDING, AgentBinding, AgentBinding);
        rows!(AUDIT, Audit, Audit);
        if let Some(high_water) = self.get(AUDIT_HIGH_WATER)? {
            visit(Record::AuditHighWater(high_water))?;
        }
        Ok(())
    }

    pub(in crate::catalog) fn import_from(&mut self, source: &SqliteCatalog) -> Result<()> {
        // Import only into an unpublished empty target. A partially transferred
        // catalog is discarded by the root-level conversion procedure.
        if self.engine.sequence() != 1 {
            return Err(Error::Conflict);
        }
        let mut batch = WriteBatch::new();
        let mut reading_bindings = false;
        source.export(|record| {
            // Bindings are emitted after credentials and identities. Resolve
            // against committed imports, never against a half-built row set.
            if matches!(record, Record::AgentBinding(_)) && !reading_bindings {
                self.commit(std::mem::take(&mut batch))?;
                reading_bindings = true;
            }
            self.stage_import(&mut batch, record)?;
            if batch.len() >= SCAN_BATCH {
                self.commit(std::mem::take(&mut batch))?;
            }
            Ok(())
        })?;
        batch.put(SIGNING_KEY, source.signing_key()?);
        batch.put(ROOT_IDENTITY, source.root_identity()?);
        self.commit(batch)?;
        self.validate()
    }

    fn stage_import(&self, batch: &mut WriteBatch, record: Record) -> Result<()> {
        match record {
            Record::Shard(row) => put(batch, number_key(SHARD, &row.id.to_be_bytes()), &row),
            Record::Tenant(id) => put(batch, key(TENANT, &[&id]), &id),
            Record::Partition(row) => put(batch, key(PARTITION, &[&row.tenant, &row.id]), &row),
            Record::Credential(row) => {
                if row.id != credential_id(&row.key_hash) {
                    return Err(invalid_catalog());
                }
                put_credential(batch, &row)
            }
            Record::Purge(tenant) => put(batch, key(PURGE, &[&tenant]), &tenant),
            Record::Move(r) => put(batch, key(MOVE, &[&r.tenant, &r.partition]), &r),
            Record::GraphGrant(r) => put(
                batch,
                key(
                    GRAPH_GRANT,
                    &[&r.tenant, &r.credential, &r.partition, &r.collection],
                ),
                &r,
            ),
            Record::Checkpoint(r) => put(batch, key(CHECKPOINT, &[&r.credential, &r.consumer]), &r),
            Record::Agent(r) => put(batch, key(AGENT, &[&r.tenant, &r.partition, &r.id]), &r),
            Record::AgentBinding(r) => {
                let credential = self
                    .credential(&r.credential)?
                    .ok_or_else(invalid_catalog)?;
                if (credential.tenant.as_str(), credential.partition.as_str())
                    != (r.tenant.as_str(), r.partition.as_str())
                {
                    return Err(invalid_catalog());
                }
                if self
                    .get::<AgentIdentity>(&key(AGENT, &[&r.tenant, &r.partition, &r.agent_id]))?
                    .is_none()
                {
                    return Err(invalid_catalog());
                }
                agents::put_binding(batch, &r, credential.revoked_at.is_none())
            }
            Record::Audit(row) => put_audit(batch, &row),
            Record::AuditHighWater(id) => put(batch, AUDIT_HIGH_WATER.to_vec(), &id),
        }
    }
}

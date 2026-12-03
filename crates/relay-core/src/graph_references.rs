//! Explicit, tenant-relative point reads across authorized partitions.
use super::*;
use crate::{GraphCandidates, GraphData, GraphLimits, GraphNodeRecord, GraphOperation, GraphQuery};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct GraphReference {
    pub partition_id: String,
    pub node_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResolvedGraphReference {
    pub reference: GraphReference,
    pub node: Option<GraphNodeRecord>,
}

impl Database {
    /// Trusted operator API. A grant permits point reads in exactly one catalog collection.
    pub async fn set_graph_catalog_access(
        &self,
        tenant: String,
        credential_id: String,
        target_partition: String,
        collection: String,
        allow: bool,
    ) -> Result<()> {
        let _admission = self.admit()?;
        for name in [&tenant, &credential_id, &target_partition, &collection] {
            validate_name(name)?;
        }
        self.catalog
            .call(move |catalog| {
                catalog.set_graph_catalog_access(
                    &tenant,
                    &credential_id,
                    &target_partition,
                    &collection,
                    allow,
                )
            })
            .await
    }
}

impl Tenant<'_> {
    /// Each partition is read under its own graph snapshot. Results preserve request order.
    pub async fn graph_references(
        &self,
        collection: String,
        references: Vec<GraphReference>,
        valid_at: i64,
        recorded_at: Option<i64>,
    ) -> Result<Vec<ResolvedGraphReference>> {
        self.graph_references_detailed(collection, references, valid_at, recorded_at)
            .await
            .map_err(|err| match err {
                Error::GraphOverload(_) => Error::Overloaded,
                other => other,
            })
    }

    /// Preserve the rejection reason for each authorized reference lookup.
    pub async fn graph_references_detailed(
        &self,
        collection: String,
        references: Vec<GraphReference>,
        valid_at: i64,
        recorded_at: Option<i64>,
    ) -> Result<Vec<ResolvedGraphReference>> {
        let result = tokio::time::timeout(
            Duration::from_millis(500),
            self.resolve_graph_references(collection, references, valid_at, recorded_at),
        )
        .await
        .map_err(|_| Error::GraphOverload(crate::GraphOverloadReason::Deadline))?;
        self.check_live()?;
        result
    }

    async fn resolve_graph_references(
        &self,
        collection: String,
        references: Vec<GraphReference>,
        valid_at: i64,
        recorded_at: Option<i64>,
    ) -> Result<Vec<ResolvedGraphReference>> {
        const RESPONSE_BYTES: usize = 256 * 1024;
        self.authorize(false, Some(&collection))?;
        validate_name(&collection)?;
        if !(1..=32).contains(&references.len()) {
            return Err(Error::Invalid("select 1 to 32 graph references"));
        }
        let mut groups = BTreeMap::<String, BTreeSet<String>>::new();
        for reference in &references {
            validate_name(&reference.partition_id)?;
            validate_name(&reference.node_id)?;
            if !groups
                .entry(reference.partition_id.clone())
                .or_default()
                .insert(reference.node_id.clone())
            {
                return Err(Error::Invalid("duplicate graph reference"));
            }
        }
        if groups.len() > 8 {
            return Err(Error::Invalid("select up to 8 tenant partitions"));
        }
        let _admission = self.db.admit()?;
        let _budget = self
            .reserve_native_request(RESPONSE_BYTES)
            .map_err(|e| crate::GraphOverloadReason::RequestReservation.classify(e))?;
        let tenant = self.id().to_owned();
        let shared: Vec<_> = groups
            .keys()
            .filter(|p| p.as_str() != self.partition_id() && self.grant.role != Role::TenantReader)
            .cloned()
            .collect();
        let verify = |partitions: Vec<String>| {
            let credential = self.credential_id().to_owned();
            let collection = collection.clone();
            let tenant = self.id().to_owned();
            async move {
                if partitions.is_empty() {
                    return Ok(());
                }
                self.db
                    .catalog
                    .call(move |catalog| {
                        catalog.check_graph_catalog_access(
                            &tenant,
                            &credential,
                            &partitions,
                            &collection,
                        )
                    })
                    .await
                    .map_err(|e| crate::GraphOverloadReason::CatalogQueue.classify(e))
            }
        };
        verify(shared.clone()).await?;
        let routes = self
            .db
            .catalog
            .call(move |catalog| {
                groups
                    .into_iter()
                    .map(|(partition, ids)| {
                        let shard = catalog.partition_shard(&tenant, &partition)?;
                        Ok((partition, ids, shard))
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .await
            .map_err(|e| crate::GraphOverloadReason::CatalogQueue.classify(e))?;
        let mut found = BTreeMap::new();
        let mut remaining = RESPONSE_BYTES.saturating_sub(encoded_size(&references)?);
        for (partition, ids, shard_id) in routes {
            self.check_live()?;
            let scoped = Tenant {
                scope: Scope {
                    tenant: self.id().into(),
                    partition: partition.clone(),
                },
                user_id: self.user_id.clone(),
                shard_id,
                shard: self.db.shards.get(&shard_id).ok_or(Error::NotFound)?,
                ephemeral: self.ephemeral,
                db: self.db,
                grant: Grant {
                    role: Role::Reader,
                    collection: Some(collection.clone()),
                    ..self.grant.clone()
                },
                live: self.live.clone(),
            };
            if remaining < 256 {
                return Err(Error::GraphOverload(
                    crate::GraphOverloadReason::ResultBytes,
                ));
            }
            let query = GraphQuery {
                valid_at,
                recorded_at,
                limits: GraphLimits {
                    max_result_bytes: remaining,
                    ..Default::default()
                },
                operation: GraphOperation::FindNodes {
                    limit: ids.len(),
                    candidates: GraphCandidates::Ids {
                        ids: ids.into_iter().collect(),
                    },
                    filter: Default::default(),
                },
            };
            let result = scoped
                .graph_query_detailed(collection.clone(), query)
                .await?;
            let GraphData::Nodes { nodes } = result.data else {
                return Err(Error::Invalid("unexpected graph result"));
            };
            for node in nodes {
                remaining =
                    remaining
                        .checked_sub(encoded_size(&node)?)
                        .ok_or(Error::GraphOverload(
                            crate::GraphOverloadReason::ResultBytes,
                        ))?;
                found.insert(
                    GraphReference {
                        partition_id: partition.clone(),
                        node_id: node.node.id.clone(),
                    },
                    node,
                );
            }
        }
        verify(shared).await?;
        self.check_live()?;
        let result = references
            .into_iter()
            .map(|reference| ResolvedGraphReference {
                node: found.remove(&reference),
                reference,
            })
            .collect::<Vec<_>>();
        if encoded_size(&result)? > RESPONSE_BYTES {
            return Err(Error::GraphOverload(
                crate::GraphOverloadReason::ResultBytes,
            ));
        }
        Ok(result)
    }
}

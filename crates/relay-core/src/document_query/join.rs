//! Same-partition inner equi-join using the right collection's primary index.
use serde::{Deserialize, Serialize};
use std::time::Duration;

use crate::{
    Error, PermitWork, Result, request_deadline::RequestDeadline, storage::DocumentSnapshot,
    with_request_deadline,
};

use super::{
    DocumentProjection, SearchWork, Tenant,
    execute::project_fields,
    plan::{validate_field, validate_field_list},
    validate_name,
};

const LEFT_BATCH: u32 = 4;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentJoin {
    pub left: String,
    pub right: String,
    /// Join this scalar string field to the right document ID.
    pub left_key: String,
    pub after_id: Option<String>,
    pub scan_limit: u32,
    pub limit: u32,
    pub left_fields: Vec<String>,
    pub right_fields: Vec<String>,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
pub struct JoinedDocument {
    pub left: DocumentProjection,
    pub right: DocumentProjection,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DocumentJoinResult {
    pub rows: Vec<JoinedDocument>,
    pub scanned: u32,
    pub right_probes: u32,
    pub complete: bool,
    pub next_after: Option<String>,
}

impl Tenant<'_> {
    /// Execute an authorized bounded join on one physical shard snapshot.
    pub async fn join_documents(&self, join: DocumentJoin) -> Result<DocumentJoinResult> {
        self.authorize(false, Some(&join.left))?;
        self.authorize(false, Some(&join.right))?;
        join.validate()?;
        let run = async {
            let permit = self
                .db
                .search_permit(SearchWork::Memory, PermitWork::DocumentRecords)?;
            let deadline = RequestDeadline::current();
            let scope = self.scope.clone();
            let lease = self.lease().await?;
            let reply = crate::worker::measure_permit_workers(
                permit.span(),
                lease.memory_reader.call(move |reader| {
                    let _permit = permit;
                    reader.join_documents(&scope, &join, deadline)
                }),
            )
            .await?;
            self.check_live()?;
            Ok(reply.take())
        };
        if RequestDeadline::current().is_some() {
            run.await
        } else {
            with_request_deadline(Duration::from_secs(2), run).await
        }
    }
}

impl DocumentJoin {
    fn validate(&self) -> Result<()> {
        validate_name(&self.left)?;
        validate_name(&self.right)?;
        if let Some(id) = &self.after_id {
            validate_name(id)?;
        }
        validate_field(&self.left_key)?;
        validate_field_list(&self.left_fields, 4)?;
        validate_field_list(&self.right_fields, 4)?;
        if !(1..=128).contains(&self.scan_limit) || !(1..=8).contains(&self.limit) {
            return Err(Error::Invalid("join exceeds its work or result limit"));
        }
        Ok(())
    }

    pub(crate) fn execute(
        &self,
        view: &dyn DocumentSnapshot,
        deadline: Option<&RequestDeadline>,
    ) -> Result<DocumentJoinResult> {
        let mut after = self.after_id.clone().unwrap_or_default();
        let mut check = || deadline.map_or(Ok(()), RequestDeadline::check);
        let mut output = DocumentJoinResult {
            rows: Vec::new(),
            scanned: 0,
            right_probes: 0,
            complete: false,
            next_after: None,
        };
        loop {
            check()?;
            let remaining = self.scan_limit - output.scanned;
            let left_limit = if output.rows.len() == self.limit as usize {
                0
            } else {
                remaining.min(LEFT_BATCH)
            };
            let mut rows = view.list(&self.left, &after, left_limit + 1)?;
            let lookahead = rows.len() > left_limit as usize;
            if lookahead {
                rows.pop();
            }
            if rows.is_empty() {
                output.complete = !lookahead;
                break;
            }
            let keys: Vec<_> = rows
                .iter()
                .filter_map(|row| {
                    let key = row.document.body.get(&self.left_key)?.as_str()?;
                    validate_name(key)
                        .ok()
                        .map(|_| (row.document.id.as_str(), key.to_owned()))
                })
                .collect();
            let ids: Vec<_> = keys.iter().map(|(_, key)| key.clone()).collect();
            output.right_probes += ids.len() as u32;
            let mut joined = keys
                .into_iter()
                .zip(view.get_many(&self.right, &ids, &mut check)?)
                .peekable();
            for left in &rows {
                check()?;
                if output.rows.len() == self.limit as usize {
                    output.next_after = Some(after);
                    return Ok(output);
                }
                after.clone_from(&left.document.id);
                output.scanned += 1;
                if joined
                    .peek()
                    .is_some_and(|((id, _), _)| *id == left.document.id)
                    && let Some((_, Some(right))) = joined.next()
                {
                    output.rows.push(JoinedDocument {
                        left: DocumentProjection {
                            id: left.document.id.clone(),
                            fields: project_fields(&left.document.body, &self.left_fields)?,
                        },
                        right: DocumentProjection {
                            id: right.document.id,
                            fields: project_fields(&right.document.body, &self.right_fields)?,
                        },
                    });
                }
            }
            if !lookahead {
                output.complete = true;
                break;
            }
        }
        if !output.complete {
            output.next_after = Some(after);
        }
        Ok(output)
    }
}

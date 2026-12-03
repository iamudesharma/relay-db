use super::{
    MemoryClass, NativeShard, decode_document, document_key, document_prefix, map_native,
    prefix_end,
};
use crate::{
    Error, Result, VersionedDocument,
    document_query::{DocumentAccess, DocumentPlan, DocumentQueryResult, QueryPage},
    request_deadline::RequestDeadline,
    storage::{MAX_DOCUMENT_BYTES, ReadReply, Scope},
};
use relay_storage_native::{MemoryReservation, Snapshot};

const SCAN_CHUNK: usize = 16;

impl NativeShard {
    pub(super) fn query_document_page(
        &self,
        scope: &Scope,
        collection: &str,
        plan: &DocumentPlan,
        deadline: Option<&RequestDeadline>,
    ) -> Result<ReadReply<DocumentQueryResult>> {
        self.query_document_page_at(scope, collection, plan, deadline, None)
    }

    pub(super) fn query_document_page_at(
        &self,
        scope: &Scope,
        collection: &str,
        plan: &DocumentPlan,
        deadline: Option<&RequestDeadline>,
        snapshot: Option<&Snapshot>,
    ) -> Result<ReadReply<DocumentQueryResult>> {
        let mut page = QueryPage::new(plan, deadline);
        page.check()?;
        let access = plan.explain().access;
        if access == DocumentAccess::Empty {
            return Ok(ReadReply::unmetered(page.finish(true)?));
        }
        let prefix = document_prefix(scope, collection);
        let mut start = document_key(scope, collection, plan.after());
        // Identifiers exclude NUL. Appending NUL therefore translates the
        // exclusive lower and inclusive upper ID bounds to engine range bounds.
        start.push(0);
        let end = plan.through().map_or_else(
            || prefix_end(&prefix),
            |id| {
                let mut key = document_key(scope, collection, id);
                key.push(0);
                Some(key)
            },
        );
        if end.as_ref().is_some_and(|end| start >= *end) {
            return Ok(ReadReply::unmetered(page.finish(true)?));
        }
        let owned;
        let snapshot = if let Some(snapshot) = snapshot {
            snapshot
        } else {
            owned = self.engine.snapshot();
            &owned
        };
        let mut response = self
            .engine
            .reserve_memory_class(MemoryClass::DocumentDecode, plan.result_scratch_bytes())
            .map_err(map_native)?;
        if plan.uses_indexes() && plan.field_conditions().next().is_some() {
            let _index_scratch = self
                .engine
                .reserve_memory_class(
                    MemoryClass::Request,
                    plan.index_candidate_budget() as usize * 256 + MAX_DOCUMENT_BYTES,
                )
                .map_err(map_native)?;
            if let Some(candidates) = self
                .document_index_candidates(snapshot, scope, collection, plan, deadline, &mut page)?
                && let Some(ids) = page.use_index(candidates)?
            {
                if let Some(complete) = page.consume_index_only(&ids)? {
                    return finish(page, complete, response);
                }
                let mut complete = true;
                let mut key = prefix.clone();
                for id in ids {
                    page.check()?;
                    if !page.needs_candidate() {
                        complete = false;
                        break;
                    }
                    key.truncate(prefix.len());
                    key.extend_from_slice(id.as_bytes());
                    page.note_document_batch();
                    let bytes = snapshot
                        .get(&key)
                        .map_err(map_native)?
                        .ok_or_else(|| Error::Layout("dangling document field index".into()))?;
                    self.push_query_document(&mut page, &id, &bytes, true, &mut response)?;
                }
                return finish(page, complete, response);
            }
        }
        let complete = 'scan: loop {
            page.check()?;
            let limit = page.fetch_count(SCAN_CHUNK);
            page.note_document_batch();
            let (rows, _raw) = snapshot
                .range_charged(Some(&start), end.as_deref(), limit)
                .map_err(map_native)?;
            let count = rows.len();
            for (mut key, bytes) in rows {
                page.check()?;
                if !page.needs_candidate() {
                    break 'scan false;
                }
                let id = key
                    .strip_prefix(prefix.as_slice())
                    .and_then(|id| std::str::from_utf8(id).ok())
                    .ok_or_else(|| Error::Layout("invalid document key in native range".into()))?;
                self.push_query_document(
                    &mut page,
                    id,
                    &bytes,
                    access == DocumentAccess::Documents,
                    &mut response,
                )?;
                key.push(0);
                start = key;
            }
            if count < limit {
                break true;
            }
        };
        finish(page, complete, response)
    }

    fn push_query_document(
        &self,
        page: &mut QueryPage<'_>,
        id: &str,
        bytes: &[u8],
        read_body: bool,
        response: &mut Option<MemoryReservation>,
    ) -> Result<()> {
        let decoded = if read_body {
            if bytes.len() > MAX_DOCUMENT_BYTES + 8 {
                return Err(Error::Overloaded);
            }
            crate::native_resources::decoded_json(bytes.get(8..).unwrap_or_default())
                + id.len()
                + 2 * size_of::<VersionedDocument>()
        } else {
            0
        };
        let _scratch = if read_body {
            self.engine
                .reserve_memory_class(MemoryClass::DocumentDecode, decoded)
                .map_err(map_native)?
        } else {
            None
        };
        if page.push(id, || {
            let (version, body) = decode_document(bytes)?;
            Ok((version, body, bytes.len().saturating_sub(8)))
        })? && let Some(response) = response
        {
            response.grow(decoded).map_err(map_native)?;
        }
        Ok(())
    }
}

fn finish(
    page: QueryPage<'_>,
    complete: bool,
    mut response: Option<MemoryReservation>,
) -> Result<ReadReply<DocumentQueryResult>> {
    if let Some(response) = &mut response {
        response.reclassify(MemoryClass::Response);
    }
    Ok(ReadReply {
        value: page.finish(complete)?,
        charge: response,
    })
}

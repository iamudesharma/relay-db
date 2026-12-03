//! Offline, bounded conversion of authoritative records. Unknown state blocks publication.
use super::*;
use rusqlite::{Connection, Row, params};

pub(super) fn invalid_state() -> Error {
    Error::Layout("inconsistent cross-backend record or stream frontier".into())
}

pub(super) fn visit(
    sql: &Connection,
    query: &str,
    mut apply: impl FnMut(&Row<'_>) -> Result<()>,
) -> Result<()> {
    let mut statement = sql.prepare(query)?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        apply(row)?;
    }
    Ok(())
}

pub(super) fn row_scope(row: &Row<'_>) -> Result<Scope> {
    let tenant: String = row.get(0)?;
    let partition: String = row.get(1)?;
    for field in [&tenant, &partition] {
        if field.is_empty() || field.len() > 128 || field.contains('\0') {
            return Err(invalid_state());
        }
    }
    Ok(Scope { tenant, partition })
}

fn graph_key_tag(tag: u8) -> bool {
    (0x41..=0x50).contains(&tag)
}

fn utf8(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| invalid_state())
}

fn key_scope(tail: &mut &[u8]) -> Result<Scope> {
    Ok(scope(take_text(tail)?, take_text(tail)?))
}

pub(super) struct Import<'a> {
    native: &'a NativeShard,
    batch: WriteBatch,
    bytes: usize,
}

impl Import<'_> {
    pub(super) fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        self.bytes += key.len() + value.len();
        self.batch.put(key, value);
        if self.batch.len() >= 32 || self.bytes >= 1024 * 1024 {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if !self.batch.is_empty() {
            self.native
                .engine
                .commit(std::mem::take(&mut self.batch), CommitOptions::default())
                .map_err(map_native)?;
            self.bytes = 0;
        }
        Ok(())
    }
}

pub(crate) fn into_native(sql: &Connection, native: &NativeShard) -> Result<()> {
    let mut import = Import {
        native,
        batch: WriteBatch::new(),
        bytes: 0,
    };
    visit(
        sql,
        "SELECT tenant_id,partition_id,collection,id,version,body FROM documents",
        |row| {
            let scope = row_scope(row)?;
            let collection: String = row.get(2)?;
            if collection.starts_with(crate::document_query::optimizer_stats::NAMESPACE) {
                // The target backend has independent index definitions and a
                // new stream identity. Refresh derived planner statistics there.
                return Ok(());
            }
            if collection.len() > u16::MAX as usize {
                return Err(invalid_state());
            }
            let version = row.get(4)?;
            let body = serde_json::from_str(&row.get::<_, String>(5)?)?;
            #[cfg(feature = "native-multimodel")]
            let record = models::encode_record(&collection, version, &body)?;
            #[cfg(not(feature = "native-multimodel"))]
            let record = {
                if collection.starts_with('\0')
                    && !collection.starts_with(crate::persistent_memory::NAMESPACE)
                    && !collection.starts_with(crate::events::MATERIALIZED_QUERY_NAMESPACE)
                {
                    return Err(Error::Invalid(
                        "graph/vector conversion requires the multimodel feature",
                    ));
                }
                encode_document(version, &body)?
            };
            import.put(
                document_key(&scope, &collection, &row.get::<_, String>(3)?),
                record,
            )
        },
    )?;
    visit(
        sql,
        "SELECT tenant_id,partition_id,version FROM document_revision",
        |row| {
            import.put(
                counter_key(TAG_REVISION, &row_scope(row)?),
                row.get::<_, i64>(2)?.to_le_bytes().to_vec(),
            )
        },
    )?;
    visit(
        sql,
        "SELECT tenant_id,partition_id,key,fingerprint,response FROM idempotency",
        |row| {
            let request_key: String = row.get(2)?;
            if request_key.len() > u16::MAX as usize {
                return Err(invalid_state());
            }
            let mut value: Vec<u8> = row.get(3)?;
            if value.len() != 32 {
                return Err(invalid_state());
            }
            let receipt: CommitReceipt = serde_json::from_str(&row.get::<_, String>(4)?)?;
            value.extend(serde_json::to_vec(&receipt)?);
            import.put(idempotency_key(&row_scope(row)?, &request_key), value)
        },
    )?;
    visit(
        sql,
        "SELECT tenant_id,partition_id,max_events FROM partition_retention",
        |row| {
            import.put(
                counter_key(TAG_RETENTION, &row_scope(row)?),
                row.get::<_, u32>(2)?.to_le_bytes().to_vec(),
            )
        },
    )?;
    // SQLite sequences are shared by the entire shard. A new generation permits dense
    // per-partition numbering while retaining the IDs, order and historical event fields.
    if sql.prepare("SELECT 1 FROM change_events e LEFT JOIN change_watermarks w USING(tenant_id,partition_id)
                    WHERE w.head IS NULL OR e.sequence<=w.floor OR e.sequence>w.head LIMIT 1")?.exists([])? {
        return Err(invalid_state());
    }
    visit(sql, "SELECT w.tenant_id,w.partition_id,w.floor,w.head,r.retained
                FROM change_watermarks w LEFT JOIN change_retention r USING(tenant_id,partition_id)", |row| {
        let scope = row_scope(row)?;
        let source_floor = row.get::<_,i64>(2)?;
        let source_head = row.get::<_,i64>(3)?;
        let retained: i64 = row.get(4)?;
        if source_floor < 0 || source_head < source_floor || !(0..=4096).contains(&retained) {
            return Err(invalid_state());
        }
        let floor = i64::from(source_floor > 0);
        let mut next = floor;
        let mut statement = sql.prepare_cached("SELECT event_id,transaction_id,collection,record_id,operation,occurred_at_ms,schema_version,conversation_id,topic
                    FROM change_events WHERE tenant_id=?1 AND partition_id=?2 ORDER BY sequence")?;
        let mut rows = statement.query(params![scope.tenant,scope.partition])?;
        while let Some(r) = rows.next()? {
            next += 1;
            let event = ChangeEvent { event_id:r.get(0)?, tenant_id:scope.tenant.clone(),partition_id:scope.partition.clone(),
                shard_id:native.shard,occurred_at_ms:r.get(5)?,schema_version:r.get(6)?, transaction_id:r.get(1)?,
                sequence:next,collection:r.get(2)?,record_id:r.get(3)?,operation:r.get(4)?,conversation_id:r.get(7)?,topic:r.get(8)? };
            import.put(event_key(&scope,next as u64),serde_json::to_vec(&event)?)?;
        }
        if next-floor != retained {return Err(invalid_state());}
        import.put(counter_key(TAG_FLOOR,&scope), floor.to_be_bytes().to_vec())?;
        import.put(counter_key(TAG_HEAD,&scope), next.to_be_bytes().to_vec())
    })?;
    visit(
        sql,
        "SELECT tenant_id,partition_id,collection,id,text,tag,embedding FROM memory_entries",
        |row| {
            let scope = row_scope(row)?;
            let bytes: Vec<u8> = row.get(6)?;
            if !bytes.len().is_multiple_of(4) {
                return Err(invalid_state());
            }
            let embedding = bytes
                .chunks_exact(4)
                .map(|chunk| f32::from_le_bytes(chunk.try_into().expect("four bytes")))
                .collect();
            let entry = crate::MemoryEntry {
                id: row.get(3)?,
                text: row.get(4)?,
                tag: row.get(5)?,
                embedding,
            };
            memory_store::write(
                native,
                &scope,
                MemoryRequest::Upsert {
                    collection: row.get(2)?,
                    entries: vec![entry],
                },
            )?;
            Ok(())
        },
    )?;
    if sql.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='graph_keys')",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        visit(
            sql,
            "SELECT tenant_id,partition_id,key,value FROM graph_keys",
            |row| {
                let expected = row_scope(row)?;
                let key: Vec<u8> = row.get(2)?;
                let (&tag, mut tail) = key.split_first().ok_or_else(invalid_state)?;
                let actual = key_scope(&mut tail)?;
                if !graph_key_tag(tag)
                    || expected.tenant != actual.tenant
                    || expected.partition != actual.partition
                {
                    return Err(invalid_state());
                }
                if !cfg!(feature = "native-multimodel") {
                    return Err(Error::Invalid(
                        "graph conversion requires the multimodel feature",
                    ));
                }
                import.put(key, row.get(3)?)
            },
        )?;
    }
    voice_store::transfer::into_native(sql, &mut import)?;
    import.flush()
}

pub(crate) fn into_sqlite(native: &NativeShard, sql: &Connection) -> Result<()> {
    // Reserve sequence 1 as the nonzero floor for previously pruned streams. Fresh
    // durable events get SQLite's global sequence, preserving the order of each stream.
    sql.execute_batch("INSERT INTO sqlite_sequence(name,seq) VALUES('change_events',1);
        CREATE TEMP TABLE source_streams(tenant TEXT,part TEXT,head INTEGER,floor INTEGER,first_event INTEGER,last_event INTEGER,
           PRIMARY KEY(tenant,part)) WITHOUT ROWID;")?;
    voice_store::transfer::prepare_export(sql)?;
    let snapshot = native.engine.snapshot();
    let mut start = Vec::new();
    loop {
        let rows = snapshot.range(Some(&start), None, 16).map_err(map_native)?;
        if rows.is_empty() {
            break;
        }
        for (key, value) in rows {
            export_row(native, sql, &key, &value)?;
            start = key;
            start.push(0);
        }
    }
    voice_store::transfer::finish_export(sql)?;
    if sql.prepare("SELECT 1 FROM source_streams s WHERE head IS NULL OR head<coalesce(floor,0) OR
            head-coalesce(floor,0)<>(SELECT COUNT(*) FROM change_events e WHERE e.tenant_id=s.tenant AND e.partition_id=s.part)
            OR first_event<>coalesce(floor,0)+1 OR last_event<>head LIMIT 1")?.exists([])? {
        return Err(invalid_state());
    }
    sql.execute_batch("INSERT INTO change_watermarks
        SELECT s.tenant,s.part,coalesce(max(e.sequence), iif(coalesce(s.floor,0)>0,1,0)),iif(coalesce(s.floor,0)>0,1,0)
        FROM source_streams s LEFT JOIN change_events e ON e.tenant_id=s.tenant AND e.partition_id=s.part GROUP BY s.tenant,s.part;
        INSERT INTO change_retention SELECT tenant,part,head-coalesce(floor,0) FROM source_streams;
        DROP TABLE source_streams;")?;
    Ok(())
}

fn export_row(native: &NativeShard, sql: &Connection, key: &[u8], value: &[u8]) -> Result<()> {
    let (&tag, mut tail) = key.split_first().ok_or_else(invalid_state)?;
    if tag == 0xf2 && tail.is_empty() {
        if value != [1] {
            return Err(Error::Layout("unsupported native graph format".into()));
        }
        return Ok(());
    }
    if (tag == TAG_GENERATION || tag == TAG_SHARD_ID) && tail.is_empty() {
        return Ok(());
    }
    if tag == purge::FENCE_TAG {
        // Conversion creates new SQLite stream identities. This digest carries
        // no live tenant record and only fences old native cursors.
        return if tail.len() == purge::FENCE_KEY_BYTES && value.len() == purge::FENCE_BYTES {
            Ok(())
        } else {
            Err(invalid_state())
        };
    }
    if !graph_key_tag(tag)
        && !matches!(tag, TAG_DOCUMENT..=TAG_IDEMPOTENCY | TAG_RETENTION | 0x30..=0x3b)
    {
        return Err(Error::Layout(format!(
            "no SQLite mapping for native record namespace {tag:#04x}"
        )));
    }
    let scope = key_scope(&mut tail)?;
    match tag {
        TAG_DOCUMENT => {
            let collection = take_text(&mut tail)?;
            if collection.starts_with(crate::document_query::optimizer_stats::NAMESPACE) {
                return Ok(());
            }
            if !cfg!(feature = "native-multimodel")
                && collection.starts_with('\0')
                && !collection.starts_with(crate::persistent_memory::NAMESPACE)
                && !collection.starts_with(crate::events::MATERIALIZED_QUERY_NAMESPACE)
            {
                return Err(Error::Invalid(
                    "graph/vector conversion requires the multimodel feature",
                ));
            }
            let (version, body) = decode_document(value)?;
            sql.prepare_cached("INSERT INTO documents VALUES(?1,?2,?3,?4,?5,?6)")?
                .execute(params![
                    scope.tenant,
                    scope.partition,
                    collection,
                    utf8(tail)?,
                    serde_json::to_string(&body)?,
                    version
                ])?;
        }
        TAG_EVENT => {
            let event =
                event_codec::decode(&scope, native.shard, &event_prefix(&scope), key, value)?;
            sql.prepare_cached("INSERT INTO change_events(tenant_id,partition_id,event_id,transaction_id,collection,record_id,operation,occurred_at_ms,conversation_id,topic,schema_version)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)")?.execute(params![scope.tenant,scope.partition,event.event_id,event.transaction_id,
                event.collection,event.record_id,event.operation,event.occurred_at_ms,event.conversation_id,event.topic,event.schema_version])?;
            sql.prepare_cached(
                "INSERT INTO source_streams(tenant,part,first_event,last_event) VALUES(?1,?2,?3,?3)
                ON CONFLICT(tenant,part) DO UPDATE SET last_event=excluded.last_event",
            )?
            .execute(params![scope.tenant, scope.partition, event.sequence])?;
        }
        TAG_FLOOR | TAG_HEAD if tail.is_empty() => {
            let count = i64::try_from(decode_counter(Some(value))?).map_err(|_| invalid_state())?;
            let column = if tag == TAG_FLOOR { "floor" } else { "head" };
            sql.prepare_cached(&format!(
                "INSERT INTO source_streams(tenant,part,{column}) VALUES(?1,?2,?3)
                ON CONFLICT(tenant,part) DO UPDATE SET {column}=excluded.{column}"
            ))?
            .execute(params![scope.tenant, scope.partition, count])?;
        }
        TAG_REVISION if tail.is_empty() => {
            sql.prepare_cached("INSERT INTO document_revision VALUES(?1,?2,?3)")?
                .execute(params![scope.tenant, scope.partition, decode_i64(value)?])?;
        }
        TAG_RETENTION if tail.is_empty() => {
            sql.prepare_cached("INSERT INTO partition_retention VALUES(?1,?2,?3)")?
                .execute(params![scope.tenant, scope.partition, decode_u32(value)?])?;
        }
        TAG_IDEMPOTENCY => {
            let id = take_text(&mut tail)?;
            if !tail.is_empty() {
                return Err(invalid_state());
            }
            let (fingerprint, receipt) = decode_idempotency(value)?;
            sql.prepare_cached("INSERT INTO idempotency VALUES(?1,?2,?3,?4,?5)")?
                .execute(params![
                    scope.tenant,
                    scope.partition,
                    id,
                    &fingerprint,
                    serde_json::to_string(&receipt)?
                ])?;
        }
        0x30..=0x39 => voice_store::transfer::export_row(sql, &scope, tag, tail, value)?,
        0x3a => {
            #[derive(serde::Deserialize)]
            struct Record {
                entry: crate::MemoryEntry,
            }
            let collection = take_text(&mut tail)?.to_owned();
            let Record { entry } = serde_json::from_slice(value)?;
            if entry.id != utf8(tail)? {
                return Err(invalid_state());
            }
            crate::memory::run(
                sql,
                &scope,
                MemoryRequest::Upsert {
                    collection,
                    entries: vec![entry],
                },
            )?;
        }
        0x3b => {
            #[derive(serde::Deserialize)]
            struct Info {
                count: u32,
                dimensions: usize,
            }
            let collection = take_text(&mut tail)?;
            let info: Info = serde_json::from_slice(value)?;
            let (count, dimensions): (u32, Option<u32>) = sql.query_row(
                "SELECT COUNT(*),MAX(length(embedding))/4 FROM memory_entries
                WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3",
                params![scope.tenant, scope.partition, collection],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            if !tail.is_empty()
                || count != info.count
                || dimensions.is_some_and(|n| n as usize != info.dimensions)
            {
                return Err(invalid_state());
            }
        }
        tag if graph_key_tag(tag) && cfg!(feature = "native-multimodel") => {
            sql.prepare_cached(
                "INSERT INTO graph_keys(tenant_id,partition_id,key,value) VALUES(?1,?2,?3,?4)",
            )?
            .execute(params![scope.tenant, scope.partition, key, value])?;
        }
        _ => return Err(invalid_state()),
    }
    Ok(())
}

//! Translate persisted voice state without replaying side effects or minting events.
use super::super::transfer::{Import, invalid_state, row_scope, visit};
use super::*;
use rusqlite::{Connection, params};

fn json<T: Serialize>(batch: &mut Import<'_>, k: Vec<u8>, value: &T) -> Result<()> {
    batch.put(k, serde_json::to_vec(value)?)
}

fn json_text<T: DeserializeOwned>(row: &rusqlite::Row<'_>, col: usize) -> Result<T> {
    Ok(serde_json::from_str(&row.get::<_, String>(col)?)?)
}

pub(crate) fn into_native(sql: &Connection, import: &mut Import<'_>) -> Result<()> {
    visit(
        sql,
        "SELECT tenant_id,partition_id,session_id,generation,turn_epoch,conversation_id,expires_at,lease_token,lease_expires_at FROM voice_sessions",
        |row| {
            let scope = row_scope(row)?;
            let session = VoiceSession {
                fence: SessionFence {
                    session_id: row.get(2)?,
                    generation: row.get(3)?,
                    turn_epoch: row.get(4)?,
                },
                conversation_id: row.get(5)?,
                expires_at: row
                    .get::<_, i64>(6)?
                    .try_into()
                    .map_err(|_| invalid_state())?,
            };
            let k = key(SESSION, &scope, &[&session.fence.session_id]);
            json(
                import,
                k,
                &StoredSession {
                    session,
                    token: row.get(7)?,
                    lease_expires: row
                        .get::<_, i64>(8)?
                        .try_into()
                        .map_err(|_| invalid_state())?,
                },
            )
        },
    )?;
    visit(
        sql,
        "SELECT DISTINCT tenant_id,partition_id FROM voice_sessions",
        |row| {
            let scope = row_scope(row)?;
            let now = i64::try_from(unix_seconds()?).map_err(|_| invalid_state())?;
            let mut stmt=sql.prepare_cached("SELECT expires_at FROM voice_sessions WHERE tenant_id=?1 AND partition_id=?2 AND expires_at>?3 LIMIT 257")?;
            let entries = stmt
                .query_map(params![scope.tenant, scope.partition, now], |r| {
                    r.get::<_, i64>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if entries.len() > 256 {
                return Err(invalid_state());
            }
            json(import, key(ACTIVE, &scope, &[]), &entries)
        },
    )?;
    visit(
        sql,
        "SELECT tenant_id,partition_id,version FROM voice_context_versions",
        |r| {
            json(
                import,
                key(VERSION, &row_scope(r)?, &[]),
                &r.get::<_, i64>(2)?,
            )
        },
    )?;
    visit(
        sql,
        "SELECT tenant_id,partition_id,session_id,generation,request_id,previous_epoch,interrupted,played_ms FROM voice_transitions",
        |r| {
            json(
                import,
                key(
                    TRANSITION,
                    &row_scope(r)?,
                    &[
                        &r.get::<_, String>(2)?,
                        &r.get::<_, String>(3)?,
                        &r.get::<_, String>(4)?,
                    ],
                ),
                &(
                    r.get::<_, i64>(5)?,
                    r.get::<_, bool>(6)?,
                    r.get::<_, Option<u32>>(7)?,
                ),
            )
        },
    )?;
    // Older SQLite layouts can have unresolved conversation IDs or tied context orders.
    // A native history key cannot represent those rows without changing retrieval order.
    if sql.prepare("SELECT 1 FROM voice_turns GROUP BY tenant_id,partition_id,conversation_id,context_order
        HAVING COUNT(*)>1 OR conversation_id IS NULL OR context_order<0 LIMIT 1")?.exists([])? {
        return Err(Error::Layout("unrepresentable legacy voice history order".into()));
    }
    visit(
        sql,
        "SELECT tenant_id,partition_id,session_id,generation,turn_epoch,transcript,generated,alignment,played_ms,conversation_id,context_order FROM voice_turns",
        |r| {
            let scope = row_scope(r)?;
            let fence = SessionFence {
                session_id: r.get(2)?,
                generation: r.get(3)?,
                turn_epoch: r.get(4)?,
            };
            import.put(
                turn_key(&scope, &fence, 0),
                r.get::<_, String>(5)?.into_bytes(),
            )?;
            import.put(
                turn_key(&scope, &fence, 1),
                r.get::<_, String>(6)?.into_bytes(),
            )?;
            if let Some(alignment) = r.get::<_, Option<String>>(7)? {
                let points: Vec<AlignmentPoint> = serde_json::from_str(&alignment)?;
                if points.is_empty() || points.len() > 4096 {
                    return Err(invalid_state());
                }
                let mut bytes = Vec::with_capacity(points.len() * 8);
                for point in points {
                    bytes.extend_from_slice(&point.end_ms.to_le_bytes());
                    bytes.extend_from_slice(
                        &u32::try_from(point.text_end)
                            .map_err(|_| invalid_state())?
                            .to_le_bytes(),
                    );
                }
                import.put(turn_key(&scope, &fence, 2), bytes)?;
            }
            let played: u32 = r.get(8)?;
            if played > 0 {
                json(import, turn_key(&scope, &fence, 3), &played)?;
            }
            let mut k = key(HISTORY, &scope, &[&r.get::<_, String>(9)?]);
            k.extend_from_slice(&(!(r.get::<_, i64>(10)? as u64)).to_be_bytes());
            json(import, k, &fence)
        },
    )?;
    visit(
        sql,
        "SELECT tenant_id,partition_id,conversation_id,id,text,embedding FROM voice_memories",
        |r| {
            let id: String = r.get(3)?;
            json(
                import,
                key(MEMORY, &row_scope(r)?, &[&r.get::<_, String>(2)?, &id]),
                &(id, r.get::<_, String>(4)?, json_text::<Vec<f64>>(r, 5)?),
            )
        },
    )?;
    visit(
        sql,
        "SELECT tenant_id,partition_id,conversation_id,COUNT(*) FROM voice_memories GROUP BY tenant_id,partition_id,conversation_id",
        |r| {
            let count: u32 = r.get(3)?;
            if count > 128 {
                return Err(invalid_state());
            }
            json(
                import,
                key(MEMORY_COUNT, &row_scope(r)?, &[&r.get::<_, String>(2)?]),
                &count,
            )
        },
    )?;
    visit(
        sql,
        "SELECT tenant_id,partition_id,session_id,version,body FROM voice_snapshots",
        |r| {
            json(
                import,
                key(SNAPSHOT, &row_scope(r)?, &[&r.get::<_, String>(2)?]),
                &VoiceSnapshot {
                    version: r.get(3)?,
                    value: json_text(r, 4)?,
                },
            )
        },
    )?;
    visit(
        sql,
        "SELECT tenant_id,partition_id,session_id,id,tool,arguments,external_id,claim,success,result FROM voice_tool_calls",
        |r| {
            let outcome = match (r.get::<_, Option<bool>>(8)?, r.get::<_, Option<String>>(9)?) {
                (Some(success), Some(result)) => Some((success, RawValue::from_string(result)?)),
                (None, None) => None,
                _ => return Err(invalid_state()),
            };
            json(
                import,
                key(
                    TOOL,
                    &row_scope(r)?,
                    &[&r.get::<_, String>(2)?, &r.get::<_, String>(3)?],
                ),
                &StoredTool {
                    tool: r.get(4)?,
                    arguments: RawValue::from_string(r.get(5)?)?,
                    external_id: r.get(6)?,
                    claim: r.get(7)?,
                    outcome,
                },
            )
        },
    )
}

pub(crate) fn prepare_export(sql: &Connection) -> Result<()> {
    sql.execute_batch("CREATE TEMP TABLE convert_turns(tenant TEXT,part TEXT,session TEXT,generation TEXT,epoch INTEGER,
        transcript TEXT,generated TEXT,alignment TEXT,played INTEGER,conversation TEXT,turn_order INTEGER,
        PRIMARY KEY(tenant,part,session,generation,epoch)) WITHOUT ROWID;")?;
    Ok(())
}

pub(crate) fn finish_export(sql: &Connection) -> Result<()> {
    if sql.prepare("SELECT 1 FROM convert_turns WHERE transcript IS NULL OR generated IS NULL OR conversation IS NULL LIMIT 1")?.exists([])? {
        return Err(Error::Layout("incomplete native turn or history entry".into()));
    }
    sql.execute_batch("INSERT INTO voice_turns(tenant_id,partition_id,session_id,generation,turn_epoch,transcript,generated,alignment,played_ms,conversation_id,context_order)
       SELECT tenant,part,session,generation,epoch,transcript,generated,alignment,coalesce(played,0),conversation,turn_order FROM convert_turns;
       DROP TABLE convert_turns;")?;
    Ok(())
}

pub(crate) fn export_row(
    sql: &Connection,
    scope: &Scope,
    tag: u8,
    mut tail: &[u8],
    bytes: &[u8],
) -> Result<()> {
    match tag {
        SESSION => {
            let id = take_text(&mut tail)?;
            let stored: StoredSession = serde_json::from_slice(bytes)?;
            let session = stored.session;
            if session.fence.session_id != id {
                return Err(invalid_state());
            }
            sql.prepare_cached("INSERT INTO voice_sessions VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)")?
                .execute(params![
                    scope.tenant,
                    scope.partition,
                    id,
                    session.conversation_id,
                    session.fence.generation,
                    session.fence.turn_epoch,
                    i64::try_from(session.expires_at).map_err(|_| invalid_state())?,
                    stored.token,
                    i64::try_from(stored.lease_expires).map_err(|_| invalid_state())?
                ])?;
        }
        VERSION => {
            sql.prepare_cached("INSERT INTO voice_context_versions VALUES(?1,?2,?3)")?
                .execute(params![
                    scope.tenant,
                    scope.partition,
                    serde_json::from_slice::<i64>(bytes)?
                ])?;
        }
        ACTIVE => {
            let expiry: Vec<u64> = serde_json::from_slice(bytes)?;
            if expiry.len() > 256 {
                return Err(invalid_state());
            }
        }
        TRANSITION => {
            let session = take_text(&mut tail)?;
            let generation = take_text(&mut tail)?;
            let request = take_text(&mut tail)?;
            let (previous, interrupted, played): (i64, bool, Option<u32>) =
                serde_json::from_slice(bytes)?;
            sql.prepare_cached("INSERT INTO voice_transitions VALUES(?1,?2,?3,?4,?5,?6,?7,?8)")?
                .execute(params![
                    scope.tenant,
                    scope.partition,
                    session,
                    generation,
                    request,
                    previous,
                    interrupted,
                    played
                ])?;
        }
        TURN => {
            let session = take_text(&mut tail)?;
            let generation = take_text(&mut tail)?;
            let (epoch, field) = tail.split_at_checked(8).ok_or_else(invalid_state)?;
            let epoch = i64::from_be_bytes(epoch.try_into().expect("eight bytes"));
            let (col, value) = match field {
                [0] => (
                    "transcript",
                    rusqlite::types::Value::Text(
                        std::str::from_utf8(bytes)
                            .map_err(|_| invalid_state())?
                            .into(),
                    ),
                ),
                [1] => (
                    "generated",
                    rusqlite::types::Value::Text(
                        std::str::from_utf8(bytes)
                            .map_err(|_| invalid_state())?
                            .into(),
                    ),
                ),
                [2] => {
                    let (pairs, rest) = bytes.as_chunks::<8>();
                    if pairs.is_empty() || pairs.len() > 4096 || !rest.is_empty() {
                        return Err(invalid_state());
                    }
                    let points = pairs
                        .iter()
                        .map(|p| AlignmentPoint {
                            end_ms: u32::from_le_bytes(p[..4].try_into().unwrap()),
                            text_end: u32::from_le_bytes(p[4..].try_into().unwrap()) as usize,
                        })
                        .collect::<Vec<_>>();
                    (
                        "alignment",
                        rusqlite::types::Value::Text(serde_json::to_string(&points)?),
                    )
                }
                [3] => (
                    "played",
                    rusqlite::types::Value::Integer(i64::from(serde_json::from_slice::<u32>(
                        bytes,
                    )?)),
                ),
                _ => return Err(invalid_state()),
            };
            sql.prepare_cached(&format!("INSERT INTO convert_turns(tenant,part,session,generation,epoch,{col}) VALUES(?1,?2,?3,?4,?5,?6)
                ON CONFLICT(tenant,part,session,generation,epoch) DO UPDATE SET {col}=excluded.{col}"))?.execute(params![scope.tenant,scope.partition,session,generation,epoch,value])?;
            return Ok(());
        }
        HISTORY => {
            let conversation = take_text(&mut tail)?;
            let order = i64::try_from(!u64::from_be_bytes(
                tail.try_into().map_err(|_| invalid_state())?,
            ))
            .map_err(|_| invalid_state())?;
            let fence: SessionFence = serde_json::from_slice(bytes)?;
            if sql.prepare_cached("UPDATE convert_turns SET conversation=?6,turn_order=?7 WHERE tenant=?1 AND part=?2 AND session=?3 AND generation=?4 AND epoch=?5 AND conversation IS NULL")?
                .execute(params![scope.tenant,scope.partition,fence.session_id,fence.generation,fence.turn_epoch,conversation,order])?!=1 {
                return Err(invalid_state());
            }
            return Ok(());
        }
        MEMORY => {
            let conversation = take_text(&mut tail)?;
            let id = take_text(&mut tail)?;
            let (stored, text, embedding): (String, String, Vec<f64>) =
                serde_json::from_slice(bytes)?;
            if stored != id {
                return Err(invalid_state());
            }
            sql.prepare_cached("INSERT INTO voice_memories VALUES(?1,?2,?3,?4,?5,?6)")?
                .execute(params![
                    scope.tenant,
                    scope.partition,
                    conversation,
                    id,
                    text,
                    serde_json::to_string(&embedding)?
                ])?;
        }
        MEMORY_COUNT => {
            let conversation = take_text(&mut tail)?;
            let stored: u32 = serde_json::from_slice(bytes)?;
            let count:u32=sql.query_row("SELECT COUNT(*) FROM voice_memories WHERE tenant_id=?1 AND partition_id=?2 AND conversation_id=?3",
                params![scope.tenant,scope.partition,conversation],|r|r.get(0))?;
            if stored != count || count > 128 {
                return Err(invalid_state());
            }
        }
        SNAPSHOT => {
            let session = take_text(&mut tail)?;
            let snap: VoiceSnapshot = serde_json::from_slice(bytes)?;
            sql.prepare_cached("INSERT INTO voice_snapshots VALUES(?1,?2,?3,?4,?5)")?
                .execute(params![
                    scope.tenant,
                    scope.partition,
                    session,
                    snap.version,
                    serde_json::to_string(&snap.value)?
                ])?;
        }
        TOOL => {
            let session = take_text(&mut tail)?;
            let id = take_text(&mut tail)?;
            let tool: StoredTool = serde_json::from_slice(bytes)?;
            let (success, result) = tool
                .outcome
                .map(|(ok, value)| (Some(ok), Some(value.get().to_string())))
                .unwrap_or_default();
            sql.prepare_cached(
                "INSERT INTO voice_tool_calls VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            )?
            .execute(params![
                scope.tenant,
                scope.partition,
                session,
                id,
                tool.tool,
                tool.arguments.get(),
                tool.external_id,
                tool.claim,
                success,
                result
            ])?;
        }
        _ => return Err(invalid_state()),
    }
    if !tail.is_empty() {
        return Err(invalid_state());
    }
    Ok(())
}

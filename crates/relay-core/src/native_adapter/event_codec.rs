//! Native outbox value formats. Both formats share the scoped event key.
use super::{ChangeEvent, Error, RANDOM_ID_BYTES, Result, Scope, ShardId};

const V1: [u8; 2] = [0, 1];
const CONVERSATION: u8 = 1;
const TOPIC: u8 = 2;
const SCHEMA_VERSION: u32 = 2;

#[derive(Clone, Copy)]
pub(super) enum Operation {
    Insert,
    Update,
    Upsert,
    Delete,
    FinalizeTurn,
    WorkflowStatus,
    #[cfg(feature = "workflow-event-triggers")]
    VoiceLifecycle(crate::VoiceLifecycleTransition),
}

impl Operation {
    fn decode(code: u8) -> Result<Self> {
        match code {
            1 => Ok(Self::Insert),
            2 => Ok(Self::Update),
            3 => Ok(Self::Upsert),
            4 => Ok(Self::Delete),
            5 => Ok(Self::FinalizeTurn),
            _ => Err(corrupt()),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Upsert => "upsert",
            Self::Delete => "delete",
            Self::FinalizeTurn => "finalize_turn",
            Self::WorkflowStatus => crate::events::WORKFLOW_STATUS_OPERATION,
            #[cfg(feature = "workflow-event-triggers")]
            Self::VoiceLifecycle(transition) => transition.operation(),
        }
    }

    fn compact_code(self) -> Option<u8> {
        match self {
            Self::Insert => Some(1),
            Self::Update => Some(2),
            Self::Upsert => Some(3),
            Self::Delete => Some(4),
            Self::FinalizeTurn => Some(5),
            Self::WorkflowStatus => None,
            #[cfg(feature = "workflow-event-triggers")]
            Self::VoiceLifecycle(_) => None,
        }
    }
}

pub(super) struct Event<'a> {
    pub event_id: &'a [u8; RANDOM_ID_BYTES],
    pub transaction_id: &'a [u8; RANDOM_ID_BYTES],
    pub occurred_at_ms: i64,
    pub collection: &'a str,
    pub record_id: &'a str,
    pub operation: Operation,
    pub conversation_id: Option<&'a str>,
    pub topic: Option<&'a str>,
}

impl Event<'_> {
    pub fn encode(
        &self,
        compact: bool,
        scope: &Scope,
        shard: ShardId,
        sequence: i64,
    ) -> Result<Vec<u8>> {
        // Workflow progress and lifecycle events use the existing JSON
        // envelope so earlier readers retain access to persisted events.
        let Some(operation) = self.operation.compact_code().filter(|_| compact) else {
            return Ok(serde_json::to_vec(
                &self.materialize(scope, shard, sequence),
            )?);
        };
        let fields = [
            Some(self.collection),
            Some(self.record_id),
            self.conversation_id,
            self.topic,
        ];
        let flags = (u8::from(self.conversation_id.is_some()) * CONVERSATION)
            | (u8::from(self.topic.is_some()) * TOPIC);
        let bytes = 12
            + 2 * RANDOM_ID_BYTES
            + fields
                .iter()
                .flatten()
                .map(|text| 2 + text.len())
                .sum::<usize>();
        let mut value = Vec::with_capacity(bytes);
        value.extend_from_slice(&V1);
        value.extend_from_slice(&[operation, flags]);
        value.extend_from_slice(&self.occurred_at_ms.to_le_bytes());
        value.extend_from_slice(self.event_id);
        value.extend_from_slice(self.transaction_id);
        for text in fields.into_iter().flatten() {
            let size = u16::try_from(text.len())
                .map_err(|_| Error::Invalid("native event field exceeds 65535 bytes"))?;
            value.extend_from_slice(&size.to_le_bytes());
            value.extend_from_slice(text.as_bytes());
        }
        Ok(value)
    }

    fn materialize(&self, scope: &Scope, shard: ShardId, sequence: i64) -> ChangeEvent {
        ChangeEvent {
            event_id: hex::encode(self.event_id),
            tenant_id: scope.tenant.clone(),
            partition_id: scope.partition.clone(),
            shard_id: shard,
            occurred_at_ms: self.occurred_at_ms,
            schema_version: SCHEMA_VERSION,
            transaction_id: hex::encode(self.transaction_id),
            sequence,
            collection: self.collection.to_owned(),
            record_id: self.record_id.to_owned(),
            operation: self.operation.name().to_owned(),
            conversation_id: self.conversation_id.map(str::to_owned),
            topic: self.topic.map(str::to_owned),
        }
    }
}

fn corrupt() -> Error {
    Error::Layout("invalid native outbox record".into())
}

fn take<'a, const N: usize>(bytes: &mut &'a [u8]) -> Result<&'a [u8; N]> {
    let (field, rest) = bytes.split_first_chunk::<N>().ok_or_else(corrupt)?;
    *bytes = rest;
    Ok(field)
}

fn text<'a>(bytes: &mut &'a [u8]) -> Result<&'a str> {
    let size = usize::from(u16::from_le_bytes(*take(bytes)?));
    let (field, rest) = bytes.split_at_checked(size).ok_or_else(corrupt)?;
    *bytes = rest;
    std::str::from_utf8(field).map_err(|_| corrupt())
}

pub(super) fn decode(
    scope: &Scope,
    shard: ShardId,
    prefix: &[u8],
    key: &[u8],
    value: &[u8],
) -> Result<ChangeEvent> {
    let key_tail = key.strip_prefix(prefix).ok_or_else(corrupt)?;
    let sequence = i64::from_be_bytes(key_tail.try_into().map_err(|_| corrupt())?);
    if sequence <= 0 {
        return Err(corrupt());
    }
    if value.first() != Some(&V1[0]) {
        let event: ChangeEvent = serde_json::from_slice(value)?;
        if event.sequence != sequence
            || event.shard_id != shard
            || event.tenant_id != scope.tenant
            || event.partition_id != scope.partition
        {
            return Err(corrupt());
        }
        return Ok(event);
    }

    let mut bytes = value.strip_prefix(&V1).ok_or_else(corrupt)?;
    let [opcode, flags] = *take(&mut bytes)?;
    if flags & !(CONVERSATION | TOPIC) != 0 {
        return Err(corrupt());
    }
    let event = Event {
        operation: Operation::decode(opcode)?,
        occurred_at_ms: i64::from_le_bytes(*take(&mut bytes)?),
        event_id: take(&mut bytes)?,
        transaction_id: take(&mut bytes)?,
        collection: text(&mut bytes)?,
        record_id: text(&mut bytes)?,
        conversation_id: (flags & CONVERSATION != 0)
            .then(|| text(&mut bytes))
            .transpose()?,
        topic: (flags & TOPIC != 0).then(|| text(&mut bytes)).transpose()?,
    };
    if !bytes.is_empty() {
        return Err(corrupt());
    }
    Ok(event.materialize(scope, shard, sequence))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_preserves_all_fields_and_rejects_invalid_encodings() {
        let scope = super::super::scope("tenant", "partition");
        let prefix = super::super::event_prefix(&scope);
        let key = super::super::event_key(&scope, 1234);
        let event = Event {
            event_id: &[0xab; RANDOM_ID_BYTES],
            transaction_id: &[0x34; RANDOM_ID_BYTES],
            collection: "papers",
            record_id: "évidence",
            operation: Operation::Delete,
            conversation_id: Some(""),
            topic: Some("old\"tag"),
            occurred_at_ms: 1234567000,
        };
        let legacy = event.encode(false, &scope, 1, 1234).unwrap();
        let compact = event.encode(true, &scope, 1, 1234).unwrap();
        assert!(compact.len() * 2 < legacy.len());
        assert_eq!(
            decode(&scope, 1, &prefix, &key, &compact).unwrap(),
            decode(&scope, 1, &prefix, &key, &legacy).unwrap(),
        );
        let wrong_key = super::super::event_key(&scope, 1235);
        assert!(decode(&scope, 1, &prefix, &wrong_key, &legacy).is_err());
        assert!(decode(&scope, 2, &prefix, &key, &legacy).is_err());
        for len in 1..compact.len() {
            assert!(decode(&scope, 1, &prefix, &key, &compact[..len]).is_err());
        }
        for (at, code) in [(1, 0xff), (2, 0xff), (3, 0xff), (46, 0xff)] {
            let mut invalid = compact.clone();
            invalid[at] = code;
            assert!(decode(&scope, 1, &prefix, &key, &invalid).is_err());
        }
        let mut trailing = compact.clone();
        trailing.push(0);
        assert!(decode(&scope, 1, &prefix, &key, &trailing).is_err());
    }
}

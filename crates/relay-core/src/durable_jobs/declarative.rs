//! Versioned declarative tasks consume receipts produced by the existing tool ledger.
use super::*;

pub(super) const MAX_STEPS: usize = 8;
pub(super) const MAX_ATTEMPTS: u8 = 8;
pub(super) const MAX_TTL_SECONDS: u32 = 86_400;
const MAX_CONTEXT_BYTES: usize = 32_768;
const MAX_CONTEXT_TOKENS: usize = 8192;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeclaredTaskDefinition {
    pub version: u8,
    pub ttl_seconds: u32,
    pub max_context_bytes: usize,
    pub max_context_tokens: usize,
    pub max_tool_attempts: u8,
    pub max_delegations: u8,
    pub steps: Vec<DeclaredTaskStep>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DeclaredTaskStep {
    Model {
        key: String,
        operation: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        skip_next_unless: Option<String>,
    },
    Tool {
        key: String,
        operation: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        skip_next_unless: Option<String>,
    },
    Approval {
        key: String,
    },
}

impl DeclaredTaskStep {
    fn key(&self) -> &str {
        match self {
            Self::Model { key, .. } | Self::Tool { key, .. } | Self::Approval { key } => key,
        }
    }

    pub(super) fn external(&self) -> Option<(&str, &str, Option<&str>)> {
        match self {
            Self::Model {
                key,
                operation,
                skip_next_unless,
            }
            | Self::Tool {
                key,
                operation,
                skip_next_unless,
            } => Some((key, operation, skip_next_unless.as_deref())),
            Self::Approval { .. } => None,
        }
    }
}

impl DeclaredTaskDefinition {
    pub(super) fn validate(&self) -> Result<()> {
        if self.version != 1
            || !(1..=MAX_TTL_SECONDS).contains(&self.ttl_seconds)
            || !(1..=MAX_CONTEXT_BYTES).contains(&self.max_context_bytes)
            || !(1..=MAX_CONTEXT_TOKENS).contains(&self.max_context_tokens)
            || !(1..=MAX_ATTEMPTS).contains(&self.max_tool_attempts)
            || self.max_delegations > 1
            || !(1..=MAX_STEPS).contains(&self.steps.len())
        {
            return Err(Error::Invalid(
                "invalid declarative task definition or budget",
            ));
        }
        let mut keys = std::collections::BTreeSet::new();
        for (index, step) in self.steps.iter().enumerate() {
            validate_name(step.key())?;
            if !keys.insert(step.key()) {
                return Err(Error::Invalid("duplicate declarative step key"));
            }
            if let Some((_, operation, condition)) = step.external() {
                validate_name(operation)?;
                if let Some(field) = condition {
                    validate_name(field)?;
                    if index + 1 >= self.steps.len() {
                        return Err(Error::Invalid("conditional step must have a successor"));
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DeclaredStepEvidence {
    Ledger { id: String, revision: i64 },
    Approval,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DeclaredStepReceipt {
    Ledger { id: String, revision: i64 },
    Approval,
    Skipped,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct DeclaredExecution {
    pub definition: DeclaredTaskDefinition,
    pub expires_at_ms: i64,
    pub delegations: u8,
    pub receipts: Vec<DeclaredStepReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserved_call_id: Option<String>,
}

impl DeclaredExecution {
    pub(super) fn new(definition: DeclaredTaskDefinition, now: i64) -> Self {
        Self {
            expires_at_ms: now.saturating_add(i64::from(definition.ttl_seconds) * 1000),
            definition,
            delegations: 0,
            receipts: Vec::new(),
            reserved_call_id: None,
        }
    }

    pub(super) fn current(&self) -> Option<&DeclaredTaskStep> {
        self.definition.steps.get(self.receipts.len())
    }

    pub(crate) fn has_receipt(&self, id: &str, revision: i64) -> bool {
        self.receipts.iter().any(|receipt| {
            matches!(receipt, DeclaredStepReceipt::Ledger { id: prior, revision: version }
                if prior == id && *version == revision)
        })
    }
}

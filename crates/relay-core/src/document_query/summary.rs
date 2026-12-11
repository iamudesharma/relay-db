use std::{cmp::Ordering, collections::BTreeSet};

use serde_json::{Number, Value};

use super::{
    DocumentFieldStatistics, DocumentGroupKey, FullDocumentAggregate,
    plan::{MAX_GROUPS, compare_number},
};
use crate::{Error, Result};

#[derive(Default)]
pub(super) struct Aggregate {
    pub(super) count: u32,
    pub(super) sum: f64,
    pub(super) numeric_count: u32,
    min: Option<Number>,
    max: Option<Number>,
}

impl Aggregate {
    pub(super) fn add(&mut self, value: Option<&Value>, extrema: bool) -> Result<()> {
        self.count += 1;
        let Some(Value::Number(number)) = value else {
            return Ok(());
        };
        self.sum += number.as_f64().expect("finite JSON number");
        if !self.sum.is_finite() {
            return Err(Error::Invalid("document sum exceeds finite range"));
        }
        self.numeric_count += 1;
        if extrema {
            if self
                .min
                .as_ref()
                .is_none_or(|min| compare_number(number, min).is_lt())
            {
                self.min = Some(number.clone());
            }
            if self
                .max
                .as_ref()
                .is_none_or(|max| compare_number(number, max).is_gt())
            {
                self.max = Some(number.clone());
            }
        }
        Ok(())
    }

    pub(super) fn values(self) -> FullDocumentAggregate {
        let sum = (self.numeric_count != 0).then_some(self.sum);
        FullDocumentAggregate {
            count: self.count,
            numeric_count: self.numeric_count,
            sum,
            min: self.min,
            max: self.max,
            avg: sum.map(|value| value / f64::from(self.numeric_count)),
        }
    }
}

impl DocumentGroupKey {
    pub(crate) fn from_value(value: Option<&Value>) -> Option<Self> {
        Some(match value {
            None => Self::Missing,
            Some(Value::Null) => Self::Null,
            Some(Value::Bool(value)) => Self::Boolean(*value),
            Some(Value::Number(value)) => Self::Number(value.clone()),
            Some(Value::String(value)) if value.len() <= 256 => Self::Text(value.clone()),
            _ => return None,
        })
    }

    fn sort_rank(&self) -> u8 {
        match self {
            Self::Missing => 0,
            Self::Null => 1,
            Self::Boolean(_) => 2,
            Self::Number(_) => 3,
            Self::Text(_) => 4,
        }
    }
}

impl Ord for DocumentGroupKey {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Boolean(a), Self::Boolean(b)) => a.cmp(b),
            (Self::Number(a), Self::Number(b)) => compare_number(a, b),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            _ => self.sort_rank().cmp(&other.sort_rank()),
        }
    }
}

impl PartialOrd for DocumentGroupKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for DocumentGroupKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for DocumentGroupKey {}

#[derive(Default)]
pub(super) struct FieldSample {
    scalar: u32,
    missing: u32,
    null: u32,
    unsupported: u32,
    distinct: BTreeSet<DocumentGroupKey>,
    capped: bool,
}

impl FieldSample {
    pub(super) fn add(&mut self, value: Option<&Value>) {
        match DocumentGroupKey::from_value(value) {
            Some(DocumentGroupKey::Missing) => self.missing += 1,
            Some(DocumentGroupKey::Null) => self.null += 1,
            None => self.unsupported += 1,
            Some(scalar) => {
                self.scalar += 1;
                if self.distinct.len() < MAX_GROUPS as usize {
                    self.distinct.insert(scalar);
                } else if !self.capped {
                    self.capped = !self.distinct.contains(&scalar);
                }
            }
        }
    }

    pub(super) fn values(self, field: String) -> DocumentFieldStatistics {
        DocumentFieldStatistics {
            field,
            scalar_rows: self.scalar,
            missing_rows: self.missing,
            null_rows: self.null,
            unsupported_rows: self.unsupported,
            distinct_scalars: self.distinct.len() as u32,
            distinct_capped: self.capped,
        }
    }
}

//! Experimental ordered index records, maintained by the caller in its native transaction.
use std::collections::BTreeMap;

use crate::{Error, Result, Snapshot, TransactionView, WriteBatch};

const MAX_PARTS: usize = 16;
const MAX_KEY: usize = 1024;

#[derive(Clone, Copy, Debug)]
pub enum Component<'a> {
    Bool(bool),
    Signed(i64),
    Unsigned(u64),
    Float(f64),
    Text(&'a str),
    Bytes(&'a [u8]),
}

pub struct IndexChange<'a> {
    pub row: &'a [u8],
    pub before: Option<&'a [Component<'a>]>,
    pub after: Option<&'a [Component<'a>]>,
}

/// The namespace must be reserved by the database owner for these index records.
pub struct SecondaryIndex {
    prefix: Vec<u8>,
    unique: bool,
}

pub struct IndexPage<'a> {
    pub rows: Vec<Vec<u8>>,
    pub next: Option<IndexCursor<'a>>,
}

#[derive(Clone)]
pub struct IndexCursor<'a> {
    key: Vec<u8>,
    lower: Vec<u8>,
    upper: Vec<u8>,
    snapshot: &'a Snapshot,
}

impl SecondaryIndex {
    pub fn new(namespace: &[u8], name: &str, unique: bool) -> Result<Self> {
        if namespace.is_empty() || namespace.len() > 160 || name.is_empty() || name.len() > 80 {
            return Err(Error::Unsupported(
                "secondary index namespace or name length",
            ));
        }
        let mut prefix = b"\xffrelay/index/".to_vec();
        encode_bytes(&mut prefix, namespace);
        encode_bytes(&mut prefix, name.as_bytes());
        prefix.push(u8::from(unique));
        Ok(Self { prefix, unique })
    }

    /// Stage index changes alongside authoritative records. A failure leaves the
    /// caller's batch untouched. Each index should be staged once per transaction.
    pub fn stage(
        &self,
        view: &TransactionView<'_>,
        changes: &[IndexChange<'_>],
        batch: &mut WriteBatch,
    ) -> Result<()> {
        if changes.len() > 128 {
            return Err(Error::Overloaded);
        }
        let mut pending = BTreeMap::<Vec<u8>, Option<Vec<u8>>>::new();
        for change in changes {
            let before = change
                .before
                .map(|values| self.record_key(values, change.row))
                .transpose()?;
            let after = change
                .after
                .map(|values| self.record_key(values, change.row))
                .transpose()?;
            if before == after {
                continue;
            }
            if let Some(key) = before {
                if current(view, &pending, &key)?.as_deref() != Some(change.row) {
                    return Err(Error::Conflict);
                }
                pending.insert(key, None);
            }
            if let Some(key) = after {
                if current(view, &pending, &key)?.is_some() {
                    return Err(Error::Conflict);
                }
                pending.insert(key, Some(change.row.to_vec()));
            }
        }
        for (key, value) in pending {
            if let Some(row) = value {
                batch.put(key, row);
            } else {
                batch.delete(key);
            }
        }
        Ok(())
    }

    /// Prefix pagination over one pinned snapshot. Order is by typed tuple then row.
    pub fn scan_prefix<'a>(
        &self,
        snapshot: &'a Snapshot,
        components: &[Component<'_>],
        cursor: Option<&IndexCursor<'a>>,
        limit: usize,
    ) -> Result<IndexPage<'a>> {
        let prefix = self.key_prefix(components)?;
        let mut upper = prefix.clone();
        let end = upper
            .iter()
            .rposition(|b| *b != 255)
            .expect("namespace starts with fixed magic");
        upper.truncate(end + 1);
        upper[end] += 1;
        Self::page(snapshot, prefix, upper, cursor, limit)
    }

    /// Scan typed tuples in [lower, upper) using the same snapshot for every page.
    pub fn scan_range<'a>(
        &self,
        snapshot: &'a Snapshot,
        lower: &[Component<'_>],
        upper: &[Component<'_>],
        cursor: Option<&IndexCursor<'a>>,
        limit: usize,
    ) -> Result<IndexPage<'a>> {
        Self::page(
            snapshot,
            self.key_prefix(lower)?,
            self.key_prefix(upper)?,
            cursor,
            limit,
        )
    }

    fn page<'a>(
        snapshot: &'a Snapshot,
        lower: Vec<u8>,
        upper: Vec<u8>,
        cursor: Option<&IndexCursor<'a>>,
        limit: usize,
    ) -> Result<IndexPage<'a>> {
        if !(1..=100).contains(&limit) {
            return Err(Error::Unsupported("index page limit must be 1–100"));
        }
        let start = match cursor {
            Some(cursor)
                if std::ptr::eq(cursor.snapshot, snapshot)
                    && cursor.lower == lower
                    && cursor.upper == upper =>
            {
                let mut key = cursor.key.clone();
                key.push(0);
                key
            }
            Some(_) => return Err(Error::Conflict),
            None => lower.clone(),
        };
        let mut records = snapshot.range(Some(&start), Some(&upper), limit + 1)?;
        let next = if records.len() > limit {
            records.pop();
            Some(IndexCursor {
                key: records[limit - 1].0.clone(),
                lower,
                upper,
                snapshot,
            })
        } else {
            None
        };
        Ok(IndexPage {
            rows: records.into_iter().map(|(_, row)| row).collect(),
            next,
        })
    }

    pub fn key_prefix(&self, components: &[Component<'_>]) -> Result<Vec<u8>> {
        if components.len() > MAX_PARTS {
            return Err(Error::KeyTooLarge);
        }
        let mut key = self.prefix.clone();
        for component in components {
            let (tag, data) = match component {
                Component::Bool(value) => (1, u64::from(*value)),
                Component::Signed(value) => (2, (*value as u64) ^ (1 << 63)),
                Component::Unsigned(value) => (3, *value),
                Component::Float(value) if value.is_finite() => {
                    let bits = if *value == 0. { 0 } else { value.to_bits() };
                    (
                        4,
                        if bits >> 63 == 1 {
                            !bits
                        } else {
                            bits ^ (1 << 63)
                        },
                    )
                }
                Component::Float(_) => return Err(Error::Unsupported("non-finite index float")),
                Component::Text(value) => {
                    key.push(5);
                    encode_bounded(&mut key, value.as_bytes())?;
                    continue;
                }
                Component::Bytes(value) => {
                    key.push(6);
                    encode_bounded(&mut key, value)?;
                    continue;
                }
            };
            key.push(tag);
            key.extend_from_slice(&data.to_be_bytes());
            if key.len() > MAX_KEY {
                return Err(Error::KeyTooLarge);
            }
        }
        Ok(key)
    }

    pub fn record_key(&self, parts: &[Component<'_>], row: &[u8]) -> Result<Vec<u8>> {
        if row.is_empty() || row.len() > 128 {
            return Err(Error::KeyTooLarge);
        }
        let mut key = self.key_prefix(parts)?;
        key.push(0);
        if !self.unique {
            encode_bounded(&mut key, row)?;
        }
        Ok(key)
    }
}

fn current(
    view: &TransactionView<'_>,
    pending: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    key: &[u8],
) -> Result<Option<Vec<u8>>> {
    match pending.get(key) {
        Some(value) => Ok(value.clone()),
        None => view.get(key),
    }
}

fn encode_bounded(key: &mut Vec<u8>, value: &[u8]) -> Result<()> {
    if value.len() > MAX_KEY || key.len() + value.len() + 2 > MAX_KEY {
        return Err(Error::KeyTooLarge);
    }
    encode_bytes(key, value);
    if key.len() > MAX_KEY {
        return Err(Error::KeyTooLarge);
    }
    Ok(())
}

fn encode_bytes(key: &mut Vec<u8>, value: &[u8]) {
    for &byte in value {
        key.push(byte);
        if byte == 0 {
            key.push(255);
        }
    }
    key.extend_from_slice(&[0, 0]);
}

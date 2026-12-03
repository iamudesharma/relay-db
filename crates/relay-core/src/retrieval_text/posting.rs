//! Sorted contiguous posting lists with inline single-token positions.
use std::mem::size_of;

pub(super) struct PositionList {
    first: u16,
    multiple: Option<Box<[u16]>>,
}

impl From<Vec<u16>> for PositionList {
    fn from(offsets: Vec<u16>) -> Self {
        Self {
            first: offsets[0],
            multiple: (offsets.len() > 1).then(|| offsets.into_boxed_slice()),
        }
    }
}

impl PositionList {
    pub(super) fn offsets(&self) -> &[u16] {
        self.multiple
            .as_deref()
            .unwrap_or_else(|| std::slice::from_ref(&self.first))
    }

    pub(super) fn heap_bytes(&self) -> usize {
        self.multiple
            .as_ref()
            .map_or(0, |p| allocation(size_of::<u16>() * p.len()))
    }
}

/// Includes a fixed allowance for allocation overhead and size-class rounding.
/// Small allocations are the dominant case. The extra 12.5% scales for large lists.
pub(crate) fn allocation(bytes: usize) -> usize {
    if bytes == 0 {
        0
    } else {
        bytes + bytes.div_ceil(8) + 32
    }
}

pub(super) struct SortedList<T>(Vec<(u32, T)>);

impl<T> Default for SortedList<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<T> SortedList<T> {
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn get(&self, row: u32) -> Option<&T> {
        self.0
            .binary_search_by_key(&row, |v| v.0)
            .ok()
            .map(|i| &self.0[i].1)
    }

    pub(super) fn insert(&mut self, row: u32, value: T) {
        let off = self.0.binary_search_by_key(&row, |v| v.0);
        match off {
            Ok(i) => self.0[i].1 = value,
            Err(i) => {
                if self.0.len() == self.0.capacity() {
                    self.0.reserve_exact(self.0.len().max(1));
                }
                self.0.insert(i, (row, value));
            }
        }
    }

    pub(super) fn remove(&mut self, row: u32) -> bool {
        self.0
            .binary_search_by_key(&row, |v| v.0)
            .ok()
            .is_some_and(|i| {
                self.0.remove(i);
                true
            })
    }

    pub(super) fn bytes(&self) -> usize {
        allocation(self.0.capacity() * size_of::<(u32, T)>())
    }

    /// Growth of the retained charge and temporary allowance while moving the list.
    pub(super) fn incoming(&self) -> (usize, usize) {
        if self.0.len() < self.0.capacity() {
            return (0, 0);
        }
        let slots = self.0.len() + self.0.len().max(1);
        (
            allocation(slots * size_of::<(u32, T)>()) - self.bytes(),
            self.bytes(),
        )
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&u32, &T)> {
        self.0.iter().map(|(row, value)| (row, value))
    }
}

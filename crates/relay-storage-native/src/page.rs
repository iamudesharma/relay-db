use crate::{Result, crc::CRC32C, error::Error};

pub type PageId = u32;
pub const PAGE_SIZE: usize = 4096;
const MAGIC: u32 = 0x524C_4E50; // "RLNP"
const HEADER: usize = 40;
const CHECKSUM_OFFSET: usize = 32;
pub const MAX_VALUE_BYTES: usize = 64 * 1024;
const OVERFLOW_FLAG: u32 = 1 << 31;
pub(crate) const INLINE_LIMIT: usize = 1024;
pub(crate) const OVERFLOW_CHUNK: usize = PAGE_SIZE - HEADER - 10;
const MAX_CELL: usize = PAGE_SIZE - HEADER - 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum PageType {
    Meta = 1,
    FreeList = 2,
    Leaf = 3,
    Internal = 4,
    Overflow = 5,
}

impl PageType {
    fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::Meta),
            2 => Some(Self::FreeList),
            3 => Some(Self::Leaf),
            4 => Some(Self::Internal),
            5 => Some(Self::Overflow),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum LeafValue<'a> {
    Inline(&'a [u8]),
    Overflow { head: PageId, bytes: usize },
}

impl LeafValue<'_> {
    pub fn stored_len(self) -> usize {
        match self {
            Self::Inline(bytes) => bytes.len(),
            Self::Overflow { .. } => 4,
        }
    }
}

/// One checksummed page. Pages are immutable after they are published.
#[derive(Clone)]
pub struct Page {
    bytes: Box<[u8; PAGE_SIZE]>,
}

impl std::fmt::Debug for Page {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Page")
            .field("type", &self.page_type())
            .field("cells", &self.cell_count())
            .finish()
    }
}

impl Page {
    pub(crate) fn encoded_type(bytes: &[u8]) -> Option<PageType> {
        bytes.get(4).copied().and_then(PageType::from_byte)
    }

    pub fn new(page_type: PageType, level: u8) -> Self {
        let mut page = Self::read_buffer();
        page.bytes[0..4].copy_from_slice(&MAGIC.to_le_bytes());
        page.bytes[4] = page_type as u8;
        page.bytes[5] = level;
        page.set_free_start(HEADER as u16);
        page.set_free_end(PAGE_SIZE as u16);
        page
    }

    pub fn from_bytes(bytes: [u8; PAGE_SIZE]) -> Result<Self> {
        let page = Self {
            bytes: Box::new(bytes),
        };
        page.validate()?;
        Ok(page)
    }

    pub fn as_bytes(&self) -> &[u8; PAGE_SIZE] {
        &self.bytes
    }

    /// A buffer for a positioned read. Validate the image before publication.
    pub(crate) fn read_buffer() -> Self {
        Self {
            bytes: Box::new([0; PAGE_SIZE]),
        }
    }

    pub(crate) fn read_buffer_mut(&mut self) -> &mut [u8; PAGE_SIZE] {
        &mut self.bytes
    }

    pub(crate) fn copy_image(&mut self, source: &Self) {
        self.bytes.copy_from_slice(source.as_bytes());
    }

    pub fn into_bytes(self) -> [u8; PAGE_SIZE] {
        *self.bytes
    }

    pub fn validate(&self) -> Result<()> {
        if u32::from_le_bytes(self.bytes[0..4].try_into().expect("four bytes")) != MAGIC {
            return Err(Error::Corrupt("page magic mismatch"));
        }
        if PageType::from_byte(self.bytes[4]).is_none() {
            return Err(Error::Corrupt("unknown page type"));
        }
        let free_start = self.free_start() as usize;
        let free_end = self.free_end() as usize;
        let count = self.cell_count() as usize;
        if free_start != HEADER + count * 2
            || free_start > free_end
            || free_end > PAGE_SIZE
            || !self.checksum_matches()
        {
            return Err(Error::Corrupt("invalid page header or checksum"));
        }
        if self.page_type() == PageType::Overflow && count != 1 {
            return Err(Error::Corrupt("overflow page must have one chunk"));
        }
        let mut ranges = Vec::with_capacity(count);
        for index in 0..count {
            let offset = self.offset(index) as usize;
            if offset < free_end || offset + 2 > PAGE_SIZE {
                return Err(Error::Corrupt("invalid cell offset"));
            }
            let length = u16::from_le_bytes(self.bytes[offset..offset + 2].try_into().expect("two"))
                as usize;
            let end = offset + 2 + length;
            if end > PAGE_SIZE || length > MAX_CELL {
                return Err(Error::Corrupt("invalid cell length"));
            }
            let payload = &self.bytes[offset + 2..end];
            match self.page_type() {
                PageType::Leaf | PageType::Overflow => {
                    if payload.len() < 6 {
                        return Err(Error::Corrupt("short leaf cell"));
                    }
                    let key_length =
                        u16::from_le_bytes(payload[0..2].try_into().expect("two")) as usize;
                    let length = u32::from_le_bytes(payload[2..6].try_into().expect("four"));
                    let is_overflow = length & OVERFLOW_FLAG != 0;
                    let stored = if is_overflow { 4 } else { length as usize };
                    if 6 + key_length + stored != payload.len() {
                        return Err(Error::Corrupt("leaf cell length mismatch"));
                    }
                    if self.page_type() == PageType::Overflow {
                        if key_length != 0 || is_overflow || stored == 0 || stored > OVERFLOW_CHUNK
                        {
                            return Err(Error::Corrupt("invalid overflow chunk"));
                        }
                    } else if is_overflow {
                        let head =
                            u32::from_le_bytes(payload[6 + key_length..].try_into().expect("four"));
                        let bytes = (length & !OVERFLOW_FLAG) as usize;
                        if head < 2 || !(INLINE_LIMIT + 1..=MAX_VALUE_BYTES).contains(&bytes) {
                            return Err(Error::Corrupt("invalid overflow reference"));
                        }
                    }
                }
                PageType::Internal => {
                    if payload.len() < 6 {
                        return Err(Error::Corrupt("short internal cell"));
                    }
                    let key_length =
                        u16::from_le_bytes(payload[0..2].try_into().expect("two")) as usize;
                    if 6 + key_length != payload.len() {
                        return Err(Error::Corrupt("internal cell length mismatch"));
                    }
                }
                _ => {}
            }
            ranges.push((offset, end));
        }
        ranges.sort_unstable();
        for pair in ranges.windows(2) {
            if pair[0].1 > pair[1].0 {
                return Err(Error::Corrupt("overlapping cells"));
            }
        }
        Ok(())
    }

    pub fn seal(&mut self) {
        let checksum = self.compute_checksum();
        self.bytes[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4].copy_from_slice(&checksum.to_le_bytes());
    }

    fn compute_checksum(&self) -> u32 {
        let mut digest = CRC32C.digest();
        digest.update(&self.bytes[..CHECKSUM_OFFSET]);
        digest.update(&[0; 4]);
        digest.update(&self.bytes[CHECKSUM_OFFSET + 4..]);
        digest.finalize()
    }

    fn checksum_matches(&self) -> bool {
        let stored = u32::from_le_bytes(
            self.bytes[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4]
                .try_into()
                .expect("four bytes"),
        );
        stored == self.compute_checksum()
    }

    pub fn page_type(&self) -> PageType {
        PageType::from_byte(self.bytes[4]).expect("validated page")
    }

    pub fn level(&self) -> u8 {
        self.bytes[5]
    }

    pub fn set_level(&mut self, level: u8) {
        self.bytes[5] = level;
    }

    pub fn cell_count(&self) -> u16 {
        u16::from_le_bytes(self.bytes[6..8].try_into().expect("two bytes"))
    }

    fn set_cell_count(&mut self, count: u16) {
        self.bytes[6..8].copy_from_slice(&count.to_le_bytes());
    }

    fn free_start(&self) -> u16 {
        u16::from_le_bytes(self.bytes[8..10].try_into().expect("two bytes"))
    }

    fn set_free_start(&mut self, value: u16) {
        self.bytes[8..10].copy_from_slice(&value.to_le_bytes());
    }

    fn free_end(&self) -> u16 {
        u16::from_le_bytes(self.bytes[10..12].try_into().expect("two bytes"))
    }

    fn set_free_end(&mut self, value: u16) {
        self.bytes[10..12].copy_from_slice(&value.to_le_bytes());
    }

    fn offset(&self, index: usize) -> u16 {
        let start = HEADER + index * 2;
        u16::from_le_bytes(self.bytes[start..start + 2].try_into().expect("two"))
    }

    fn set_offset(&mut self, index: usize, value: u16) {
        let start = HEADER + index * 2;
        self.bytes[start..start + 2].copy_from_slice(&value.to_le_bytes());
    }

    pub fn first_child(&self) -> u32 {
        u32::from_le_bytes(self.bytes[12..16].try_into().expect("four"))
    }

    pub fn set_first_child(&mut self, child: u32) {
        self.bytes[12..16].copy_from_slice(&child.to_le_bytes());
    }

    pub fn next(&self) -> u32 {
        u32::from_le_bytes(self.bytes[16..20].try_into().expect("four"))
    }

    pub fn set_next(&mut self, next: u32) {
        self.bytes[16..20].copy_from_slice(&next.to_le_bytes());
    }

    pub fn sequence(&self) -> u64 {
        u64::from_le_bytes(self.bytes[20..28].try_into().expect("eight"))
    }

    pub fn set_sequence(&mut self, sequence: u64) {
        self.bytes[20..28].copy_from_slice(&sequence.to_le_bytes());
    }

    pub(crate) fn cell_payload(&self, index: usize) -> &[u8] {
        let offset = self.offset(index) as usize;
        let length =
            u16::from_le_bytes(self.bytes[offset..offset + 2].try_into().expect("two")) as usize;
        &self.bytes[offset + 2..offset + 2 + length]
    }

    pub fn key(&self, index: usize) -> &[u8] {
        let payload = self.cell_payload(index);
        let length = u16::from_le_bytes(payload[0..2].try_into().expect("two")) as usize;
        &payload[6..6 + length]
    }

    /// Return bytes physically stored in the cell. An overflow cell stores its page ID.
    pub fn value(&self, index: usize) -> &[u8] {
        let payload = self.cell_payload(index);
        let key_length = u16::from_le_bytes(payload[0..2].try_into().expect("two")) as usize;
        &payload[6 + key_length..]
    }

    pub(crate) fn leaf_value(&self, index: usize) -> LeafValue<'_> {
        let payload = self.cell_payload(index);
        let length = u32::from_le_bytes(payload[2..6].try_into().expect("four"));
        let value = self.value(index);
        if length & OVERFLOW_FLAG == 0 {
            LeafValue::Inline(value)
        } else {
            LeafValue::Overflow {
                head: u32::from_le_bytes(value.try_into().expect("validated pointer")),
                bytes: (length & !OVERFLOW_FLAG) as usize,
            }
        }
    }

    pub fn child(&self, index: usize) -> u32 {
        if index == 0 {
            return self.first_child();
        }
        let payload = self.cell_payload(index - 1);
        u32::from_le_bytes(payload[2..6].try_into().expect("four"))
    }

    /// Location of `key`, or the insertion position when it is absent.
    pub fn find(&self, key: &[u8]) -> std::result::Result<usize, usize> {
        let mut low = 0usize;
        let mut high = self.cell_count() as usize;
        while low < high {
            let middle = (low + high) / 2;
            match self.key(middle).cmp(key) {
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
                std::cmp::Ordering::Equal => return Ok(middle),
            }
        }
        Err(low)
    }

    pub fn free_bytes(&self) -> usize {
        self.free_end() as usize - self.free_start() as usize
    }

    pub fn can_fit(&self, payload_length: usize) -> bool {
        self.free_bytes() >= payload_length + 4
    }

    /// Cells must be inserted in key order. Returns false when the page is full.
    pub fn insert_payload(&mut self, index: usize, payload: &[u8]) -> bool {
        self.insert_cell(index, payload.len(), |cell| cell.copy_from_slice(payload))
    }

    fn insert_cell(&mut self, index: usize, len: usize, fill: impl FnOnce(&mut [u8])) -> bool {
        if len > MAX_CELL {
            return false;
        }
        let needed = len + 2;
        if self.free_bytes() < needed + 2 {
            return false;
        }
        let count = self.cell_count() as usize;
        if index > count {
            return false;
        }
        let free_end = self.free_end() as usize - needed;
        let free_start = self.free_start() as usize;
        self.bytes[free_end..free_end + 2].copy_from_slice(&(len as u16).to_le_bytes());
        fill(&mut self.bytes[free_end + 2..free_end + 2 + len]);
        let array_start = HEADER + index * 2;
        let array_end = HEADER + count * 2;
        self.bytes
            .copy_within(array_start..array_end, array_start + 2);
        self.set_offset(index, free_end as u16);
        self.set_free_start((free_start + 2) as u16);
        self.set_free_end(free_end as u16);
        self.set_cell_count((count + 1) as u16);
        true
    }

    pub fn clear(&mut self) {
        self.set_cell_count(0);
        self.set_free_start(HEADER as u16);
        self.set_free_end(PAGE_SIZE as u16);
        self.set_first_child(0);
    }

    /// Remove a slot and compact the occupied region in a single move.
    pub fn remove(&mut self, index: usize) -> bool {
        let count = self.cell_count() as usize;
        if index >= count {
            return false;
        }
        let offset = self.offset(index) as usize;
        let free_end = self.free_end() as usize;
        let size = self.cell_payload(index).len() + 2;
        self.bytes.copy_within(free_end..offset, free_end + size);
        for slot in 0..count {
            if slot == index {
                continue;
            }
            let mut next = self.offset(slot) as usize;
            if next < offset {
                next += size;
            }
            self.set_offset(slot - usize::from(slot > index), next as u16);
        }
        self.set_cell_count((count - 1) as u16);
        self.set_free_start((HEADER + (count - 1) * 2) as u16);
        self.set_free_end((free_end + size) as u16);
        true
    }

    pub fn replace_leaf_value(&mut self, index: usize, value: &[u8]) -> bool {
        let LeafValue::Inline(previous) = self.leaf_value(index) else {
            return false;
        };
        if previous.len() != value.len() {
            return false;
        }
        let start = self.offset(index) as usize + 8 + self.key(index).len();
        self.bytes[start..start + value.len()].copy_from_slice(value);
        true
    }

    pub fn append_leaf(&mut self, key: &[u8], value: &[u8]) -> bool {
        self.insert_leaf(self.cell_count() as usize, key, value)
    }

    pub fn insert_leaf(&mut self, index: usize, key: &[u8], value: &[u8]) -> bool {
        self.insert_leaf_value(index, key, LeafValue::Inline(value))
    }

    pub(crate) fn insert_leaf_value(
        &mut self,
        index: usize,
        key: &[u8],
        value: LeafValue<'_>,
    ) -> bool {
        self.insert_cell(
            index,
            leaf_cell_size(key.len(), value.stored_len()),
            |cell| {
                encode_leaf(cell, key, value);
            },
        )
    }

    pub fn append_internal(&mut self, key: &[u8], child: u32) -> bool {
        self.insert_internal(self.cell_count() as usize, key, child)
    }

    pub fn insert_internal(&mut self, index: usize, key: &[u8], child: u32) -> bool {
        self.insert_cell(index, 6 + key.len(), |cell| {
            cell[..2].copy_from_slice(&(key.len() as u16).to_le_bytes());
            cell[2..6].copy_from_slice(&child.to_le_bytes());
            cell[6..].copy_from_slice(key);
        })
    }

    pub fn set_child(&mut self, index: usize, child: u32) {
        if index == 0 {
            self.set_first_child(child);
            return;
        }
        let offset = self.offset(index - 1) as usize;
        self.bytes[offset + 4..offset + 8].copy_from_slice(&child.to_le_bytes());
    }
}

pub(crate) fn encode_leaf(cell: &mut [u8], key: &[u8], value: LeafValue<'_>) {
    cell[..2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    cell[6..6 + key.len()].copy_from_slice(key);
    let output = &mut cell[6 + key.len()..];
    let length = match value {
        LeafValue::Inline(bytes) => {
            output.copy_from_slice(bytes);
            bytes.len() as u32
        }
        LeafValue::Overflow { head, bytes } => {
            output.copy_from_slice(&head.to_le_bytes());
            OVERFLOW_FLAG | bytes as u32
        }
    };
    cell[2..6].copy_from_slice(&length.to_le_bytes());
}

pub(crate) fn leaf_cell_size(key_length: usize, value_length: usize) -> usize {
    6 + key_length + value_length
}

pub(crate) fn key_fits(key: &[u8], value_length: usize) -> Result<()> {
    if key.len() > u16::MAX as usize {
        return Err(Error::KeyTooLarge);
    }
    if leaf_cell_size(key.len(), value_length) > MAX_CELL {
        return Err(Error::ValueTooLarge);
    }
    Ok(())
}

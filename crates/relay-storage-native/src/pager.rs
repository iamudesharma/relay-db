use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Instant,
};

use crate::{
    ReadProfile, Result,
    error::Error,
    page::{PAGE_SIZE, Page, PageId, PageType},
    vfs::Vfs,
};

const FORMAT_VERSION: u32 = 2;
const META_SLOTS: [PageId; 2] = [0, 1];
const FIRST_DATA_PAGE: PageId = 2;
const META_BODY: usize = 48;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Meta {
    pub generation: u64,
    pub root: PageId,
    pub sequence: u64,
    pub wal_base: u64,
    pub next_page: PageId,
    pub free_head: PageId,
}

impl Default for Meta {
    fn default() -> Self {
        Self {
            generation: 0,
            root: 0,
            sequence: 0,
            wal_base: 0,
            next_page: FIRST_DATA_PAGE,
            free_head: 0,
        }
    }
}

struct CacheSegment {
    map: HashMap<PageId, Arc<Page>>,
    order: VecDeque<PageId>,
    capacity: usize,
}

impl CacheSegment {
    fn get(&self, id: PageId) -> Option<Arc<Page>> {
        self.map.get(&id).cloned()
    }

    fn insert(&mut self, id: PageId, page: Arc<Page>) {
        if let Some(existing) = self.map.get_mut(&id) {
            *existing = page;
            return;
        }
        while self.map.len() >= self.capacity {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.map.remove(&oldest);
        }
        self.map.insert(id, page);
        self.order.push_back(id);
    }
}

struct Cache {
    index: CacheSegment,
    other: CacheSegment,
}

impl Cache {
    fn new(pages: usize) -> Self {
        let index = (pages / 4).max(1);
        let segment = |capacity| CacheSegment {
            map: HashMap::new(),
            order: VecDeque::new(),
            capacity,
        };
        Self {
            index: segment(index),
            other: segment(pages - index),
        }
    }

    fn get(&self, id: PageId) -> Option<Arc<Page>> {
        self.index.get(id).or_else(|| self.other.get(id))
    }

    fn insert(&mut self, id: PageId, page: Arc<Page>) {
        let (preferred, other) = if page.page_type() == PageType::Internal {
            (&mut self.index, &mut self.other)
        } else {
            (&mut self.other, &mut self.index)
        };
        if other.map.remove(&id).is_some() {
            other.order.retain(|&existing| existing != id);
        }
        preferred.insert(id, page);
    }
}

struct Allocator {
    next_page: PageId,
    free: Vec<PageId>,
    pending: Vec<(u64, Vec<PageId>)>,
}

pub(crate) struct Pager {
    data: Arc<dyn Vfs>,
    meta: Mutex<Meta>,
    chain: Mutex<Vec<PageId>>,
    cache: Mutex<Cache>,
    allocator: Mutex<Allocator>,
}

impl Pager {
    pub fn open(data: Arc<dyn Vfs>, cache_pages: usize) -> Result<Self> {
        let length = data.len()?;
        let mut candidates = Vec::new();
        for slot in META_SLOTS {
            if length >= (slot as u64 + 1) * PAGE_SIZE as u64
                && let Ok(meta) = read_meta_page(&data, slot)
            {
                candidates.push(meta);
            }
        }
        let meta = if candidates.is_empty() {
            if length != 0 {
                return Err(Error::Corrupt("database has no valid metadata page"));
            }
            Meta::default()
        } else {
            candidates
                .into_iter()
                .max_by_key(|meta| meta.generation)
                .expect("nonempty")
        };
        let page_count = (length / PAGE_SIZE as u64).min(u32::MAX as u64) as u32;
        let next_page = meta.next_page.max(page_count).max(FIRST_DATA_PAGE);
        let (free, chain) = load_freelist(&data, meta.free_head, next_page)?;
        let pager = Self {
            data,
            meta: Mutex::new(Meta {
                next_page,
                free_head: meta.free_head,
                ..meta
            }),
            chain: Mutex::new(chain),
            cache: Mutex::new(Cache::new(cache_pages.max(16))),
            allocator: Mutex::new(Allocator {
                next_page,
                free,
                pending: Vec::new(),
            }),
        };
        if length == 0 {
            pager.write_meta(Meta::default())?;
            pager.sync()?;
        }
        Ok(pager)
    }

    pub fn meta(&self) -> Meta {
        *self.meta.lock().expect("meta mutex poisoned")
    }

    pub fn allocate(&self) -> Result<PageId> {
        let mut allocator = self.allocator.lock().expect("allocator mutex poisoned");
        if let Some(id) = allocator.free.pop() {
            return Ok(id);
        }
        let id = allocator.next_page;
        allocator.next_page = allocator
            .next_page
            .checked_add(1)
            .ok_or(Error::Corrupt("page id space exhausted"))?;
        Ok(id)
    }

    pub fn free_after(&self, sequence: u64, pages: Vec<PageId>) {
        if pages.is_empty() {
            return;
        }
        self.allocator
            .lock()
            .expect("allocator mutex poisoned")
            .pending
            .push((sequence, pages));
    }

    /// Return allocations that no committed root has ever referenced.
    pub fn discard_unpublished(&self, pages: impl IntoIterator<Item = PageId>) {
        self.allocator
            .lock()
            .expect("allocator mutex poisoned")
            .free
            .extend(pages);
    }

    /// Make pages from commits no newer than the oldest active snapshot
    /// reusable. Called while the engine's snapshot registry is locked.
    pub fn release(&self, minimum_active: u64) {
        let mut allocator = self.allocator.lock().expect("allocator mutex poisoned");
        let mut index = 0;
        while index < allocator.pending.len() {
            if allocator.pending[index].0 <= minimum_active {
                let (_, pages) = allocator.pending.swap_remove(index);
                allocator.free.extend(pages);
            } else {
                index += 1;
            }
        }
    }

    pub fn retained_pages(&self) -> usize {
        self.allocator
            .lock()
            .expect("allocator mutex poisoned")
            .pending
            .iter()
            .map(|(_, pages)| pages.len())
            .sum()
    }

    pub fn free_count(&self) -> usize {
        self.allocator
            .lock()
            .expect("allocator mutex poisoned")
            .free
            .len()
    }

    pub fn next_page(&self) -> PageId {
        self.allocator
            .lock()
            .expect("allocator mutex poisoned")
            .next_page
    }

    pub fn set_next_page(&self, next: PageId) {
        let mut allocator = self.allocator.lock().expect("allocator mutex poisoned");
        allocator.next_page = next.max(FIRST_DATA_PAGE);
    }

    /// Remove page ids that recovery learned are live from the persisted free
    /// list. They may have been allocated after the last checkpoint.
    pub fn exclude_free(&self, live: &std::collections::HashSet<PageId>) {
        let mut allocator = self.allocator.lock().expect("allocator mutex poisoned");
        allocator.free.retain(|id| !live.contains(id));
    }

    pub fn read_page(&self, id: PageId) -> Result<Arc<Page>> {
        self.read(id, false, None)
    }

    pub fn read_scan_page(&self, id: PageId) -> Result<Arc<Page>> {
        self.read(id, true, None)
    }

    pub fn read_profiled(&self, id: PageId, profile: &mut ReadProfile) -> Result<Arc<Page>> {
        self.read(id, false, Some(profile))
    }

    fn read(
        &self,
        id: PageId,
        scan: bool,
        mut profile: Option<&mut ReadProfile>,
    ) -> Result<Arc<Page>> {
        if id < FIRST_DATA_PAGE {
            return Err(Error::Corrupt("attempt to read a metadata page as data"));
        }
        let began = profile.as_ref().map(|_| Instant::now());
        let cache = self.cache.lock().expect("cache mutex poisoned");
        let locked = began.map(|_| Instant::now());
        let hit = cache.get(id);
        drop(cache);
        if let (Some(profile), Some(began), Some(locked)) = (profile.as_deref_mut(), began, locked)
        {
            profile.cache_lock_wait += locked.duration_since(began);
            profile.cache_lookup += locked.elapsed();
        }
        if let Some(page) = hit {
            if let Some(profile) = profile {
                profile.cache_hits += 1;
                profile.internal_cache_hits += u64::from(page.page_type() == PageType::Internal);
            }
            return Ok(page);
        }
        let began = profile.as_ref().map(|_| Instant::now());
        let mut bytes = [0u8; PAGE_SIZE];
        self.data
            .read_at(u64::from(id) * PAGE_SIZE as u64, &mut bytes)
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::UnexpectedEof {
                    Error::Corrupt("page is beyond the end of the file")
                } else {
                    Error::Io(error)
                }
            })?;
        let validated = began.map(|_| Instant::now());
        let page = Arc::new(Page::from_bytes(bytes)?);
        if let (Some(profile), Some(began), Some(validated)) = (profile, began, validated) {
            profile.file_reads += 1;
            profile.file_bytes += PAGE_SIZE as u64;
            profile.file_read_time += validated.duration_since(began);
            profile.page_decode += validated.elapsed();
        }
        if !scan || page.page_type() == PageType::Internal {
            self.cache
                .lock()
                .expect("cache mutex poisoned")
                .insert(id, page.clone());
        }
        Ok(page)
    }

    /// Write a page image to the data file and publish it in the cache. The
    /// page must already be sealed.
    pub fn write_page(&self, id: PageId, page: &Page) -> Result<()> {
        self.write_shared_page(id, Arc::new(page.clone()))
    }

    pub fn write_shared_page(&self, id: PageId, page: Arc<Page>) -> Result<()> {
        if id < FIRST_DATA_PAGE {
            return Err(Error::Corrupt("attempt to overwrite a metadata page"));
        }
        self.data
            .write_at(u64::from(id) * PAGE_SIZE as u64, page.as_bytes())?;
        self.cache
            .lock()
            .expect("cache mutex poisoned")
            .insert(id, page);
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        self.data.sync_all()?;
        Ok(())
    }

    /// Persist the current root, free list and allocator high-water mark.
    /// Data pages must already be synchronized before this is called.
    pub fn checkpoint(&self, root: PageId, sequence: u64, minimum_active: u64) -> Result<()> {
        self.release(minimum_active);
        let allocator_state = {
            let allocator = self.allocator.lock().expect("allocator mutex poisoned");
            (allocator.next_page, allocator.free.clone())
        };
        let old_chain = self.chain.lock().expect("chain mutex poisoned").clone();
        let (head, persisted, chain, next_page) =
            self.write_freelist(&allocator_state.1, &old_chain, allocator_state.0)?;
        // A metadata copy may reach stable storage as soon as it is written.
        // Both old and new free-list roots must remain valid until publication.
        if head != 0 {
            self.sync()?;
        }
        {
            let mut allocator = self.allocator.lock().expect("allocator mutex poisoned");
            allocator.free = persisted;
            allocator.next_page = next_page;
        }
        *self.chain.lock().expect("chain mutex poisoned") = chain;
        let mut meta = self.meta();
        meta.generation = meta
            .generation
            .checked_add(1)
            .ok_or(Error::Corrupt("metadata generation exhausted"))?;
        meta.root = root;
        meta.sequence = sequence;
        meta.wal_base = sequence;
        meta.next_page = next_page;
        meta.free_head = head;
        self.write_meta(meta)?;
        self.sync()?;
        // Drop trailing pages left by failed or unreachable writes.
        let length = u64::from(next_page) * PAGE_SIZE as u64;
        if self.data.len()? > length {
            self.data.truncate(length)?;
            self.data.sync_all()?;
        }
        Ok(())
    }

    fn write_meta(&self, meta: Meta) -> Result<()> {
        let mut page = Page::new(PageType::Meta, 0);
        let mut body = Vec::with_capacity(META_BODY);
        body.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        body.extend_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
        body.extend_from_slice(&meta.generation.to_le_bytes());
        body.extend_from_slice(&meta.root.to_le_bytes());
        body.extend_from_slice(&meta.sequence.to_le_bytes());
        body.extend_from_slice(&meta.wal_base.to_le_bytes());
        body.extend_from_slice(&meta.next_page.to_le_bytes());
        body.extend_from_slice(&meta.free_head.to_le_bytes());
        body.extend_from_slice(&0u32.to_le_bytes());
        page.set_sequence(meta.sequence);
        if !page.append_leaf(b"meta", &body) {
            return Err(Error::Corrupt("metadata page overflow"));
        }
        page.seal();
        // Write both slots so a torn or corrupted copy is always recoverable
        // from its twin. Pages are already synchronized before this is called.
        for slot in META_SLOTS {
            self.data
                .write_at(slot as u64 * PAGE_SIZE as u64, page.as_bytes())?;
        }
        *self.meta.lock().expect("meta mutex poisoned") = meta;
        Ok(())
    }

    fn write_freelist(
        &self,
        free: &[PageId],
        old_chain: &[PageId],
        next_page: PageId,
    ) -> Result<(PageId, Vec<PageId>, Vec<PageId>, PageId)> {
        let capacity = (PAGE_SIZE - 64) / 4;
        let total = free.len() + old_chain.len();
        if total == 0 {
            return Ok((0, Vec::new(), Vec::new(), next_page));
        }
        let need = total.div_ceil(capacity);
        let mut candidates = free.to_vec();
        let mut next_page = next_page;
        while candidates.len() < need {
            candidates.push(next_page);
            next_page = next_page
                .checked_add(1)
                .ok_or(Error::Corrupt("page id space exhausted"))?;
        }
        let chain_pages = candidates[..need].to_vec();
        let mut persisted = candidates[need..].to_vec();
        persisted.extend_from_slice(old_chain);
        let chunks = persisted.chunks(capacity).collect::<Vec<_>>();
        if chunks.is_empty() {
            return Ok((0, persisted, Vec::new(), next_page));
        }
        for (index, chunk) in chunks.iter().enumerate() {
            let mut page = Page::new(PageType::FreeList, 0);
            let next = if index + 1 < chunks.len() {
                chain_pages[index + 1]
            } else {
                0
            };
            page.set_next(next);
            let mut body = Vec::with_capacity(chunk.len() * 4);
            for id in *chunk {
                body.extend_from_slice(&id.to_le_bytes());
            }
            if !page.append_leaf(b"free", &body) {
                return Err(Error::Corrupt("free-list page overflow"));
            }
            page.seal();
            self.write_page(chain_pages[index], &page)?;
        }
        Ok((chain_pages[0], persisted, chain_pages, next_page))
    }
}

fn read_meta_page(data: &dyn Vfs, slot: PageId) -> Result<Meta> {
    let mut bytes = [0u8; PAGE_SIZE];
    data.read_at(slot as u64 * PAGE_SIZE as u64, &mut bytes)?;
    let page = Page::from_bytes(bytes)?;
    if page.page_type() != PageType::Meta || page.cell_count() != 1 {
        return Err(Error::Corrupt("invalid metadata page"));
    }
    let body = page.value(0);
    if body.len() < META_BODY {
        return Err(Error::Corrupt("short metadata body"));
    }
    let format = u32::from_le_bytes(body[0..4].try_into().expect("four"));
    let size = u32::from_le_bytes(body[4..8].try_into().expect("four"));
    if !(1..=FORMAT_VERSION).contains(&format) || size as usize != PAGE_SIZE {
        return Err(Error::Corrupt("unsupported storage format version"));
    }
    Ok(Meta {
        generation: u64::from_le_bytes(body[8..16].try_into().expect("eight")),
        root: u32::from_le_bytes(body[16..20].try_into().expect("four")),
        sequence: u64::from_le_bytes(body[20..28].try_into().expect("eight")),
        wal_base: u64::from_le_bytes(body[28..36].try_into().expect("eight")),
        next_page: u32::from_le_bytes(body[36..40].try_into().expect("four")),
        free_head: u32::from_le_bytes(body[40..44].try_into().expect("four")),
    })
}

fn load_freelist(
    data: &dyn Vfs,
    head: PageId,
    next_page: PageId,
) -> Result<(Vec<PageId>, Vec<PageId>)> {
    let mut free = Vec::new();
    let mut chain = Vec::new();
    let mut current = head;
    let mut seen = 0u32;
    while current != 0 {
        if current >= next_page || seen > next_page {
            return Err(Error::Corrupt("free-list chain is invalid"));
        }
        let mut bytes = [0u8; PAGE_SIZE];
        data.read_at(u64::from(current) * PAGE_SIZE as u64, &mut bytes)?;
        let page = Page::from_bytes(bytes)?;
        if page.page_type() != PageType::FreeList || page.cell_count() != 1 {
            return Err(Error::Corrupt("invalid free-list page"));
        }
        let body = page.value(0);
        if body.len() % 4 != 0 {
            return Err(Error::Corrupt("invalid free-list body"));
        }
        for chunk in body.chunks_exact(4) {
            free.push(u32::from_le_bytes(chunk.try_into().expect("four")));
        }
        chain.push(current);
        current = page.next();
        seen += 1;
    }
    Ok((free, chain))
}

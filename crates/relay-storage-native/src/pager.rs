use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

use crate::{
    CheckpointStats, MemoryBudget, MemoryClass, MemoryReservation, ReadProfile, Result, WorkingSet,
    error::Error,
    page::{PAGE_SIZE, Page, PageId, PageType},
    vfs::Vfs,
};

const FORMAT_VERSION: u32 = 2;
const META_SLOTS: [PageId; 2] = [0, 1];
const FIRST_DATA_PAGE: PageId = 2;
const META_BODY: usize = 48;
const BOUND_META_VERSION: u32 = 3;
const BOUND_META_BODY: usize = META_BODY + 16;
const RECYCLED_PAGES: usize = 32;
const RECYCLED_PAGE_BYTES: usize = PAGE_SIZE + 2 * size_of::<usize>() + size_of::<Arc<Page>>();

#[derive(Clone, Copy, Debug)]
pub(crate) struct Meta {
    pub generation: u64,
    pub root: PageId,
    pub sequence: u64,
    pub wal_base: u64,
    pub next_page: PageId,
    pub free_head: PageId,
    pub wal_binding: Option<[u8; 16]>,
}

pub(crate) struct PreparedCheckpoint {
    meta: Meta,
    chain: Vec<PageId>,
    reusable: Vec<PageId>,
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
            wal_binding: None,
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

    fn insert(&mut self, id: PageId, page: Arc<Page>) -> Option<Arc<Page>> {
        if let Some(existing) = self.map.get_mut(&id) {
            return Some(std::mem::replace(existing, page));
        }
        let mut evicted = None;
        while self.map.len() >= self.capacity {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            evicted = self.map.remove(&oldest);
        }
        self.map.insert(id, page);
        self.order.push_back(id);
        evicted
    }
}

struct Cache {
    dirty: BTreeMap<PageId, Arc<Page>>,
    index: CacheSegment,
    other: CacheSegment,
    recycled: Vec<Arc<Page>>,
    recycle_slots: usize,
    page_image_reuses: u64,
    page_payload_reuses: u64,
    retired_dirty_images: u64,
    tree_writes: crate::TreeWriteStats,
}

impl Cache {
    fn new(pages: usize, recycle_slots: usize) -> Self {
        let index = (pages / 4).max(1);
        let segment = |capacity| CacheSegment {
            map: HashMap::new(),
            order: VecDeque::new(),
            capacity,
        };
        Self {
            dirty: BTreeMap::new(),
            index: segment(index),
            other: segment(pages - index),
            recycled: Vec::with_capacity(recycle_slots),
            recycle_slots,
            page_image_reuses: 0,
            page_payload_reuses: 0,
            retired_dirty_images: 0,
            tree_writes: crate::TreeWriteStats::default(),
        }
    }

    fn get(&self, id: PageId) -> Option<Arc<Page>> {
        self.dirty
            .get(&id)
            .cloned()
            .or_else(|| self.index.get(id))
            .or_else(|| self.other.get(id))
    }

    fn insert(&mut self, id: PageId, page: Arc<Page>) {
        let (preferred, other) = if page.page_type() == PageType::Internal {
            (&mut self.index, &mut self.other)
        } else {
            (&mut self.other, &mut self.index)
        };
        let previous = other.map.remove(&id);
        if previous.is_some() {
            other.order.retain(|&existing| existing != id);
        }
        let evicted = preferred.insert(id, page);
        for image in [previous, evicted].into_iter().flatten() {
            self.recycle_image(image);
        }
    }

    fn recycle_image(&mut self, mut image: Arc<Page>) {
        // A reader or staged transaction may still hold another image handle.
        if self.recycled.len() < self.recycle_slots && Arc::get_mut(&mut image).is_some() {
            self.recycled.push(image);
        }
    }

    fn page_image(&mut self, page: Page) -> Arc<Page> {
        match self.recycled.pop() {
            Some(mut image) => {
                *Arc::get_mut(&mut image).expect("only exclusive images are recycled") = page;
                self.page_image_reuses += 1;
                image
            }
            None => Arc::new(page),
        }
    }

    fn clone_page_image(&mut self, source: &Page) -> Arc<Page> {
        let Some(mut image) = self.recycled.pop() else {
            return Arc::new(source.clone());
        };
        Arc::get_mut(&mut image)
            .expect("only exclusive images are recycled")
            .copy_image(source);
        self.page_image_reuses += 1;
        self.page_payload_reuses += 1;
        image
    }
}

// Covers page IDs in the free list, retired buckets and checkpoint copies.
const ALLOCATOR_BYTES_PER_PAGE: usize = 64;
const IDS_PER_FREELIST_PAGE: usize = (PAGE_SIZE - 64) / 4;

/// Number of freelist metadata pages taken from reusable space and from EOF.
fn freelist_slots(free: usize, other: usize) -> (usize, usize) {
    let total = free + other;
    let from_pool = free.min(total.div_ceil(IDS_PER_FREELIST_PAGE + 1));
    let needed = (total - from_pool).div_ceil(IDS_PER_FREELIST_PAGE);
    (from_pool, needed.saturating_sub(from_pool))
}

struct Allocator {
    charge: Option<MemoryReservation>,
    next_page: PageId,
    free: Vec<PageId>,
    pending: VecDeque<(u64, Vec<PageId>)>,
    retained: usize,
}

impl Allocator {
    fn extend_to(&mut self, next: PageId) -> Result<()> {
        let growth = next.saturating_sub(self.next_page) as usize;
        if let Some(charge) = &mut self.charge {
            charge.grow(
                growth
                    .checked_mul(ALLOCATOR_BYTES_PER_PAGE)
                    .ok_or(Error::Overloaded)?,
            )?;
        }
        self.next_page = self.next_page.max(next);
        Ok(())
    }
}

pub(crate) struct Pager {
    budget: Option<Arc<MemoryBudget>>,
    _recycle_charge: Option<MemoryReservation>,
    data: Arc<dyn Vfs>,
    meta: Mutex<Meta>,
    chain: Mutex<Vec<PageId>>,
    cache: Mutex<Cache>,
    allocator: Mutex<Allocator>,
    checkpoint_scratch_bytes: AtomicUsize,
}

struct Scratch<'a>(&'a AtomicUsize);

impl Drop for Scratch<'_> {
    fn drop(&mut self) {
        self.0.store(0, Ordering::Relaxed);
    }
}

impl Pager {
    pub fn open(
        data: Arc<dyn Vfs>,
        cache_pages: usize,
        budget: Option<Arc<MemoryBudget>>,
        wal_binding: Option<[u8; 16]>,
    ) -> Result<Self> {
        let length = data.len()?;
        let meta = if length == 0 {
            Meta {
                wal_binding,
                ..Meta::default()
            }
        } else {
            verify_binding(&data, length, wal_binding)?
        };
        let page_count = (length / PAGE_SIZE as u64).min(u32::MAX as u64) as u32;
        let next_page = meta.next_page.max(page_count).max(FIRST_DATA_PAGE);
        let charge = budget
            .as_ref()
            .map(|b| {
                b.reserve_class(
                    MemoryClass::PageAllocator,
                    (next_page as usize)
                        .checked_mul(ALLOCATOR_BYTES_PER_PAGE)
                        .ok_or(Error::Overloaded)?,
                )
            })
            .transpose()?;
        let (free, chain) = load_freelist(&data, meta.free_head, next_page)?;
        let recycle_charge = budget.as_ref().and_then(|budget| {
            budget
                .reserve_class(
                    MemoryClass::PagerCache,
                    RECYCLED_PAGES * RECYCLED_PAGE_BYTES,
                )
                .ok()
        });
        let recycle_slots = if budget.is_none() || recycle_charge.is_some() {
            RECYCLED_PAGES
        } else {
            0
        };
        let pager = Self {
            budget,
            _recycle_charge: recycle_charge,
            data,
            meta: Mutex::new(Meta {
                next_page,
                free_head: meta.free_head,
                ..meta
            }),
            chain: Mutex::new(chain),
            cache: Mutex::new(Cache::new(cache_pages.max(16), recycle_slots)),
            allocator: Mutex::new(Allocator {
                charge,
                next_page,
                free,
                pending: VecDeque::new(),
                retained: 0,
            }),
            checkpoint_scratch_bytes: AtomicUsize::new(0),
        };
        if length == 0 {
            pager.write_meta(meta)?;
            pager.sync()?;
        }
        Ok(pager)
    }

    pub fn meta(&self) -> Meta {
        *self.meta.lock().expect("meta mutex poisoned")
    }

    pub fn reserve_class(
        &self,
        class: MemoryClass,
        bytes: usize,
    ) -> Result<Option<MemoryReservation>> {
        self.budget
            .as_ref()
            .map(|budget| budget.reserve_class(class, bytes))
            .transpose()
    }

    pub fn allocate(&self) -> Result<PageId> {
        let mut allocator = self.allocator.lock().expect("allocator mutex poisoned");
        if let Some(id) = allocator.free.pop() {
            return Ok(id);
        }
        let id = allocator.next_page;
        allocator.extend_to(
            id.checked_add(1)
                .ok_or(Error::Corrupt("page id space exhausted"))?,
        )?;
        Ok(id)
    }

    pub fn free_after(&self, sequence: u64, pages: Vec<PageId>) {
        if pages.is_empty() {
            return;
        }
        let mut allocator = self.allocator.lock().expect("allocator mutex poisoned");
        allocator.retained += pages.len();
        allocator.pending.push_back((sequence, pages));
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
        if allocator
            .pending
            .front()
            .is_none_or(|(seq, _)| *seq > minimum_active)
        {
            return;
        }
        let mut cache = self.cache.lock().expect("cache mutex poisoned");
        while allocator
            .pending
            .front()
            .is_some_and(|(seq, _)| *seq <= minimum_active)
        {
            let (_, pages) = allocator.pending.pop_front().expect("queue front exists");
            allocator.retained -= pages.len();
            // No reader or current root can reach these images. Checkpoint
            // recovery retains their full redo until the new root is durable.
            for id in &pages {
                if let Some(image) = cache.dirty.remove(id) {
                    cache.retired_dirty_images += 1;
                    cache.recycle_image(image);
                }
            }
            allocator.free.extend(pages);
        }
    }

    pub fn retained_pages(&self) -> usize {
        self.allocator
            .lock()
            .expect("allocator mutex poisoned")
            .retained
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

    pub fn set_next_page(&self, next: PageId) -> Result<()> {
        let mut allocator = self.allocator.lock().expect("allocator mutex poisoned");
        allocator.extend_to(next.max(FIRST_DATA_PAGE))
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
        if let Some(profile) = profile.as_deref_mut() {
            profile.dirty_hits += u64::from(cache.dirty.contains_key(&id));
        }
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
        let image = Page::from_bytes(bytes)?;
        if let (Some(profile), Some(began), Some(validated)) = (profile, began, validated) {
            profile.file_reads += 1;
            profile.file_bytes += PAGE_SIZE as u64;
            profile.file_read_time += validated.duration_since(began);
            profile.page_decode += validated.elapsed();
        }
        if scan && image.page_type() != PageType::Internal {
            return Ok(Arc::new(image));
        }
        let mut cache = self.cache.lock().expect("cache mutex poisoned");
        let page = cache.page_image(image);
        cache.insert(id, page.clone());
        Ok(page)
    }

    pub fn page_image(&self, page: Page) -> Arc<Page> {
        self.cache
            .lock()
            .expect("cache mutex poisoned")
            .page_image(page)
    }

    pub fn recycle_image(&self, image: Arc<Page>) {
        self.cache
            .lock()
            .expect("cache mutex poisoned")
            .recycle_image(image);
    }

    pub fn clone_page_image(&self, source: &Page) -> Arc<Page> {
        self.cache
            .lock()
            .expect("cache mutex poisoned")
            .clone_page_image(source)
    }

    /// Write a page image to the data file and publish it in the cache. The
    /// page must already be sealed.
    pub fn write_page(&self, id: PageId, page: &Page) -> Result<()> {
        self.write_shared_page(id, self.page_image(page.clone()))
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

    pub fn dirty_len(&self) -> usize {
        self.cache.lock().expect("cache mutex poisoned").dirty.len()
    }

    pub fn working_set(&self) -> WorkingSet {
        let mut sample = WorkingSet::default();
        {
            let cache = self.cache.lock().expect("cache mutex poisoned");
            sample.dirty_cache_pages = cache.dirty.len();
            sample.page_image_reuses = cache.page_image_reuses;
            sample.page_payload_reuses = cache.page_payload_reuses;
            sample.retired_dirty_images = cache.retired_dirty_images;
            sample.tree_writes = cache.tree_writes;
            sample.internal_cache_pages = cache.index.map.len();
            for page in cache.other.map.values() {
                match page.page_type() {
                    PageType::Leaf => sample.leaf_cache_pages += 1,
                    PageType::Overflow => sample.overflow_cache_pages += 1,
                    _ => sample.other_cache_pages += 1,
                }
            }
        }
        let allocator = self.allocator.lock().expect("allocator mutex poisoned");
        sample.free_pages = allocator.free.len();
        sample.retired_pages = allocator.retained;
        sample.page_id_high_water = allocator.next_page - 1;
        sample.allocator_reserved_bytes = usize::from(allocator.charge.is_some())
            * allocator.next_page as usize
            * ALLOCATOR_BYTES_PER_PAGE;
        sample.checkpoint_scratch_bytes = self.checkpoint_scratch_bytes.load(Ordering::Relaxed);
        sample
    }

    pub fn stage_dirty(&self, pages: HashMap<PageId, Arc<Page>>) {
        self.cache
            .lock()
            .expect("cache mutex poisoned")
            .dirty
            .extend(pages);
    }

    pub fn record_tree_writes(&self, group: crate::TreeWriteStats) {
        self.cache
            .lock()
            .expect("cache mutex poisoned")
            .tree_writes
            .record(group);
    }

    /// The single committer stages dirty images. Snapshot release can remove
    /// unreferenced ones while the committer moves a copied slice to disk.
    pub fn flush_dirty_at_most(&self, limit: usize, prefer_leaf: bool) -> Result<(usize, usize)> {
        let target = limit.min(self.dirty_len());
        if target == 0 {
            return Ok((0, 0));
        }
        let chunk_size = target.min(32);
        let mut images = Vec::with_capacity(chunk_size);
        let mut buffer = Vec::with_capacity(chunk_size * PAGE_SIZE);
        self.checkpoint_scratch_bytes.store(
            images.capacity() * size_of::<(PageId, Arc<Page>)>() + buffer.capacity(),
            Ordering::Relaxed,
        );
        let _scratch = Scratch(&self.checkpoint_scratch_bytes);
        let mut written = 0;
        let mut internal = 0;
        while written < target {
            images.clear();
            {
                let cache = self.cache.lock().expect("cache mutex poisoned");
                let count = (target - written).min(chunk_size);
                images.extend(
                    cache
                        .dirty
                        .iter()
                        .filter(|(_, page)| !prefer_leaf || page.page_type() != PageType::Internal)
                        .take(count)
                        .map(|(&id, page)| (id, page.clone())),
                );
                if prefer_leaf && images.len() < count {
                    images.extend(
                        cache
                            .dirty
                            .iter()
                            .filter(|(_, page)| page.page_type() == PageType::Internal)
                            .take(count - images.len())
                            .map(|(&id, page)| (id, page.clone())),
                    );
                    images.sort_unstable_by_key(|(id, _)| *id);
                }
            }
            if images.is_empty() {
                break;
            }
            internal += images
                .iter()
                .filter(|(_, page)| page.page_type() == PageType::Internal)
                .count();
            for run in images.chunk_by(|(left, _), (right, _)| left.checked_add(1) == Some(*right))
            {
                let offset = u64::from(run[0].0) * PAGE_SIZE as u64;
                if run.len() == 1 {
                    self.data.write_at(offset, run[0].1.as_bytes())?;
                    continue;
                }
                buffer.clear();
                for (_, page) in run {
                    buffer.extend_from_slice(page.as_bytes());
                }
                self.data.write_at(offset, &buffer)?;
            }
            let mut cache = self.cache.lock().expect("cache mutex poisoned");
            for (id, _) in &images {
                if let Some(page) = cache.dirty.remove(id) {
                    cache.insert(*id, page);
                }
            }
            written += images.len();
        }
        Ok((written, internal))
    }

    fn sync(&self) -> Result<()> {
        self.data.sync_all()?;
        Ok(())
    }

    /// Persist the current root, free list and allocator high-water mark.
    pub fn checkpoint(
        &self,
        root: PageId,
        sequence: u64,
        minimum_active: u64,
        stats: &mut CheckpointStats,
    ) -> Result<()> {
        let prepared = self.prepare_checkpoint(root, sequence, minimum_active, false, stats)?;
        self.finish_checkpoint(prepared, stats, true)
    }

    pub fn prepare_checkpoint(
        &self,
        root: PageId,
        sequence: u64,
        minimum_active: u64,
        background: bool,
        stats: &mut CheckpointStats,
    ) -> Result<PreparedCheckpoint> {
        let prepared = Instant::now();
        // The committer cannot install another root during the checkpoint cut.
        // Snapshots started after the cut use this root or a newer one.
        self.release(minimum_active);
        let (dirty, internal) = self.flush_dirty_at_most(usize::MAX, false)?;
        stats.checkpoint_dirty_pages = dirty as u64;
        stats.checkpoint_dirty_internal_pages = internal as u64;
        let old_chain = self.chain.lock().expect("chain mutex poisoned").clone();
        let (next_page, free, pinned, from_pool) = {
            let mut allocator = self.allocator.lock().expect("allocator mutex poisoned");
            let locked = Instant::now();
            let (from_pool, fresh) =
                freelist_slots(allocator.free.len(), allocator.retained + old_chain.len());
            let next = allocator.next_page;
            let new_high = next
                .checked_add(
                    u32::try_from(fresh).map_err(|_| Error::Corrupt("page id space exhausted"))?,
                )
                .ok_or(Error::Corrupt("page id space exhausted"))?;
            // A transient refusal must leave both the allocator and the durable
            // freelist intact. Charge high-water growth before taking free IDs.
            allocator.extend_to(new_high)?;
            let pinned = allocator
                .pending
                .iter()
                .flat_map(|(_, ids)| ids.iter().copied())
                .collect::<Vec<_>>();
            stats.allocator_lock_ns = locked.elapsed().as_nanos() as u64;
            (next, std::mem::take(&mut allocator.free), pinned, from_pool)
        };
        stats.checkpoint_pinned_pages = pinned.len() as u64;
        self.checkpoint_scratch_bytes.store(
            (old_chain.capacity() + pinned.capacity()) * size_of::<PageId>() + PAGE_SIZE,
            Ordering::Relaxed,
        );
        let _scratch = Scratch(&self.checkpoint_scratch_bytes);
        // On reopen no snapshots from this process survive the file lock. Persist
        // pinned IDs as reusable on recovery, while leaving them exclusively in
        // pending until the final in-process reader releases them.
        let (head, mut reusable, chain, next_page) =
            self.write_freelist(free, &pinned, &old_chain, next_page, from_pool)?;
        if background {
            // These IDs were already free at the captured root. New commits
            // can reuse them as long as they leave their output in the WAL
            // and dirty cache. Keep the previous metadata chain until the
            // replacement metadata is durable.
            reusable.truncate(reusable.len() - old_chain.len());
            self.allocator
                .lock()
                .expect("allocator mutex poisoned")
                .free
                .extend(reusable);
            reusable = old_chain;
        }
        stats.freelist_pages = chain.len() as u64;
        stats.prepare_ns = prepared.elapsed().as_nanos() as u64;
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
        Ok(PreparedCheckpoint {
            meta,
            chain,
            reusable,
        })
    }

    pub fn finish_checkpoint(
        &self,
        prepared: PreparedCheckpoint,
        stats: &mut CheckpointStats,
        trim: bool,
    ) -> Result<()> {
        let PreparedCheckpoint {
            meta,
            chain,
            reusable,
        } = prepared;
        // Tree images and the new freelist share the page file. Both must be
        // durable before even the first metadata write can reach storage.
        let began = Instant::now();
        let synced = self.sync();
        stats.data_sync_ns = began.elapsed().as_nanos() as u64;
        synced?;
        self.write_meta(meta)?;
        let began = Instant::now();
        let synced = self.sync();
        stats.metadata_sync_ns = began.elapsed().as_nanos() as u64;
        synced?;
        self.allocator
            .lock()
            .expect("allocator mutex poisoned")
            .free
            .extend(reusable);
        *self.chain.lock().expect("chain mutex poisoned") = chain;
        // A background checkpoint's high-water mark can predate new commits.
        let length = u64::from(meta.next_page) * PAGE_SIZE as u64;
        if trim && self.data.len()? > length {
            self.data.truncate(length)?;
            self.data.sync_all()?;
        }
        Ok(())
    }

    fn write_meta(&self, meta: Meta) -> Result<()> {
        let mut page = Page::new(PageType::Meta, 0);
        let mut body = Vec::with_capacity(if meta.wal_binding.is_some() {
            BOUND_META_BODY
        } else {
            META_BODY
        });
        let format = if meta.wal_binding.is_some() {
            BOUND_META_VERSION
        } else {
            FORMAT_VERSION
        };
        body.extend_from_slice(&format.to_le_bytes());
        body.extend_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
        body.extend_from_slice(&meta.generation.to_le_bytes());
        body.extend_from_slice(&meta.root.to_le_bytes());
        body.extend_from_slice(&meta.sequence.to_le_bytes());
        body.extend_from_slice(&meta.wal_base.to_le_bytes());
        body.extend_from_slice(&meta.next_page.to_le_bytes());
        body.extend_from_slice(&meta.free_head.to_le_bytes());
        body.extend_from_slice(&0u32.to_le_bytes());
        if let Some(binding) = meta.wal_binding {
            body.extend_from_slice(&binding);
        }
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
        mut free: Vec<PageId>,
        pinned: &[PageId],
        old_chain: &[PageId],
        mut next_page: PageId,
        from_pool: usize,
    ) -> Result<(PageId, Vec<PageId>, Vec<PageId>, PageId)> {
        let capacity = IDS_PER_FREELIST_PAGE;
        let total = free.len() + pinned.len() + old_chain.len();
        if total == 0 {
            return Ok((0, Vec::new(), Vec::new(), next_page));
        }
        // A reusable page chosen for the chain also removes its own free ID.
        // Pinned pages and the previous metadata chain cannot be overwritten.
        let mut reusable = free.split_off(from_pool);
        let mut chain = free;
        let needed = from_pool.max((total - from_pool).div_ceil(capacity));
        while chain.len() < needed {
            chain.push(next_page);
            next_page = next_page
                .checked_add(1)
                .ok_or(Error::Corrupt("page id space exhausted"))?;
        }
        reusable.extend_from_slice(old_chain);
        let mut ids = reusable.iter().chain(pinned);
        // Even an empty final page must be linked and written, so its own ID
        // stays discoverable as metadata on the next open or checkpoint.
        for (index, id) in chain.iter().enumerate() {
            let mut page = Page::new(PageType::FreeList, 0);
            page.set_next(chain.get(index + 1).copied().unwrap_or(0));
            let mut body = Vec::with_capacity(capacity * 4);
            for id in ids.by_ref().take(capacity) {
                body.extend_from_slice(&id.to_le_bytes());
            }
            if !page.append_leaf(b"free", &body) {
                return Err(Error::Corrupt("free-list page overflow"));
            }
            page.seal();
            self.write_page(*id, &page)?;
        }
        debug_assert!(ids.next().is_none());
        Ok((chain[0], reusable, chain, next_page))
    }
}

fn verify_binding(data: &Arc<dyn Vfs>, length: u64, binding: Option<[u8; 16]>) -> Result<Meta> {
    let meta = META_SLOTS
        .into_iter()
        .filter(|slot| length >= (u64::from(*slot) + 1) * PAGE_SIZE as u64)
        .filter_map(|slot| read_meta_page(data, slot).ok())
        .max_by_key(|meta| meta.generation)
        .ok_or(Error::Corrupt("database has no valid metadata page"))?;
    if meta.wal_binding != binding {
        return Err(Error::Corrupt(
            "database belongs to a different WAL layout or shard",
        ));
    }
    Ok(meta)
}

#[cfg(feature = "shared-wal-research")]
pub(crate) fn verify_wal_binding(data: &Arc<dyn Vfs>, binding: [u8; 16]) -> Result<()> {
    verify_binding(data, data.len()?, Some(binding)).map(|_| ())
}

pub(crate) fn verify_independent_wal(data: &Arc<dyn Vfs>) -> Result<()> {
    let length = data.len()?;
    if length != 0 {
        verify_binding(data, length, None)?;
    }
    Ok(())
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
    if !(1..=BOUND_META_VERSION).contains(&format) || size as usize != PAGE_SIZE {
        return Err(Error::Corrupt("unsupported storage format version"));
    }
    let wal_binding = if format == BOUND_META_VERSION {
        let binding = body
            .get(META_BODY..BOUND_META_BODY)
            .and_then(|bytes| bytes.try_into().ok())
            .filter(|bytes| *bytes != [0; 16])
            .ok_or(Error::Corrupt("missing shared WAL binding"))?;
        Some(binding)
    } else {
        None
    };
    Ok(Meta {
        generation: u64::from_le_bytes(body[8..16].try_into().expect("eight")),
        root: u32::from_le_bytes(body[16..20].try_into().expect("four")),
        sequence: u64::from_le_bytes(body[20..28].try_into().expect("eight")),
        wal_base: u64::from_le_bytes(body[28..36].try_into().expect("eight")),
        next_page: u32::from_le_bytes(body[36..40].try_into().expect("four")),
        free_head: u32::from_le_bytes(body[40..44].try_into().expect("four")),
        wal_binding,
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
    // Track both metadata and reusable IDs. This bounds a malformed list by
    // the committed high-water mark even if a checksummed page repeats IDs.
    let mut seen = std::collections::HashSet::new();
    while current != 0 {
        if current < FIRST_DATA_PAGE || current >= next_page || !seen.insert(current) {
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
            let id = u32::from_le_bytes(chunk.try_into().expect("four"));
            if id < FIRST_DATA_PAGE || id >= next_page || !seen.insert(id) {
                return Err(Error::Corrupt(
                    "free-list contains an invalid or duplicate page ID",
                ));
            }
            free.push(id);
        }
        chain.push(current);
        current = page.next();
    }
    Ok((free, chain))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recycled_page_storage_is_bounded_and_never_aliases_a_reader() {
        let mut cache = Cache::new(16, 1);
        let original = Arc::new(Page::new(PageType::Leaf, 0));
        let pin = original.clone();
        cache.recycle_image(original);
        assert!(cache.recycled.is_empty());

        let reusable = Arc::new(Page::new(PageType::Leaf, 0));
        let address = Arc::as_ptr(&reusable);
        cache.recycle_image(reusable);
        cache.recycle_image(Arc::new(Page::new(PageType::Leaf, 0)));
        assert_eq!(cache.recycled.len(), 1);

        let overwritten = cache.page_image(Page::new(PageType::Internal, 1));
        assert_eq!(Arc::as_ptr(&overwritten), address);
        assert_eq!(overwritten.page_type(), PageType::Internal);
        assert_eq!(pin.page_type(), PageType::Leaf);
        assert!(cache.recycled.is_empty());
        assert_eq!(cache.page_image_reuses, 1);

        let payload_address = overwritten.as_bytes().as_ptr();
        cache.recycle_image(overwritten);
        let source = Page::new(PageType::Leaf, 0);
        let copied = cache.clone_page_image(&source);
        assert_eq!(copied.as_bytes().as_ptr(), payload_address);
        assert_eq!(copied.as_bytes(), source.as_bytes());
        assert_eq!(cache.page_payload_reuses, 1);
    }

    #[test]
    fn pressure_writeback_can_retain_internal_pages_until_checkpoint() {
        let root = tempfile::tempdir().unwrap();
        let file = crate::vfs::open_file(&root.path().join("data")).unwrap();
        let pager = Pager::open(file, 16, None, None).unwrap();
        let branch = pager.allocate().unwrap();
        let leaf = pager.allocate().unwrap();
        let mut branch_page = Page::new(PageType::Internal, 1);
        branch_page.set_first_child(leaf);
        branch_page.seal();
        let mut leaf_page = Page::new(PageType::Leaf, 0);
        assert!(leaf_page.append_leaf(b"k", b"v"));
        leaf_page.seal();
        pager.stage_dirty(HashMap::from([
            (branch, pager.page_image(branch_page)),
            (leaf, pager.page_image(leaf_page)),
        ]));
        assert_eq!(pager.flush_dirty_at_most(1, true).unwrap(), (1, 0));
        assert!(pager.cache.lock().unwrap().dirty.contains_key(&branch));
        assert_eq!(
            pager.flush_dirty_at_most(usize::MAX, false).unwrap(),
            (1, 1)
        );
        assert_eq!(pager.read_page(leaf).unwrap().value(0), b"v");
    }
}

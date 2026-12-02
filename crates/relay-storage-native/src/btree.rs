use std::{collections::HashMap, sync::Arc, time::Instant};

use crate::{
    MemoryBudget, MemoryClass, MemoryReservation, ReadProfile, Result,
    error::Error,
    page::{
        INLINE_LIMIT, LeafValue, MAX_VALUE_BYTES, OVERFLOW_CHUNK, Page, PageId, PageType,
        encode_leaf, key_fits, leaf_cell_size,
    },
    pager::Pager,
};

pub(crate) struct TxnOutput {
    pub root: Option<PageId>,
    pub pages: Vec<(PageId, Arc<Page>)>,
    pub freed: Vec<PageId>,
    pub reservation: Option<MemoryReservation>,
    pub changes: TreeWriteStats,
}

/// Cumulative tree changes made by successfully published logical transactions.
#[derive(Clone, Copy, Debug, Default)]
pub struct TreeWriteStats {
    pub root_changes: u64,
    pub internal_copies: u64,
    pub leaf_copies: u64,
    pub local_page_edits: u64,
    pub leaf_splits: u64,
    pub internal_splits: u64,
    pub separator_edits: u64,
    pub page_images: u64,
    pub retired_pages: u64,
}

impl TreeWriteStats {
    pub(crate) fn record(&mut self, other: Self) {
        self.root_changes += other.root_changes;
        self.internal_copies += other.internal_copies;
        self.leaf_copies += other.leaf_copies;
        self.local_page_edits += other.local_page_edits;
        self.leaf_splits += other.leaf_splits;
        self.internal_splits += other.internal_splits;
        self.separator_edits += other.separator_edits;
        self.page_images += other.page_images;
        self.retired_pages += other.retired_pages;
    }
}

pub(crate) struct Txn<'a> {
    pager: &'a Pager,
    reservation: Option<MemoryReservation>,
    overlay: &'a HashMap<PageId, Arc<Page>>,
    local: HashMap<PageId, Arc<Page>>,
    freed: Vec<PageId>,
    root: Option<PageId>,
    initial_root: Option<PageId>,
    changes: TreeWriteStats,
}

enum Outcome {
    Done(PageId),
    Split {
        left: PageId,
        separator: Vec<u8>,
        right: PageId,
    },
}

enum Deleted {
    Absent,
    Replaced(PageId),
    Empty,
}

impl<'a> Txn<'a> {
    pub fn new(
        pager: &'a Pager,
        overlay: &'a HashMap<PageId, Arc<Page>>,
        root: Option<PageId>,
        budget: Option<&Arc<MemoryBudget>>,
    ) -> Self {
        Self {
            pager,
            reservation: budget.map(|b| {
                b.reserve_class(MemoryClass::TransactionPages, 0)
                    .expect("zero-byte reservation")
            }),
            overlay,
            local: HashMap::new(),
            freed: Vec::new(),
            root,
            initial_root: root,
            changes: TreeWriteStats::default(),
        }
    }

    fn allocate(&mut self) -> Result<PageId> {
        // COW image, serialized WAL frame and Vec growth while framing, plus indexes.
        if let Some(charge) = &mut self.reservation {
            charge.grow(4 * crate::PAGE_SIZE + 256)?;
        }
        self.pager.allocate()
    }

    pub fn insert(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        if value.len() > MAX_VALUE_BYTES {
            return Err(Error::ValueTooLarge);
        }
        let value = if value.len() > INLINE_LIMIT {
            key_fits(key, 4)?;
            LeafValue::Overflow {
                head: self.allocate_overflow(value)?,
                bytes: value.len(),
            }
        } else {
            key_fits(key, value.len())?;
            LeafValue::Inline(value)
        };
        match self.root {
            None => {
                let mut leaf = Page::new(PageType::Leaf, 0);
                if !leaf.insert_leaf_value(0, key, value) {
                    return Err(Error::ValueTooLarge);
                }
                leaf.seal();
                let id = self.allocate()?;
                self.local.insert(id, self.pager.page_image(leaf));
                self.root = Some(id);
            }
            Some(root) => {
                let outcome = self.insert_rec(root, key, value, true)?;
                match outcome {
                    Outcome::Done(id) => self.root = Some(id),
                    Outcome::Split {
                        left,
                        separator,
                        right,
                    } => {
                        let level = self.local.get(&left).map(|page| page.level()).unwrap_or(0) + 1;
                        let mut root_page = Page::new(PageType::Internal, level);
                        root_page.set_first_child(left);
                        if !root_page.append_internal(&separator, right) {
                            return Err(Error::Corrupt("new root overflow"));
                        }
                        self.changes.separator_edits += 1;
                        root_page.seal();
                        let id = self.allocate()?;
                        self.local.insert(id, self.pager.page_image(root_page));
                        self.root = Some(id);
                    }
                }
            }
        }
        Ok(())
    }

    fn insert_rec(
        &mut self,
        old: PageId,
        key: &[u8],
        value: LeafValue<'_>,
        right_edge: bool,
    ) -> Result<Outcome> {
        let id = self.cow(old)?;
        let leaf = self
            .local
            .get(&id)
            .map(|page| page.page_type() == PageType::Leaf)
            .unwrap_or(false);
        if leaf {
            let position = {
                let page = self.local.get(&id).expect("cloned page exists");
                page.find(key)
            };
            match position {
                Ok(index) => {
                    self.retire_value(id, index)?;
                    let page = self.local_page_mut(id);
                    if let LeafValue::Inline(value) = value
                        && page.replace_leaf_value(index, value)
                    {
                        return Ok(Outcome::Done(id));
                    }
                    if !page.remove(index) {
                        return Err(Error::Corrupt("leaf compaction overflow"));
                    }
                    if page.insert_leaf_value(index, key, value) {
                        return Ok(Outcome::Done(id));
                    }
                    return self.split_leaf(id, index, key, value, false);
                }
                Err(index) => {
                    let page = self.local_page_mut(id);
                    if page.insert_leaf_value(index, key, value) {
                        return Ok(Outcome::Done(id));
                    }
                    let append = right_edge && index == page.cell_count() as usize;
                    return self.split_leaf(id, index, key, value, append);
                }
            }
        }

        let (position, child, rightmost) = {
            let page = self.local.get(&id).expect("cloned page exists");
            let position = match page.find(key) {
                Ok(position) => position + 1,
                Err(position) => position,
            };
            (
                position,
                page.child(position),
                position == page.cell_count() as usize,
            )
        };
        let outcome = self.insert_rec(child, key, value, right_edge && rightmost)?;
        match outcome {
            Outcome::Done(new_child) => {
                self.local_page_mut(id).set_child(position, new_child);
                Ok(Outcome::Done(id))
            }
            Outcome::Split {
                left,
                separator,
                right,
            } => {
                self.changes.separator_edits += 1;
                let page = self.local_page_mut(id);
                page.set_child(position, left);
                if page.insert_internal(position, &separator, right) {
                    Ok(Outcome::Done(id))
                } else {
                    self.split_internal(id, position, &separator, right)
                }
            }
        }
    }

    fn split_leaf(
        &mut self,
        id: PageId,
        index: usize,
        key: &[u8],
        value: LeafValue<'_>,
        append: bool,
    ) -> Result<Outcome> {
        let page = self.local.get(&id).expect("local leaf");
        let mut cells = (0..page.cell_count() as usize)
            .map(|i| page.cell_payload(i).to_vec())
            .collect::<Vec<_>>();
        let mut added = vec![0; leaf_cell_size(key.len(), value.stored_len())];
        encode_leaf(&mut added, key, value);
        cells.insert(index, added);
        let capacity = crate::PAGE_SIZE - 40;
        let total = cells.iter().map(|c| c.len() + 4).sum::<usize>();
        let mut left = 0;
        let middle = cells
            .iter()
            .take(cells.len() - 1)
            .enumerate()
            .filter_map(|(pos, cell)| {
                left += cell.len() + 4;
                (left <= capacity && total - left <= capacity).then(|| {
                    (
                        if append {
                            capacity - left
                        } else {
                            left.abs_diff(total - left)
                        },
                        pos + 1,
                    )
                })
            })
            .min()
            .map(|(_, pos)| pos)
            .ok_or(Error::ValueTooLarge)?;
        let left = self.local_page_mut(id);
        left.clear();
        for cell in &cells[..middle] {
            assert!(left.insert_payload(left.cell_count() as usize, cell));
        }
        let mut right = Page::new(PageType::Leaf, 0);
        for cell in &cells[middle..] {
            assert!(right.insert_payload(right.cell_count() as usize, cell));
        }
        let separator = right.key(0).to_vec();
        let right_id = self.allocate()?;
        self.local.insert(right_id, self.pager.page_image(right));
        self.changes.leaf_splits += 1;
        Ok(Outcome::Split {
            left: id,
            separator,
            right: right_id,
        })
    }

    fn split_internal(
        &mut self,
        id: PageId,
        index: usize,
        key: &[u8],
        child: PageId,
    ) -> Result<Outcome> {
        let (first_child, level) = {
            let page = self.local.get(&id).expect("cloned page exists");
            (page.first_child(), page.level())
        };
        let mut cells = {
            let page = self.local.get(&id).expect("cloned page exists");
            let mut cells = Vec::with_capacity(page.cell_count() as usize + 1);
            for position in 0..page.cell_count() as usize {
                cells.push((page.key(position).to_vec(), page.child(position + 1)));
            }
            cells.insert(index, (key.to_vec(), child));
            cells
        };
        let middle = cells.len() / 2;
        let separator = cells[middle].0.clone();
        let right_first = cells[middle].1;
        let right_cells = cells.split_off(middle + 1);
        let left_cells = cells;
        {
            let left_page = self.local_page_mut(id);
            left_page.clear();
            left_page.set_first_child(first_child);
            for (key, child) in &left_cells[..middle] {
                if !left_page.append_internal(key, *child) {
                    return Err(Error::Corrupt("internal split overflow"));
                }
            }
        }
        let mut right_page = Page::new(PageType::Internal, level);
        right_page.set_first_child(right_first);
        for (key, child) in &right_cells {
            if !right_page.append_internal(key, *child) {
                return Err(Error::Corrupt("internal split overflow"));
            }
        }
        let right_id = self.allocate()?;
        self.local
            .insert(right_id, self.pager.page_image(right_page));
        self.changes.internal_splits += 1;
        Ok(Outcome::Split {
            left: id,
            separator,
            right: right_id,
        })
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<bool> {
        let Some(root) = self.root else {
            return Ok(false);
        };
        self.root = match self.delete_rec(root, key)? {
            Deleted::Absent => return Ok(false),
            Deleted::Empty => None,
            Deleted::Replaced(mut id) => loop {
                // Non-root unary nodes preserve the levels expected by their
                // siblings. A unary root can instead be elided entirely.
                let cached;
                let page = match self.local.get(&id) {
                    Some(page) => page.as_ref(),
                    None => {
                        cached = self.read_shared(id)?;
                        cached.as_ref()
                    }
                };
                if page.page_type() != PageType::Internal || page.cell_count() != 0 {
                    break Some(id);
                }
                let child = page.first_child();
                self.retire_page(id);
                id = child;
            },
        };
        Ok(true)
    }

    fn delete_rec(&mut self, old: PageId, key: &[u8]) -> Result<Deleted> {
        let cached;
        let page = match self.local.get(&old) {
            Some(page) => page.as_ref(),
            None => {
                cached = self.read_shared(old)?;
                cached.as_ref()
            }
        };
        let position = page.find(key);
        match page.page_type() {
            PageType::Leaf => {
                let Ok(index) = position else {
                    return Ok(Deleted::Absent);
                };
                let empty = page.cell_count() == 1;
                if let LeafValue::Overflow { head, bytes } = page.leaf_value(index) {
                    self.retire_overflow(head, bytes)?;
                }
                if empty {
                    self.retire_page(old);
                    return Ok(Deleted::Empty);
                }
                let id = self.cow(old)?;
                if !self.local_page_mut(id).remove(index) {
                    return Err(Error::Corrupt("leaf compaction failed"));
                }
                Ok(Deleted::Replaced(id))
            }
            PageType::Internal => {
                let index = match position {
                    Ok(index) => index + 1,
                    Err(index) => index,
                };
                let child = page.child(index);
                let only_child = page.cell_count() == 0;
                match self.delete_rec(child, key)? {
                    Deleted::Absent => Ok(Deleted::Absent),
                    Deleted::Replaced(next) => {
                        let id = self.cow(old)?;
                        self.local_page_mut(id).set_child(index, next);
                        Ok(Deleted::Replaced(id))
                    }
                    Deleted::Empty if only_child => {
                        self.retire_page(old);
                        Ok(Deleted::Empty)
                    }
                    Deleted::Empty => {
                        let id = self.cow(old)?;
                        let branch = self.local_page_mut(id);
                        if index == 0 {
                            branch.set_first_child(branch.child(1));
                        }
                        if !branch.remove(index.saturating_sub(1)) {
                            return Err(Error::Corrupt("branch compaction failed"));
                        }
                        self.changes.separator_edits += 1;
                        Ok(Deleted::Replaced(id))
                    }
                }
            }
            _ => Err(Error::Corrupt("data tree contains a non-tree page")),
        }
    }

    fn read_shared(&self, id: PageId) -> Result<Arc<Page>> {
        match self.overlay.get(&id) {
            Some(page) => Ok(page.clone()),
            None => self.pager.read_page(id),
        }
    }

    fn local_page_mut(&mut self, id: PageId) -> &mut Page {
        Arc::get_mut(self.local.get_mut(&id).expect("local page"))
            .expect("transaction owns the only image reference")
    }

    fn retire_page(&mut self, id: PageId) {
        if let Some(page) = self.local.remove(&id) {
            self.pager.recycle_image(page);
            // No committed or earlier staged root has referenced this image.
            self.pager.discard_unpublished(std::iter::once(id));
        } else {
            self.freed.push(id);
        }
    }

    fn cow(&mut self, id: PageId) -> Result<PageId> {
        if self.local.contains_key(&id) {
            self.changes.local_page_edits += 1;
            return Ok(id);
        }
        let source = self.read_shared(id)?;
        let new_id = self.allocate()?;
        self.changes.leaf_copies += u64::from(source.page_type() == PageType::Leaf);
        self.changes.internal_copies += u64::from(source.page_type() == PageType::Internal);
        self.local
            .insert(new_id, self.pager.clone_page_image(&source));
        // Earlier group entries keep independent WAL records. Their replaced
        // pages retire at this transaction's sequence just like disk pages.
        self.freed.push(id);
        Ok(new_id)
    }

    fn allocate_overflow(&mut self, value: &[u8]) -> Result<PageId> {
        let mut head = 0;
        for chunk in value.chunks(OVERFLOW_CHUNK).rev() {
            let mut page = Page::new(PageType::Overflow, 0);
            page.set_next(head);
            assert!(page.append_leaf(b"", chunk));
            head = self.allocate()?;
            self.local.insert(head, self.pager.page_image(page));
        }
        Ok(head)
    }

    fn retire_value(&mut self, leaf: PageId, index: usize) -> Result<()> {
        let LeafValue::Overflow { head, bytes } = self.local[&leaf].leaf_value(index) else {
            return Ok(());
        };
        self.retire_overflow(head, bytes)
    }

    fn retire_overflow(&mut self, head: PageId, bytes: usize) -> Result<()> {
        let mut ids = Vec::new();
        walk_overflow(
            head,
            bytes,
            |id| match self.local.get(&id) {
                Some(page) => Ok(page.clone()),
                None => self.read_shared(id),
            },
            |id, _| {
                ids.push(id);
                Ok(())
            },
        )?;
        for id in ids {
            self.retire_page(id);
        }
        Ok(())
    }

    pub fn finish(mut self) -> TxnOutput {
        self.changes.root_changes = u64::from(self.root != self.initial_root);
        self.changes.page_images = self.local.len() as u64;
        self.changes.retired_pages = self.freed.len() as u64;
        let mut pages = self
            .local
            .into_iter()
            .map(|(id, mut page)| {
                Arc::get_mut(&mut page)
                    .expect("transaction owns the only image reference")
                    .seal();
                (id, page)
            })
            .collect::<Vec<_>>();
        pages.sort_unstable_by_key(|(id, _)| *id);
        TxnOutput {
            root: self.root,
            changes: self.changes,
            pages,
            freed: self.freed,
            reservation: self.reservation,
        }
    }
}

fn walk_overflow(
    mut next: PageId,
    mut remaining: usize,
    mut read: impl FnMut(PageId) -> Result<Arc<Page>>,
    mut visit: impl FnMut(PageId, &[u8]) -> Result<()>,
) -> Result<()> {
    while remaining != 0 {
        let page = read(next)?;
        if page.page_type() != PageType::Overflow
            || page.value(0).len() != remaining.min(OVERFLOW_CHUNK)
        {
            return Err(Error::Corrupt("invalid overflow chain"));
        }
        let chunk = page.value(0);
        visit(next, chunk)?;
        remaining -= chunk.len();
        next = page.next();
        if (remaining == 0) != (next == 0) {
            return Err(Error::Corrupt("invalid overflow chain end"));
        }
    }
    Ok(())
}

fn materialize(
    pager: &Pager,
    value: LeafValue<'_>,
    charge_time: Option<&mut std::time::Duration>,
    read: impl FnMut(PageId) -> Result<Arc<Page>>,
) -> Result<Vec<u8>> {
    let bytes = match value {
        LeafValue::Inline(value) => value.len(),
        LeafValue::Overflow { bytes, .. } => bytes,
    };
    let began = charge_time.as_ref().map(|_| Instant::now());
    let _charge = pager.reserve_class(MemoryClass::ValueMaterialization, bytes)?;
    if let (Some(out), Some(began)) = (charge_time, began) {
        *out = began.elapsed();
    }
    match value {
        LeafValue::Inline(bytes) => Ok(bytes.to_vec()),
        LeafValue::Overflow { head, bytes } => {
            let mut result = Vec::with_capacity(bytes);
            walk_overflow(head, bytes, read, |_, chunk| {
                result.extend_from_slice(chunk);
                Ok(())
            })?;
            Ok(result)
        }
    }
}

pub(crate) fn get(pager: &Pager, root: Option<PageId>, key: &[u8]) -> Result<Option<Vec<u8>>> {
    get_view(pager, &HashMap::new(), root, key)
}

/// Read through a group commit's tentative overlay so transaction preconditions
/// observe earlier transactions in the same group.
pub(crate) fn get_view(
    pager: &Pager,
    overlay: &HashMap<PageId, Arc<Page>>,
    root: Option<PageId>,
    key: &[u8],
) -> Result<Option<Vec<u8>>> {
    lookup(pager, overlay, root, key, None)
}

pub(crate) fn get_profiled(
    pager: &Pager,
    root: Option<PageId>,
    key: &[u8],
    profile: &mut ReadProfile,
) -> Result<Option<Vec<u8>>> {
    lookup(pager, &HashMap::new(), root, key, Some(profile))
}

fn lookup(
    pager: &Pager,
    overlay: &HashMap<PageId, Arc<Page>>,
    root: Option<PageId>,
    key: &[u8],
    mut profile: Option<&mut ReadProfile>,
) -> Result<Option<Vec<u8>>> {
    let Some((page, index)) = locate(pager, overlay, root, key, &mut profile)? else {
        return Ok(None);
    };
    let began = profile.as_ref().map(|_| Instant::now());
    let mut reserve_time = std::time::Duration::ZERO;
    let time_reserve = profile.as_ref().map(|_| &mut reserve_time);
    let value = materialize(pager, page.leaf_value(index), time_reserve, |id| {
        if let Some(page) = overlay.get(&id) {
            return Ok(page.clone());
        }
        match profile.as_deref_mut() {
            Some(p) => {
                p.pages += 1;
                pager.read_profiled(id, p)
            }
            None => pager.read_page(id),
        }
    })?;
    if let (Some(p), Some(began)) = (profile, began) {
        p.reservation += reserve_time;
        p.materialize += began.elapsed();
        p.value_bytes = value.len() as u64;
    }
    Ok(Some(value))
}

pub(crate) fn copy_value_to(
    pager: &Pager,
    root: Option<PageId>,
    key: &[u8],
    target: &mut impl std::io::Write,
) -> Result<Option<usize>> {
    let Some((page, index)) = locate(pager, &HashMap::new(), root, key, &mut None)? else {
        return Ok(None);
    };
    let bytes = match page.leaf_value(index) {
        LeafValue::Inline(bytes) => {
            target.write_all(bytes)?;
            bytes.len()
        }
        LeafValue::Overflow { head, bytes } => {
            walk_overflow(
                head,
                bytes,
                |id| pager.read_scan_page(id),
                |_, chunk| {
                    target.write_all(chunk)?;
                    Ok(())
                },
            )?;
            bytes
        }
    };
    Ok(Some(bytes))
}

fn locate(
    pager: &Pager,
    overlay: &HashMap<PageId, Arc<Page>>,
    root: Option<PageId>,
    key: &[u8],
    profile: &mut Option<&mut ReadProfile>,
) -> Result<Option<(Arc<Page>, usize)>> {
    let Some(mut id) = root else {
        return Ok(None);
    };
    loop {
        let page = match overlay.get(&id) {
            Some(page) => page.clone(),
            None => match profile.as_deref_mut() {
                Some(profile) => pager.read_profiled(id, profile)?,
                None => pager.read_page(id)?,
            },
        };
        let began = profile.as_ref().map(|_| Instant::now());
        let position = page.find(key);
        if let (Some(profile), Some(began)) = (profile.as_deref_mut(), began) {
            profile.pages += 1;
            profile.internal_pages += u64::from(page.page_type() == PageType::Internal);
            let elapsed = began.elapsed();
            profile.key_search += elapsed;
            if page.page_type() == PageType::Internal {
                profile.internal_search += elapsed;
            } else {
                profile.leaf_search += elapsed;
            }
        }
        match page.page_type() {
            PageType::Leaf => return Ok(position.ok().map(|index| (page, index))),
            PageType::Internal => {
                let position = match position {
                    Ok(position) => position + 1,
                    Err(position) => position,
                };
                id = page.child(position);
            }
            _ => return Err(Error::Corrupt("data tree contains a non-tree page")),
        }
    }
}

pub(crate) fn range(
    pager: &Pager,
    root: Option<PageId>,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    limit: usize,
    visit: &mut impl FnMut(&[u8], &[u8]) -> Result<()>,
) -> Result<usize> {
    let Some(root) = root else {
        return Ok(0);
    };
    let mut count = 0;
    range_rec(pager, root, start, end, limit, &mut count, visit)?;
    Ok(count)
}

fn range_rec(
    pager: &Pager,
    id: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    limit: usize,
    count: &mut usize,
    visit: &mut impl FnMut(&[u8], &[u8]) -> Result<()>,
) -> Result<()> {
    if *count >= limit {
        return Ok(());
    }
    let page = pager.read_scan_page(id)?;
    match page.page_type() {
        PageType::Leaf => {
            for index in 0..page.cell_count() as usize {
                let key = page.key(index);
                if start.is_some_and(|start| key < start) {
                    continue;
                }
                if end.is_some_and(|end| key >= end) {
                    break;
                }
                *count += 1;
                match page.leaf_value(index) {
                    LeafValue::Inline(value) => visit(key, value),
                    overflow => visit(
                        key,
                        &materialize(pager, overflow, None, |id| pager.read_scan_page(id))?,
                    ),
                }?;
                if *count >= limit {
                    break;
                }
            }
            Ok(())
        }
        PageType::Internal => {
            let cells = page.cell_count() as usize;
            for index in 0..=cells {
                // Child index covers [separator[index-1], separator[index]).
                if index > 0 && end.is_some_and(|end| end <= page.key(index - 1)) {
                    continue;
                }
                if index < cells && start.is_some_and(|start| start >= page.key(index)) {
                    continue;
                }
                range_rec(pager, page.child(index), start, end, limit, count, visit)?;
                if *count >= limit {
                    break;
                }
            }
            Ok(())
        }
        _ => Err(Error::Corrupt("data tree contains a non-tree page")),
    }
}

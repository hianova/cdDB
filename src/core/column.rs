//! Data-Oriented Design (DOD) paged contiguous columnar arrays (`4096` rows/page) with
//! validity bitmaps, O(page) Copy-on-Write RCU snapshots, and NEON/scalar predicates.

use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use no_std_tool::collections::SimpleBloom;
use no_std_tool::simd::{CmpOp, count_cmp_u32, filter_cmp_u32, sum_cmp_u32};
use no_std_tool::sync::SpinMutex;
use no_std_tool::{QsbrCollector, QsbrGuard, RcuCell};

use crate::core::commands::{AHashMap, EntityData, WriteCommand, new_ahash_map};

/// Fixed row count per column page (`4096` × `u32` = `16 KB`, fitting M1 L1D/L2).
pub const COLUMN_PAGE_ROWS: usize = 4096;

/// Aggregation functions supported on numeric `u32` columns.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AggregateOp {
    Sum,
    Avg,
    Min,
    Max,
    Count,
}

/// Output produced by [`ColumnData::aggregate`].
#[derive(Copy, Clone, Debug, PartialEq)]
pub enum AggregateOutput {
    Sum(u64),
    Avg(f64),
    Min(u32),
    Max(u32),
    Count(usize),
}

/// One contiguous page of up to [`COLUMN_PAGE_ROWS`] values paired with a packed 64-bit validity bitmap.
#[derive(Clone, Debug)]
pub struct ColumnPage<T> {
    pub data: Vec<T>,
    pub valid: Vec<u64>,
}

impl<T: Default + Clone> Default for ColumnPage<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Default + Clone> ColumnPage<T> {
    pub fn new() -> Self {
        Self {
            data: Vec::new(),
            valid: Vec::new(),
        }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            data: Vec::with_capacity(cap),
            valid: Vec::with_capacity(cap.div_ceil(64)),
        }
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.data.len()
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    #[inline(always)]
    pub fn is_valid(&self, idx: usize) -> bool {
        let block = idx >> 6;
        let bit = idx & 63;
        block < self.valid.len() && (self.valid[block] & (1u64 << bit)) != 0
    }

    #[inline]
    pub fn set_valid(&mut self, idx: usize, is_valid: bool) {
        let block = idx >> 6;
        let bit = idx & 63;
        if block >= self.valid.len() {
            if !is_valid {
                return;
            }
            self.valid.resize(block + 1, 0);
        }
        if is_valid {
            self.valid[block] |= 1u64 << bit;
        } else {
            self.valid[block] &= !(1u64 << bit);
        }
    }

    #[inline(always)]
    pub fn get(&self, idx: usize) -> Option<&T> {
        if self.is_valid(idx) {
            self.data.get(idx)
        } else {
            None
        }
    }

    #[inline]
    pub fn set(&mut self, idx: usize, val: T) {
        if idx >= self.data.len() {
            self.data.resize(idx + 1, T::default());
        }
        self.data[idx] = val;
        self.set_valid(idx, true);
    }

    #[inline]
    pub fn clear_slot(&mut self, idx: usize) {
        if idx < self.data.len() {
            self.data[idx] = T::default();
        }
        self.set_valid(idx, false);
    }
}

/// Paged columnar storage enabling O(16 KB page) Copy-on-Write updates across RCU snapshots
/// while preserving contiguous per-page memory for vectorized NEON scans.
#[derive(Clone, Debug)]
pub struct ColumnData<T> {
    pages: Vec<Arc<ColumnPage<T>>>,
    len: usize,
}

impl<T: Default + Clone> Default for ColumnData<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Default + Clone> ColumnData<T> {
    pub fn new() -> Self {
        Self {
            pages: Vec::new(),
            len: 0,
        }
    }

    pub fn from_pages(pages: Vec<Arc<ColumnPage<T>>>, len: usize) -> Self {
        Self { pages, len }
    }

    pub fn with_capacity(rows: usize) -> Self {
        let num_pages = rows.div_ceil(COLUMN_PAGE_ROWS);
        let mut pages = Vec::with_capacity(num_pages);
        for p in 0..num_pages {
            let page_rows = if p + 1 == num_pages && !rows.is_multiple_of(COLUMN_PAGE_ROWS) {
                rows % COLUMN_PAGE_ROWS
            } else {
                COLUMN_PAGE_ROWS
            };
            pages.push(Arc::new(ColumnPage::with_capacity(page_rows)));
        }
        Self { pages, len: 0 }
    }

    #[inline(always)]
    pub fn pages(&self) -> &[Arc<ColumnPage<T>>] {
        &self.pages
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline(always)]
    pub fn is_valid(&self, idx: usize) -> bool {
        let page_idx = idx / COLUMN_PAGE_ROWS;
        let offset = idx % COLUMN_PAGE_ROWS;
        self.pages
            .get(page_idx)
            .is_some_and(|p| p.is_valid(offset))
    }

    #[inline(always)]
    pub fn get(&self, idx: usize) -> Option<&T> {
        let page_idx = idx / COLUMN_PAGE_ROWS;
        let offset = idx % COLUMN_PAGE_ROWS;
        self.pages.get(page_idx).and_then(|p| p.get(offset))
    }

    #[inline]
    pub fn set_valid(&mut self, idx: usize, is_valid: bool) {
        let page_idx = idx / COLUMN_PAGE_ROWS;
        let offset = idx % COLUMN_PAGE_ROWS;
        if page_idx >= self.pages.len() {
            if !is_valid {
                return;
            }
            while self.pages.len() <= page_idx {
                self.pages.push(Arc::new(ColumnPage::new()));
            }
        }
        let page = Arc::make_mut(&mut self.pages[page_idx]);
        if offset >= page.data.len() {
            page.data.resize(offset + 1, T::default());
        }
        page.set_valid(offset, is_valid);
        if is_valid && idx + 1 > self.len {
            self.len = idx + 1;
        }
    }

    #[inline]
    pub fn set(&mut self, idx: usize, val: T) {
        let page_idx = idx / COLUMN_PAGE_ROWS;
        let offset = idx % COLUMN_PAGE_ROWS;
        while self.pages.len() <= page_idx {
            self.pages.push(Arc::new(ColumnPage::new()));
        }
        let page = Arc::make_mut(&mut self.pages[page_idx]);
        page.set(offset, val);
        if idx + 1 > self.len {
            self.len = idx + 1;
        }
    }

    #[inline]
    pub fn push(&mut self, val: T) {
        let idx = self.len;
        self.set(idx, val);
    }

    #[inline]
    pub fn clear_slot(&mut self, idx: usize) {
        if self.is_valid(idx) {
            let page_idx = idx / COLUMN_PAGE_ROWS;
            let offset = idx % COLUMN_PAGE_ROWS;
            Arc::make_mut(&mut self.pages[page_idx]).clear_slot(offset);
        }
    }

    /// Collects all valid elements across pages in row order.
    pub fn collect_valid(&self) -> Vec<T> {
        let mut out = Vec::new();
        for page in &self.pages {
            for (idx, val) in page.data.iter().enumerate() {
                if page.is_valid(idx) {
                    out.push(val.clone());
                }
            }
        }
        out
    }
}

impl ColumnData<u32> {
    /// Vectorized count of valid elements satisfying `col[i] <op> threshold` (ARM64 NEON / scalar).
    #[inline]
    pub fn count_cmp(&self, op: CmpOp, threshold: u32) -> usize {
        let mut total = 0usize;
        for page in &self.pages {
            if !page.is_empty() {
                total += count_cmp_u32(&page.data, &page.valid, op, threshold);
            }
        }
        total
    }

    /// Vectorized sum of valid elements satisfying `col[i] <op> threshold` (ARM64 NEON / scalar).
    #[inline]
    pub fn sum_cmp(&self, op: CmpOp, threshold: u32) -> u64 {
        let mut total = 0u64;
        for page in &self.pages {
            if !page.is_empty() {
                total += sum_cmp_u32(&page.data, &page.valid, op, threshold);
            }
        }
        total
    }

    /// Vectorized extraction of matching global row indices satisfying `col[i] <op> threshold` into `out`.
    #[inline]
    pub fn filter_cmp_into(&self, op: CmpOp, threshold: u32, out: &mut Vec<u32>) -> usize {
        if out.len() < self.len {
            out.resize(self.len, 0);
        }
        let mut written = 0usize;
        for (page_idx, page) in self.pages.iter().enumerate() {
            if !page.is_empty() {
                let page_written =
                    filter_cmp_u32(&page.data, &page.valid, op, threshold, &mut out[written..]);
                if page_idx > 0 && page_written > 0 {
                    let base = (page_idx * COLUMN_PAGE_ROWS) as u32;
                    for slot in &mut out[written..written + page_written] {
                        *slot += base;
                    }
                }
                written += page_written;
            }
        }
        out.truncate(written);
        written
    }

    /// Vectorized count of valid elements strictly greater than `threshold` (ARM64 NEON / scalar).
    #[inline]
    pub fn count_gt(&self, threshold: u32) -> usize {
        self.count_cmp(CmpOp::Gt, threshold)
    }

    /// Vectorized sum of valid elements strictly greater than `threshold` (ARM64 NEON / scalar).
    #[inline]
    pub fn sum_gt(&self, threshold: u32) -> u64 {
        self.sum_cmp(CmpOp::Gt, threshold)
    }

    /// Vectorized extraction of valid row indices strictly greater than `threshold` into `out`.
    #[inline]
    pub fn filter_gt_into(&self, threshold: u32, out: &mut Vec<u32>) -> usize {
        self.filter_cmp_into(CmpOp::Gt, threshold, out)
    }

    pub(crate) fn encode_u32_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.len as u64).to_le_bytes());
        out.extend_from_slice(&(self.pages.len() as u32).to_le_bytes());
        for page in &self.pages {
            out.extend_from_slice(&(page.data.len() as u32).to_le_bytes());
            for &v in &page.data {
                out.extend_from_slice(&v.to_le_bytes());
            }
            out.extend_from_slice(&(page.valid.len() as u32).to_le_bytes());
            for &w in &page.valid {
                out.extend_from_slice(&w.to_le_bytes());
            }
        }
    }

    pub(crate) fn decode_u32_from(buf: &[u8], pos: &mut usize) -> Option<Self> {
        use crate::core::codec::{read_u32, read_u64};
        let len = read_u64(buf, pos)? as usize;
        let num_pages = read_u32(buf, pos)? as usize;
        if num_pages > buf.len().saturating_sub(*pos) {
            return None;
        }
        let mut pages = Vec::with_capacity(num_pages);
        for _ in 0..num_pages {
            let data_len = read_u32(buf, pos)? as usize;
            if data_len.saturating_mul(4) > buf.len().saturating_sub(*pos) {
                return None;
            }
            let mut data = Vec::with_capacity(data_len);
            for _ in 0..data_len {
                data.push(read_u32(buf, pos)?);
            }
            let valid_len = read_u32(buf, pos)? as usize;
            if valid_len.saturating_mul(8) > buf.len().saturating_sub(*pos) {
                return None;
            }
            let mut valid = Vec::with_capacity(valid_len);
            for _ in 0..valid_len {
                valid.push(read_u64(buf, pos)?);
            }
            pages.push(Arc::new(ColumnPage { data, valid }));
        }
        Some(Self::from_pages(pages, len))
    }

    /// Computes numeric aggregations across pages respecting packed validity bitmaps.
    pub fn aggregate(&self, op: AggregateOp) -> Option<AggregateOutput> {
        let mut count = 0usize;
        let mut sum = 0u64;
        let mut min_v = u32::MAX;
        let mut max_v = u32::MIN;

        for page in &self.pages {
            let plen = page.data.len();
            let full_words = plen >> 6;
            for w in 0..full_words {
                let mut mask = page.valid.get(w).copied().unwrap_or(0);
                let base = w << 6;
                while mask != 0 {
                    let tz = mask.trailing_zeros() as usize;
                    let v = page.data[base + tz];
                    count += 1;
                    sum += v as u64;
                    if v < min_v {
                        min_v = v;
                    }
                    if v > max_v {
                        max_v = v;
                    }
                    mask &= mask - 1;
                }
            }
            for idx in (full_words << 6)..plen {
                if page.is_valid(idx) {
                    let v = page.data[idx];
                    count += 1;
                    sum += v as u64;
                    if v < min_v {
                        min_v = v;
                    }
                    if v > max_v {
                        max_v = v;
                    }
                }
            }
        }

        if count == 0 && !matches!(op, AggregateOp::Count) {
            return None;
        }
        Some(match op {
            AggregateOp::Count => AggregateOutput::Count(count),
            AggregateOp::Sum => AggregateOutput::Sum(sum),
            AggregateOp::Avg => AggregateOutput::Avg(sum as f64 / count as f64),
            AggregateOp::Min => AggregateOutput::Min(min_v),
            AggregateOp::Max => AggregateOutput::Max(max_v),
        })
    }
}

/// Wait-free RCU wrapper over a single paged [`ColumnData<T>`].
pub struct ColumnArray<T: Default + Clone + Send + Sync + 'static, const MAX_THREADS: usize> {
    rcu: RcuCell<ColumnData<T>, MAX_THREADS>,
}

impl<T: Default + Clone + Send + Sync + 'static, const MAX_THREADS: usize> Default
    for ColumnArray<T, MAX_THREADS>
{
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Default + Clone + Send + Sync + 'static, const MAX_THREADS: usize>
    ColumnArray<T, MAX_THREADS>
{
    pub fn new() -> Self {
        Self {
            rcu: RcuCell::new(ColumnData::new()),
        }
    }

    #[inline(always)]
    pub fn load<'g>(&'g self, guard: &'g QsbrGuard<'_, MAX_THREADS>) -> &'g ColumnData<T> {
        self.rcu.load(guard)
    }

    #[inline]
    pub fn swap(&self, next: ColumnData<T>, collector: &QsbrCollector<MAX_THREADS>) {
        self.rcu.swap(next, collector);
    }
}

/// Immutable RCU snapshot of a table's row directory and typed column handles.
#[derive(Clone)]
pub struct TableSnapshot<const MAX_THREADS: usize> {
    pub entity_to_row: AHashMap<usize, usize>,
    pub row_to_entity: Vec<Option<usize>>,
    pub free_rows: Vec<usize>,
    pub int_cols: AHashMap<String, Arc<ColumnArray<u32, MAX_THREADS>>>,
    pub str_cols: AHashMap<String, Arc<ColumnArray<String, MAX_THREADS>>>,
    pub blob_cols: AHashMap<String, Arc<ColumnArray<Vec<u8>, MAX_THREADS>>>,
}

impl<const MAX_THREADS: usize> Default for TableSnapshot<MAX_THREADS> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const MAX_THREADS: usize> TableSnapshot<MAX_THREADS> {
    pub fn new() -> Self {
        Self {
            entity_to_row: new_ahash_map(),
            row_to_entity: Vec::new(),
            free_rows: Vec::new(),
            int_cols: new_ahash_map(),
            str_cols: new_ahash_map(),
            blob_cols: new_ahash_map(),
        }
    }

    pub fn live_entities(&self) -> usize {
        self.entity_to_row.len()
    }

    fn alloc_row(&mut self, entity_id: usize) -> usize {
        if let Some(&existing) = self.entity_to_row.get(&entity_id) {
            return existing;
        }
        let row = if let Some(reused) = self.free_rows.pop() {
            self.row_to_entity[reused] = Some(entity_id);
            reused
        } else {
            let idx = self.row_to_entity.len();
            self.row_to_entity.push(Some(entity_id));
            idx
        };
        self.entity_to_row.insert(entity_id, row);
        row
    }

    fn free_row(&mut self, entity_id: usize) -> Option<usize> {
        let row = self.entity_to_row.remove(&entity_id)?;
        if let Some(slot) = self.row_to_entity.get_mut(row) {
            *slot = None;
        }
        self.free_rows.push(row);
        Some(row)
    }
}

fn stage_col_update<T, const M: usize>(
    cols: &mut AHashMap<String, Arc<ColumnArray<T, M>>>,
    staged: &mut AHashMap<String, ColumnData<T>>,
    name: &str,
    row: usize,
    val: T,
    guard: &QsbrGuard<'_, M>,
) where
    T: Default + Clone + Send + Sync + 'static,
{
    if let Some(buf) = staged.get_mut(name) {
        buf.set(row, val);
        return;
    }
    let mut col_data = if let Some(arr) = cols.get(name) {
        arr.load(guard).clone()
    } else {
        cols.insert(String::from(name), Arc::new(ColumnArray::new()));
        ColumnData::new()
    };
    col_data.set(row, val);
    staged.insert(String::from(name), col_data);
}

fn clear_row_in_family<T, const M: usize>(
    cols: &AHashMap<String, Arc<ColumnArray<T, M>>>,
    staged: &mut AHashMap<String, ColumnData<T>>,
    row: usize,
    guard: &QsbrGuard<'_, M>,
) where
    T: Default + Clone + Send + Sync + 'static,
{
    for (name, arr) in cols {
        if let Some(buf) = staged.get_mut(name) {
            buf.clear_slot(row);
        } else {
            let snap = arr.load(guard);
            if snap.is_valid(row) {
                let mut cloned = snap.clone();
                cloned.clear_slot(row);
                staged.insert(name.clone(), cloned);
            }
        }
    }
}

fn publish_staged<T, const M: usize>(
    cols: &AHashMap<String, Arc<ColumnArray<T, M>>>,
    staged: AHashMap<String, ColumnData<T>>,
    collector: &QsbrCollector<M>,
) where
    T: Default + Clone + Send + Sync + 'static,
{
    for (name, data) in staged {
        if let Some(arr) = cols.get(&name) {
            arr.swap(data, collector);
        }
    }
}

/// Bare-metal (`#![no_std]`) wait-free DOD columnar table engine protected by QSBR + Bloom.
pub struct TableEngine<const BLOOM_WORDS: usize = 1024, const MAX_THREADS: usize = 64> {
    collector: Arc<QsbrCollector<MAX_THREADS>>,
    snapshot: RcuCell<TableSnapshot<MAX_THREADS>, MAX_THREADS>,
    bloom: SimpleBloom<BLOOM_WORDS>,
    writer_lock: SpinMutex<TableSnapshot<MAX_THREADS>>,
}

impl<const BLOOM_WORDS: usize, const MAX_THREADS: usize> Default
    for TableEngine<BLOOM_WORDS, MAX_THREADS>
{
    fn default() -> Self {
        Self::new()
    }
}

impl<const BLOOM_WORDS: usize, const MAX_THREADS: usize>
    TableEngine<BLOOM_WORDS, MAX_THREADS>
{
    pub fn new() -> Self {
        Self {
            collector: Arc::new(QsbrCollector::new()),
            snapshot: RcuCell::new(TableSnapshot::new()),
            bloom: SimpleBloom::new(),
            writer_lock: SpinMutex::new(TableSnapshot::new()),
        }
    }

    #[inline(always)]
    pub fn collector(&self) -> &Arc<QsbrCollector<MAX_THREADS>> {
        &self.collector
    }

    #[inline(always)]
    pub fn bloom(&self) -> &SimpleBloom<BLOOM_WORDS> {
        &self.bloom
    }

    /// Loads the current RCU snapshot under a caller's active [`QsbrGuard`].
    #[inline(always)]
    pub fn load_snapshot<'g>(
        &'g self,
        guard: &'g QsbrGuard<'_, MAX_THREADS>,
    ) -> &'g TableSnapshot<MAX_THREADS> {
        self.snapshot.load(guard)
    }

    /// Returns whether `entity_id` is likely present according to the lock-free Bloom filter.
    #[inline(always)]
    pub fn may_contain(&self, entity_id: usize) -> bool {
        self.bloom.contains(&entity_id)
    }

    /// Atomically applies a batch of [`WriteCommand`]s under a single group RCU publish.
    pub fn apply_batch(&self, cmds: &[WriteCommand]) -> Result<(), &'static str> {
        if cmds.is_empty() {
            return Ok(());
        }
        let mut snap = self
            .writer_lock
            .lock()
            .map_err(|_| "writer lock poisoned")?;

        let mut int_staged: AHashMap<String, ColumnData<u32>> = new_ahash_map();
        let mut str_staged: AHashMap<String, ColumnData<String>> = new_ahash_map();
        let mut blob_staged: AHashMap<String, ColumnData<Vec<u8>>> = new_ahash_map();

        {
            let mut part = self
                .collector
                .domain()
                .register()
                .ok_or("QSBR participant slots exhausted")?;
            let guard = part.pin();

            for cmd in cmds {
                match cmd {
                    WriteCommand::Insert(entity) => {
                        Self::apply_insert_entity(
                            &mut snap,
                            entity,
                            &mut int_staged,
                            &mut str_staged,
                            &mut blob_staged,
                            &guard,
                        );
                        self.bloom.insert(&entity.entity_id);
                    }
                    WriteCommand::BatchInsert(entities) => {
                        for entity in entities {
                            Self::apply_insert_entity(
                                &mut snap,
                                entity,
                                &mut int_staged,
                                &mut str_staged,
                                &mut blob_staged,
                                &guard,
                            );
                            self.bloom.insert(&entity.entity_id);
                        }
                    }
                    WriteCommand::Delete { entity_id } => {
                        if let Some(row) = snap.free_row(*entity_id) {
                            clear_row_in_family(&snap.int_cols, &mut int_staged, row, &guard);
                            clear_row_in_family(&snap.str_cols, &mut str_staged, row, &guard);
                            clear_row_in_family(&snap.blob_cols, &mut blob_staged, row, &guard);
                        }
                    }
                }
            }
        }

        publish_staged(&snap.int_cols, int_staged, &self.collector);
        publish_staged(&snap.str_cols, str_staged, &self.collector);
        publish_staged(&snap.blob_cols, blob_staged, &self.collector);
        self.snapshot.swap(snap.clone(), &self.collector);
        drop(snap);

        let _ = self.collector.collect();
        Ok(())
    }

    fn apply_insert_entity(
        snap: &mut TableSnapshot<MAX_THREADS>,
        entity: &EntityData,
        int_staged: &mut AHashMap<String, ColumnData<u32>>,
        str_staged: &mut AHashMap<String, ColumnData<String>>,
        blob_staged: &mut AHashMap<String, ColumnData<Vec<u8>>>,
        guard: &QsbrGuard<'_, MAX_THREADS>,
    ) {
        let is_existing = snap.entity_to_row.contains_key(&entity.entity_id);
        let row = snap.alloc_row(entity.entity_id);
        if is_existing {
            clear_row_in_family(&snap.int_cols, int_staged, row, guard);
            clear_row_in_family(&snap.str_cols, str_staged, row, guard);
            clear_row_in_family(&snap.blob_cols, blob_staged, row, guard);
        }
        for (k, &v) in entity.attributes_int.iter() {
            stage_col_update(&mut snap.int_cols, int_staged, k, row, v, guard);
        }
        for (k, v) in entity.attributes.iter() {
            stage_col_update(&mut snap.str_cols, str_staged, k, row, v.clone(), guard);
        }
        for (k, v) in entity.attributes_blob.iter() {
            stage_col_update(&mut snap.blob_cols, blob_staged, k, row, v.clone(), guard);
        }
    }

    /// Evicts `entity_id` from in-memory RAM columns without removing it from persistent storage,
    /// forcing subsequent reads to exercise the cold disk + `DualCacheFF` promotion path.
    pub fn evict_from_memory(&self, entity_id: usize) -> Result<bool, &'static str> {
        let mut snap = self
            .writer_lock
            .lock()
            .map_err(|_| "writer lock poisoned")?;
        let Some(row) = snap.free_row(entity_id) else {
            return Ok(false);
        };
        let mut int_staged: AHashMap<String, ColumnData<u32>> = new_ahash_map();
        let mut str_staged: AHashMap<String, ColumnData<String>> = new_ahash_map();
        let mut blob_staged: AHashMap<String, ColumnData<Vec<u8>>> = new_ahash_map();

        {
            let mut part = self
                .collector
                .domain()
                .register()
                .ok_or("QSBR participant slots exhausted")?;
            let guard = part.pin();
            clear_row_in_family(&snap.int_cols, &mut int_staged, row, &guard);
            clear_row_in_family(&snap.str_cols, &mut str_staged, row, &guard);
            clear_row_in_family(&snap.blob_cols, &mut blob_staged, row, &guard);
        }

        publish_staged(&snap.int_cols, int_staged, &self.collector);
        publish_staged(&snap.str_cols, str_staged, &self.collector);
        publish_staged(&snap.blob_cols, blob_staged, &self.collector);
        self.snapshot.swap(snap.clone(), &self.collector);
        drop(snap);

        let _ = self.collector.collect();
        Ok(true)
    }

    /// Reads the complete in-memory [`EntityData`] row for `entity_id` if resident in RAM.
    pub fn snapshot_entity(&self, entity_id: usize) -> Option<EntityData> {
        let mut part = self.collector.domain().register()?;
        let guard = part.pin();
        let snap = self.snapshot.load(&guard);
        let &row = snap.entity_to_row.get(&entity_id)?;
        let mut attrs_int = crate::core::commands::Attributes::new();
        for (name, arr) in &snap.int_cols {
            if let Some(&v) = arr.load(&guard).get(row) {
                attrs_int.insert(name.clone(), v);
            }
        }
        let mut attrs_str = crate::core::commands::Attributes::new();
        for (name, arr) in &snap.str_cols {
            if let Some(v) = arr.load(&guard).get(row) {
                attrs_str.insert(name.clone(), v.clone());
            }
        }
        let mut attrs_blob = crate::core::commands::Attributes::new();
        for (name, arr) in &snap.blob_cols {
            if let Some(v) = arr.load(&guard).get(row) {
                attrs_blob.insert(name.clone(), v.clone());
            }
        }
        Some(EntityData {
            entity_id,
            attributes: attrs_str,
            attributes_int: attrs_int,
            attributes_blob: attrs_blob,
        })
    }

    /// Atomically replaces the entire table state from a pre-built snapshot (used by columnar restore).
    pub fn replace_snapshot(&self, next: TableSnapshot<MAX_THREADS>) -> Result<(), &'static str> {
        let mut guard = self
            .writer_lock
            .lock()
            .map_err(|_| "writer lock poisoned")?;
        self.bloom.clear();
        for &eid in next.entity_to_row.keys() {
            self.bloom.insert(&eid);
        }
        *guard = next.clone();
        self.snapshot.swap(next, &self.collector);
        drop(guard);
        let _ = self.collector.collect();
        Ok(())
    }

    /// Advances QSBR epochs and reclaims retired column snapshots.
    pub fn reclaim(&self) -> usize {
        self.collector.collect()
    }

    /// Number of resident entities currently indexed in RAM columns.
    pub fn live_entities(&self) -> usize {
        self.collector
            .domain()
            .register()
            .map(|mut p| {
                let g = p.pin();
                self.snapshot.load(&g).live_entities()
            })
            .unwrap_or(0)
    }
}

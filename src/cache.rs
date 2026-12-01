//! Zero-unsafe single-copy `DualCacheFF` v6 cold-tier accelerator, TTL wheel cache,
//! and RCU compressed in-memory warm store.

use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use dualcache_ff::{
    BitPackedU64Page, CacheStatsSnapshot, ColdPage, ColdTierStats, DualCacheFF,
    LosslessFloatPage, TlsHandle, TtlDualCache, TtlTlsHandle,
};
use no_std_tool::sync::SpinMutex;
use no_std_tool::{QsbrCollector, QsbrGuard, QsbrParticipant, RcuCell};

use crate::core::commands::{AHashMap, EntityData, new_ahash_map};

pub const COLD_SETS: usize = if cfg!(miri) { 16 } else { 8192 };
pub const COLD_WAYS: usize = 4;
pub const COLD_TLS_CAP: usize = if cfg!(miri) { 16 } else { 256 };
pub const COLD_TOTAL_CAP: usize = if cfg!(miri) { 256 } else { 65536 };

pub type ColdCacheInner<const MAX_THREADS: usize> = DualCacheFF<
    (u32, usize),
    Arc<EntityData>,
    COLD_SETS,
    COLD_WAYS,
    COLD_TLS_CAP,
    COLD_TOTAL_CAP,
    MAX_THREADS,
>;

pub type ColdCacheHandle<const MAX_THREADS: usize> =
    TlsHandle<(u32, usize), Arc<EntityData>, COLD_TLS_CAP, MAX_THREADS>;

/// Runtime configuration for [`ColdCache`] (daemon disabled by default to avoid redundant threads).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct CacheConfig {
    pub daemon_mode: bool,
}

/// Thread-safe single-copy cache wrapper promoting cold disk-resident entities into RAM with `Arc` zero-copy.
pub struct ColdCache<const MAX_THREADS: usize = 64> {
    inner: ColdCacheInner<MAX_THREADS>,
}

impl<const MAX_THREADS: usize> ColdCache<MAX_THREADS> {
    pub fn new(config: CacheConfig) -> Self {
        #[cfg(feature = "std")]
        let inner = if config.daemon_mode {
            DualCacheFF::new_with_daemon()
        } else {
            DualCacheFF::new()
        };
        #[cfg(not(feature = "std"))]
        let inner = {
            let _ = config;
            DualCacheFF::new()
        };
        Self { inner }
    }

    #[inline]
    pub fn register_thread(&self) -> ColdCacheHandle<MAX_THREADS> {
        self.inner.register_thread()
    }

    #[inline]
    pub fn get(
        &self,
        partition_id: u32,
        entity_id: usize,
        handle: &ColdCacheHandle<MAX_THREADS>,
    ) -> Option<Arc<EntityData>> {
        self.inner.get(&(partition_id, entity_id), handle)
    }

    /// Zero-`Arc::clone` cold-cache read invoking `f(&EntityData)` in-place via `DualCacheFF::get_with`.
    #[inline]
    pub fn get_with<R>(
        &self,
        partition_id: u32,
        entity_id: usize,
        handle: &ColdCacheHandle<MAX_THREADS>,
        f: impl FnOnce(&EntityData) -> R,
    ) -> Option<R> {
        self.inner
            .get_with(&(partition_id, entity_id), handle, |arc| f(arc))
    }

    #[inline]
    pub fn insert(
        &self,
        partition_id: u32,
        entity: Arc<EntityData>,
        handle: &ColdCacheHandle<MAX_THREADS>,
    ) {
        self.inner
            .insert((partition_id, entity.entity_id), entity, handle);
    }

    #[inline]
    pub fn remove(
        &self,
        partition_id: u32,
        entity_id: usize,
        handle: &ColdCacheHandle<MAX_THREADS>,
    ) -> bool {
        self.inner.remove(&(partition_id, entity_id), handle)
    }

    pub fn stats(&self) -> CacheStatsSnapshot {
        self.inner.stats()
    }

    pub fn reclaim(&self) -> usize {
        self.inner.reclaim()
    }

    /// Cooperative non-blocking reclamation step driven by a partition worker thread (0 extra threads).
    #[inline]
    pub fn reclaim_step(&self, budget: usize) -> usize {
        self.inner.reclaim_step(budget)
    }
}

pub type TtlEntityCacheHandle<const MAX_THREADS: usize = 64> =
    TtlTlsHandle<(u32, usize), Arc<EntityData>, COLD_TLS_CAP, MAX_THREADS>;

/// Concurrent TTL-aware entity cache powered by [`DualCacheFF`](dualcache_ff::TtlDualCache)
/// and a 2-level hierarchical timer wheel (`0` idle wakeups/sec).
pub struct TtlEntityCache<const MAX_THREADS: usize = 64> {
    inner: TtlDualCache<
        (u32, usize),
        Arc<EntityData>,
        COLD_SETS,
        COLD_WAYS,
        COLD_TLS_CAP,
        COLD_TOTAL_CAP,
        MAX_THREADS,
    >,
}

impl<const MAX_THREADS: usize> TtlEntityCache<MAX_THREADS> {
    pub fn new(config: CacheConfig) -> Self {
        #[cfg(feature = "std")]
        let inner = if config.daemon_mode {
            TtlDualCache::new_with_daemon()
        } else {
            TtlDualCache::new()
        };
        #[cfg(not(feature = "std"))]
        let inner = {
            let _ = config;
            TtlDualCache::new()
        };
        Self { inner }
    }

    #[inline]
    pub fn register_thread(&self) -> TtlEntityCacheHandle<MAX_THREADS> {
        self.inner.register_thread()
    }

    #[inline]
    pub fn insert_ttl(
        &self,
        partition_id: u32,
        entity: Arc<EntityData>,
        ttl_ticks: u64,
        now_tick: u64,
        handle: &TtlEntityCacheHandle<MAX_THREADS>,
    ) -> bool {
        self.inner
            .insert_at((partition_id, entity.entity_id), entity, ttl_ticks, now_tick, handle)
    }

    #[inline]
    pub fn get_live(
        &self,
        partition_id: u32,
        entity_id: usize,
        now_tick: u64,
        handle: &TtlEntityCacheHandle<MAX_THREADS>,
    ) -> Option<Arc<EntityData>> {
        self.inner.get(&(partition_id, entity_id), handle, now_tick)
    }

    #[inline]
    pub fn remove(
        &self,
        partition_id: u32,
        entity_id: usize,
        handle: &TtlEntityCacheHandle<MAX_THREADS>,
    ) -> bool {
        self.inner.remove(&(partition_id, entity_id), handle)
    }

    #[inline]
    pub fn sweep_expired(&self, now_tick: u64, handle: &TtlEntityCacheHandle<MAX_THREADS>) -> usize {
        self.inner.sweep_expired(now_tick, handle)
    }

    #[inline]
    pub fn next_deadline_tick(&self) -> Option<u64> {
        self.inner.next_deadline_tick()
    }

    #[inline]
    pub fn active_timers(&self) -> usize {
        self.inner.active_timers()
    }

    pub fn stats(&self) -> CacheStatsSnapshot {
        self.inner.stats()
    }

    pub fn reclaim(&self) -> usize {
        self.inner.reclaim()
    }
}

#[derive(Clone)]
struct WarmSnapshot {
    pages: AHashMap<String, Arc<ColdPage>>,
    stats: ColdTierStats,
}

impl WarmSnapshot {
    fn new() -> Self {
        Self {
            pages: new_ahash_map(),
            stats: ColdTierStats::default(),
        }
    }
}

/// Reusable wait-free reader handle for [`CompressedWarmStore`], avoiding per-call QSBR registration.
pub struct WarmReadHandle<'s, const MAX_THREADS: usize = 64> {
    store: &'s CompressedWarmStore<MAX_THREADS>,
    part: QsbrParticipant<'s, MAX_THREADS>,
}

impl<'s, const MAX_THREADS: usize> WarmReadHandle<'s, MAX_THREADS> {
    #[inline]
    pub fn get_u32_at(&mut self, key: &str, idx: usize) -> Option<u32> {
        let guard = self.part.pin();
        self.store.get_u32_at_guarded(key, idx, &guard)
    }

    #[inline]
    pub fn decode_u32_column(&mut self, key: &str) -> Option<Vec<u32>> {
        let guard = self.part.pin();
        self.store.decode_u32_column_guarded(key, &guard)
    }

    #[inline]
    pub fn decode_f64_column(&mut self, key: &str) -> Option<Vec<f64>> {
        let guard = self.part.pin();
        self.store.decode_f64_column_guarded(key, &guard)
    }
}

/// Bit-exact compressed in-memory column store backed by `DualCache-FF` v5 cold-tier codecs
/// and lock-free `RcuCell` snapshots with zero-allocation `&str` lookups.
pub struct CompressedWarmStore<const MAX_THREADS: usize = 64> {
    collector: Arc<QsbrCollector<MAX_THREADS>>,
    rcu: RcuCell<WarmSnapshot, MAX_THREADS>,
    writer_lock: SpinMutex<WarmSnapshot>,
}

impl<const MAX_THREADS: usize> Default for CompressedWarmStore<MAX_THREADS> {
    fn default() -> Self {
        Self::with_collector(Arc::new(QsbrCollector::new()))
    }
}

impl CompressedWarmStore<64> {
    pub fn new() -> Self {
        Self::default()
    }
}

impl<const MAX_THREADS: usize> CompressedWarmStore<MAX_THREADS> {
    pub fn with_collector(collector: Arc<QsbrCollector<MAX_THREADS>>) -> Self {
        Self {
            collector,
            rcu: RcuCell::new(WarmSnapshot::new()),
            writer_lock: SpinMutex::new(WarmSnapshot::new()),
        }
    }

    pub fn new_with_threads() -> Self {
        Self::with_collector(Arc::new(QsbrCollector::new()))
    }

    /// Registers a reusable QSBR reader handle for zero-overhead concurrent warm-store lookups.
    #[inline]
    pub fn read_handle(&self) -> Option<WarmReadHandle<'_, MAX_THREADS>> {
        let part = self.collector.domain().register()?;
        Some(WarmReadHandle { store: self, part })
    }

    fn insert_page(&self, key: String, page: ColdPage) -> Option<Arc<ColdPage>> {
        let new_raw = page.raw_bytes() as u64;
        let new_comp = page.compressed_bytes() as u64;
        let new_pay = page.payload_bytes() as u64;
        let arc_page = Arc::new(page);

        let mut state = loop {
            if let Ok(g) = self.writer_lock.lock() {
                break g;
            }
            #[cfg(feature = "std")]
            std::thread::yield_now();
        };

        state.stats.demotions += 1;
        let prev = state.pages.insert(key, arc_page);
        if let Some(ref old) = prev {
            state.stats.raw_bytes -= old.raw_bytes() as u64;
            state.stats.compressed_bytes -= old.compressed_bytes() as u64;
            state.stats.payload_bytes -= old.payload_bytes() as u64;
        }
        state.stats.raw_bytes += new_raw;
        state.stats.compressed_bytes += new_comp;
        state.stats.payload_bytes += new_pay;
        state.stats.pages = state.pages.len();

        self.rcu.swap(state.clone(), &self.collector);
        drop(state);
        let _ = self.collector.collect();
        prev
    }

    /// Thread-safe `&self` bit-packing of a `u32` column slice via `BitPackedU64Page`.
    pub fn publish_u32_column(&self, key: String, values: &[u32]) -> (usize, usize) {
        let mut wide = Vec::with_capacity(values.len());
        for &v in values {
            wide.push(v as u64);
        }
        let page = BitPackedU64Page::encode(&wide);
        let raw_u32_bytes = core::mem::size_of_val(values);
        let comp_bytes = page.compressed_bytes();
        let _ = self.insert_page(key, ColdPage::BitPackedU64(page));
        (raw_u32_bytes, comp_bytes)
    }

    /// Bit-packs a `u32` column slice via Frame-of-Reference (`BitPackedU64Page`),
    /// returning `(raw_u32_bytes, compressed_bytes)`.
    pub fn store_u32_column(&mut self, key: String, values: &[u32]) -> (usize, usize) {
        self.publish_u32_column(key, values)
    }

    /// Wait-free O(1) random element access into a compressed `u32` warm page under an active guard.
    #[inline]
    pub fn get_u32_at_guarded(
        &self,
        key: &str,
        idx: usize,
        guard: &QsbrGuard<'_, MAX_THREADS>,
    ) -> Option<u32> {
        let snap = self.rcu.load(guard);
        let page = snap.pages.get(key)?;
        match &**page {
            ColdPage::BitPackedU64(bp) => bp.get(idx).and_then(|v| u32::try_from(v).ok()),
            _ => None,
        }
    }

    /// O(1) random element access into a compressed `u32` warm page without decoding the page.
    #[inline]
    pub fn get_u32_at(&self, key: &str, idx: usize) -> Option<u32> {
        let mut part = self.collector.domain().register()?;
        let guard = part.pin();
        self.get_u32_at_guarded(key, idx, &guard)
    }

    #[inline]
    pub fn decode_u32_column_guarded(
        &self,
        key: &str,
        guard: &QsbrGuard<'_, MAX_THREADS>,
    ) -> Option<Vec<u32>> {
        let snap = self.rcu.load(guard);
        let page = snap.pages.get(key)?;
        match &**page {
            ColdPage::BitPackedU64(bp) => {
                let wide = bp.decode_all();
                let mut out = Vec::with_capacity(wide.len());
                for v in wide {
                    out.push(u32::try_from(v).ok()?);
                }
                Some(out)
            }
            _ => None,
        }
    }

    pub fn decode_u32_column(&self, key: &str) -> Option<Vec<u32>> {
        let mut part = self.collector.domain().register()?;
        let guard = part.pin();
        self.decode_u32_column_guarded(key, &guard)
    }

    /// Thread-safe `&self` lossless compression of an `f64` column slice.
    pub fn publish_f64_column(&self, key: String, values: &[f64]) -> (usize, usize) {
        let page = LosslessFloatPage::encode(values);
        let raw_bytes = page.raw_bytes();
        let comp_bytes = page.compressed_bytes();
        let _ = self.insert_page(key, ColdPage::LosslessF64(page));
        (raw_bytes, comp_bytes)
    }

    /// Compresses an `f64` column slice losslessly (100% bit-exact IEEE-754 `to_bits()`).
    pub fn store_f64_column(&mut self, key: String, values: &[f64]) -> (usize, usize) {
        self.publish_f64_column(key, values)
    }

    #[inline]
    pub fn decode_f64_column_guarded(
        &self,
        key: &str,
        guard: &QsbrGuard<'_, MAX_THREADS>,
    ) -> Option<Vec<f64>> {
        let snap = self.rcu.load(guard);
        let page = snap.pages.get(key)?;
        match &**page {
            ColdPage::LosslessF64(lp) => Some(lp.decode_all()),
            _ => None,
        }
    }

    pub fn decode_f64_column(&self, key: &str) -> Option<Vec<f64>> {
        let mut part = self.collector.domain().register()?;
        let guard = part.pin();
        self.decode_f64_column_guarded(key, &guard)
    }

    pub fn remove_concurrent(&self, key: &str) -> bool {
        let mut state = loop {
            if let Ok(g) = self.writer_lock.lock() {
                break g;
            }
            #[cfg(feature = "std")]
            std::thread::yield_now();
        };
        if !state.pages.contains_key(key) {
            return false;
        }
        if let Some(old) = state.pages.remove(key) {
            state.stats.raw_bytes -= old.raw_bytes() as u64;
            state.stats.compressed_bytes -= old.compressed_bytes() as u64;
            state.stats.payload_bytes -= old.payload_bytes() as u64;
            state.stats.pages = state.pages.len();
            self.rcu.swap(state.clone(), &self.collector);
            drop(state);
            let _ = self.collector.collect();
            true
        } else {
            false
        }
    }

    pub fn remove(&mut self, key: &str) -> bool {
        self.remove_concurrent(key)
    }

    pub fn len(&self) -> usize {
        self.collector
            .domain()
            .register()
            .map(|mut p| {
                let g = p.pin();
                self.rcu.load(&g).pages.len()
            })
            .unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn stats(&self) -> ColdTierStats {
        self.collector
            .domain()
            .register()
            .map(|mut p| {
                let g = p.pin();
                self.rcu.load(&g).stats
            })
            .unwrap_or_default()
    }
}

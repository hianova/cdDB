//! Zero-unsafe single-copy `DualCacheFF` v5 cold-tier accelerator, TTL wheel cache,
//! and compressed in-memory warm store.

use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use dualcache_ff::{
    BitPackedU64Page, CacheStatsSnapshot, ColdPage, ColdTierStats, ColdTierStore, DualCacheFF,
    LosslessFloatPage, TlsHandle, TtlDualCache, TtlTlsHandle,
};

use crate::core::commands::EntityData;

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

/// Bit-exact compressed in-memory column store backed by `DualCache-FF` v5 cold-tier codecs.
pub struct CompressedWarmStore {
    store: ColdTierStore<String, ColdPage>,
}

impl Default for CompressedWarmStore {
    fn default() -> Self {
        Self::new()
    }
}

impl CompressedWarmStore {
    pub fn new() -> Self {
        Self {
            store: ColdTierStore::new(),
        }
    }

    /// Bit-packs a `u32` column slice via Frame-of-Reference (`BitPackedU64Page`),
    /// returning `(raw_u32_bytes, compressed_bytes)`.
    pub fn store_u32_column(&mut self, key: String, values: &[u32]) -> (usize, usize) {
        let mut wide = Vec::with_capacity(values.len());
        for &v in values {
            wide.push(v as u64);
        }
        let page = BitPackedU64Page::encode(&wide);
        let raw_u32_bytes = core::mem::size_of_val(values);
        let comp_bytes = page.compressed_bytes();
        let _ = self.store.insert_page(key, ColdPage::BitPackedU64(page));
        (raw_u32_bytes, comp_bytes)
    }

    /// O(1) random element access into a compressed `u32` warm page without full-page decode.
    pub fn get_u32_at(&self, key: &str, idx: usize) -> Option<u32> {
        let page = self.store.get_page(&String::from(key))?;
        match page {
            ColdPage::BitPackedU64(bp) => bp.get(idx).and_then(|v| u32::try_from(v).ok()),
            _ => None,
        }
    }

    pub fn decode_u32_column(&self, key: &str) -> Option<Vec<u32>> {
        let page = self.store.get_page(&String::from(key))?;
        match page {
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

    /// Compresses an `f64` column slice losslessly (100% bit-exact IEEE-754 `to_bits()`).
    pub fn store_f64_column(&mut self, key: String, values: &[f64]) -> (usize, usize) {
        let page = LosslessFloatPage::encode(values);
        let raw_bytes = page.raw_bytes();
        let comp_bytes = page.compressed_bytes();
        let _ = self.store.insert_page(key, ColdPage::LosslessF64(page));
        (raw_bytes, comp_bytes)
    }

    pub fn decode_f64_column(&self, key: &str) -> Option<Vec<f64>> {
        let page = self.store.get_page(&String::from(key))?;
        match page {
            ColdPage::LosslessF64(lp) => Some(lp.decode_all()),
            _ => None,
        }
    }

    pub fn remove(&mut self, key: &str) -> bool {
        self.store.remove(&String::from(key)).is_some()
    }

    pub fn len(&self) -> usize {
        self.store.len()
    }

    pub fn is_empty(&self) -> bool {
        self.store.is_empty()
    }

    pub fn stats(&self) -> ColdTierStats {
        self.store.stats()
    }
}

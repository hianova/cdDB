//! Zero-unsafe `DualCacheFF` cold-tier accelerator storing `Arc<EntityData>` for zero-copy promotion.

use alloc::sync::Arc;
use dualcache_ff::{CacheStatsSnapshot, DefaultExponentialPolicy, DualCacheFF, TlsHandle};

use crate::core::commands::EntityData;

pub const COLD_T0_CAP: usize = if cfg!(miri) { 16 } else { 4096 };
pub const COLD_T1_CAP: usize = if cfg!(miri) { 32 } else { 8192 };
pub const COLD_T2_CAP: usize = if cfg!(miri) { 64 } else { 32768 };
pub const COLD_TLS_CAP: usize = if cfg!(miri) { 16 } else { 256 };
pub const COLD_TOTAL_CAP: usize = if cfg!(miri) { 256 } else { 65536 };

pub type ColdCacheInner<const MAX_THREADS: usize> = DualCacheFF<
    (u32, usize),
    Arc<EntityData>,
    DefaultExponentialPolicy,
    COLD_T0_CAP,
    COLD_T1_CAP,
    COLD_T2_CAP,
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

/// Thread-safe multi-tier cache wrapper promoting cold disk-resident entities into RAM with `Arc` zero-copy.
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

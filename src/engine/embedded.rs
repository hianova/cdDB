//! SQLite-style embedded database engine unifying `#![no_std]` (`MemoryFs`) and `std` (`StdFs`).
//!
//! Combines wait-free RCU DOD columns, CRC32-framed WAL + `entities.bin` recovery,
//! NEON vectorized analytics, and optional `DualCacheFF` v3 cold-to-hot promotion.

use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;

#[cfg(feature = "dualcache-ff")]
use crate::cache::{
    CacheConfig, ColdCache, ColdCacheHandle, CompressedWarmStore, TtlEntityCache,
    TtlEntityCacheHandle,
};
#[cfg(feature = "dualcache-ff")]
use dualcache_ff::ColdTierStats;
use no_std_tool::QsbrParticipant;
use crate::core::column::TableEngine;
use crate::core::commands::{Attributes, ColumnValue, EntityData, WriteCommand, AHashMap};
use crate::core::dsl::{QueryParseError, parse_query};
use crate::core::query::{QueryNode, QueryResult, QuerySession};
use crate::io::columnar_snapshot::ColumnarSnapshotWriter;
use crate::io::platform::FileSystem;
use crate::io::storage::{Storage, collect_storage_op_refs, recover_into_table};
use crate::io::wal::{MemoryWal, NoopWal, WalProvider};
#[cfg(feature = "std")]
use crate::io::wal::{StdWal, WalMode};

/// Embedded synchronous DOD columnar + WAL database usable in `#![no_std]` or on local disk (`std`).
pub struct EmbeddedDb<const MAX_THREADS: usize = 64> {
    table: TableEngine<MAX_THREADS>,
    storage: Storage<MAX_THREADS>,
    wal: Arc<dyn WalProvider>,
    #[cfg(feature = "dualcache-ff")]
    cold_cache: Arc<ColdCache<MAX_THREADS>>,
    #[cfg(feature = "dualcache-ff")]
    ttl_cache: Arc<TtlEntityCache<MAX_THREADS>>,
    #[cfg(feature = "dualcache-ff")]
    warm_store: CompressedWarmStore<MAX_THREADS>,
    #[cfg(feature = "dualcache-ff")]
    partition_id: u32,
}

/// Reusable thread-local read handle on [`EmbeddedDb`] avoiding per-call QSBR registration.
pub struct ReadHandle<'db, const MAX_THREADS: usize = 64> {
    db: &'db EmbeddedDb<MAX_THREADS>,
    part: QsbrParticipant<'db, MAX_THREADS>,
    scratch_u32: Vec<u32>,
}

impl<'db, const MAX_THREADS: usize> ReadHandle<'db, MAX_THREADS> {
    #[inline]
    pub fn get_int(&mut self, entity_id: usize, attr: &str) -> Option<u32> {
        let guard = self.part.pin();
        let snap = self.db.table.load_snapshot(&guard);
        let &row = snap.entity_to_row.get(&entity_id)?;
        snap.int_cols.get(attr)?.load(&guard).get(row).copied()
    }

    #[inline]
    pub fn get_str(&mut self, entity_id: usize, attr: &str) -> Option<String> {
        let guard = self.part.pin();
        let snap = self.db.table.load_snapshot(&guard);
        let &row = snap.entity_to_row.get(&entity_id)?;
        snap.str_cols.get(attr)?.load(&guard).get(row).cloned()
    }

    #[inline]
    pub fn get_str_with<R>(
        &mut self,
        entity_id: usize,
        attr: &str,
        f: impl FnOnce(&str) -> R,
    ) -> Option<R> {
        let guard = self.part.pin();
        let snap = self.db.table.load_snapshot(&guard);
        let &row = snap.entity_to_row.get(&entity_id)?;
        let s = snap.str_cols.get(attr)?.load(&guard).get(row)?;
        Some(f(s.as_str()))
    }

    #[inline]
    pub fn get_blob(&mut self, entity_id: usize, attr: &str) -> Option<Vec<u8>> {
        let guard = self.part.pin();
        let snap = self.db.table.load_snapshot(&guard);
        let &row = snap.entity_to_row.get(&entity_id)?;
        snap.blob_cols.get(attr)?.load(&guard).get(row).cloned()
    }

    #[inline]
    pub fn get_entity(&mut self, entity_id: usize) -> Option<EntityData> {
        let ram = {
            let guard = self.part.pin();
            self.db.table.snapshot_entity_guarded(entity_id, &guard)
        };
        ram.or_else(|| self.db.storage.read_entity(entity_id))
    }

    /// Wait-free O(1) warm-tier lookup sharing this handle's QSBR participant (zero re-registration).
    #[cfg(feature = "dualcache-ff")]
    #[inline]
    pub fn get_warm_u32_at(&mut self, attr: &str, idx: usize) -> Option<u32> {
        let guard = self.part.pin();
        self.db.warm_store.get_u32_at_guarded(attr, idx, &guard)
    }

    /// Executes a batch of [`QueryNode`]s reusing this handle's QSBR registration and scratch buffer.
    #[inline]
    pub fn execute_batch(&mut self, nodes: &[QueryNode<'_>], cb: impl FnMut(QueryResult<'_>)) {
        let guard = self.part.pin();
        QuerySession::execute_batch_with_scratch(
            &guard,
            &self.db.table,
            &mut self.scratch_u32,
            nodes,
            cb,
        );
    }

    /// Parses and executes a `cdDB` text query reusing this handle's QSBR registration.
    #[inline]
    pub fn query(
        &mut self,
        dsl: &str,
        cb: impl FnMut(QueryResult<'_>),
    ) -> Result<(), QueryParseError> {
        let nodes = parse_query(dsl)?;
        self.execute_batch(&nodes, cb);
        Ok(())
    }
}

impl<const MAX_THREADS: usize> EmbeddedDb<MAX_THREADS> {
    /// Opens an embedded database backed by real local OS files (`StdFs` + `StdWal`).
    #[cfg(feature = "std")]
    pub fn open(dir_path: &str, wal_mode: WalMode) -> Result<Self, String> {
        let fs = Arc::new(crate::io::platform::StdFs);
        let wal_path = format!("{}/wal.log", dir_path.trim_end_matches('/'));
        fs.create_dir_all(dir_path)?;
        let wal: Arc<dyn WalProvider> = match wal_mode {
            WalMode::Noop => Arc::new(NoopWal),
            _ => Arc::new(StdWal::new(wal_path, fs.clone(), wal_mode)?),
        };
        #[cfg(feature = "dualcache-ff")]
        let cfg = CacheConfig::default();
        #[cfg(not(feature = "dualcache-ff"))]
        let cfg = ();
        Self::open_with_fs(dir_path, fs, wal, 0, cfg)
    }

    /// Opens an embedded database backed by an arbitrary [`FileSystem`] (e.g., `MemoryFs` for `#![no_std]` / Miri).
    pub fn open_memory(dir_path: &str, fs: Arc<dyn FileSystem>, use_wal: bool) -> Result<Self, String> {
        let wal_path = format!("{}/wal.log", dir_path.trim_end_matches('/'));
        let wal: Arc<dyn WalProvider> = if use_wal {
            Arc::new(MemoryWal::new(wal_path, fs.clone()))
        } else {
            Arc::new(NoopWal)
        };
        #[cfg(feature = "dualcache-ff")]
        let cfg = CacheConfig { daemon_mode: false };
        #[cfg(not(feature = "dualcache-ff"))]
        let cfg = ();
        Self::open_with_fs(dir_path, fs, wal, 0, cfg)
    }

    /// Internal constructor shared across `MemoryFs` and `StdFs`, performing full crash recovery.
    pub fn open_with_fs(
        dir_path: &str,
        fs: Arc<dyn FileSystem>,
        wal: Arc<dyn WalProvider>,
        partition_id: u32,
        #[cfg(feature = "dualcache-ff")] cache_config: CacheConfig,
        #[cfg(not(feature = "dualcache-ff"))] _cache_config: (),
    ) -> Result<Self, String> {
        let storage = Storage::open(String::from(dir_path), fs)?;
        let table = TableEngine::new();
        recover_into_table(&storage, &*wal, &table)?;

        #[cfg(not(feature = "dualcache-ff"))]
        let _ = partition_id;

        #[cfg(feature = "dualcache-ff")]
        let warm_store = CompressedWarmStore::with_collector(Arc::clone(table.collector()));

        Ok(Self {
            table,
            storage,
            wal,
            #[cfg(feature = "dualcache-ff")]
            cold_cache: Arc::new(ColdCache::new(cache_config)),
            #[cfg(feature = "dualcache-ff")]
            ttl_cache: Arc::new(TtlEntityCache::new(cache_config)),
            #[cfg(feature = "dualcache-ff")]
            warm_store,
            #[cfg(feature = "dualcache-ff")]
            partition_id,
        })
    }

    /// Registers a reusable [`ReadHandle`] for this thread, eliminating per-call QSBR registration.
    #[inline]
    pub fn read_handle(&self) -> Option<ReadHandle<'_, MAX_THREADS>> {
        let part = self.table.collector().domain().register()?;
        Some(ReadHandle {
            db: self,
            part,
            scratch_u32: Vec::new(),
        })
    }

    pub fn table(&self) -> &TableEngine<MAX_THREADS> {
        &self.table
    }

    pub fn storage(&self) -> &Storage<MAX_THREADS> {
        &self.storage
    }

    #[cfg(feature = "dualcache-ff")]
    pub fn cold_cache(&self) -> &ColdCache<MAX_THREADS> {
        &self.cold_cache
    }

    #[cfg(feature = "dualcache-ff")]
    pub fn ttl_cache(&self) -> &TtlEntityCache<MAX_THREADS> {
        &self.ttl_cache
    }

    /// Writes a batch of commands durably through WAL -> Storage -> RAM columns.
    pub fn apply_batch(&self, cmds: &[WriteCommand]) -> Result<(), String> {
        if cmds.is_empty() {
            return Ok(());
        }
        self.wal.append_slice(cmds)?;
        let (upserts, deletes) = collect_storage_op_refs(cmds);
        self.storage.append_op_refs(&upserts, &deletes)?;
        self.table.apply_batch(cmds).map_err(String::from)
    }

    pub fn insert_entity(&self, entity: EntityData) -> Result<(), String> {
        self.apply_batch(&[WriteCommand::Insert(entity)])
    }

    pub fn insert(&self, entity_id: usize, attrs: AHashMap<String, ColumnValue>) -> Result<(), String> {
        self.apply_batch(&[WriteCommand::insert_typed(entity_id, attrs)])
    }

    pub fn batch_insert(&self, entities: Vec<EntityData>) -> Result<(), String> {
        self.apply_batch(&[WriteCommand::BatchInsert(entities)])
    }

    pub fn delete(&self, entity_id: usize) -> Result<(), String> {
        self.apply_batch(&[WriteCommand::Delete { entity_id }])
    }

    /// Reads one entity via RAM RCU first, falling back to zero-copy `DualCacheFF` -> cold `Storage`.
    #[cfg(feature = "dualcache-ff")]
    pub fn get_entity_tiered(
        &self,
        entity_id: usize,
        cache_handle: &ColdCacheHandle<MAX_THREADS>,
    ) -> Option<Arc<EntityData>> {
        if let Some(in_ram) = self.table.snapshot_entity(entity_id) {
            return Some(Arc::new(in_ram));
        }
        if let Some(cached) = self.cold_cache.get(self.partition_id, entity_id, cache_handle) {
            return Some(cached);
        }
        let disk_entity = Arc::new(self.storage.read_entity(entity_id)?);
        self.cold_cache
            .insert(self.partition_id, Arc::clone(&disk_entity), cache_handle);
        Some(disk_entity)
    }

    /// Zero-`Arc::clone` tiered lookup invoking `f(&EntityData)` in-place via `DualCacheFF::get_with`.
    #[cfg(feature = "dualcache-ff")]
    pub fn get_entity_tiered_with<R>(
        &self,
        entity_id: usize,
        cache_handle: &ColdCacheHandle<MAX_THREADS>,
        f: impl FnOnce(&EntityData) -> R,
    ) -> Option<R> {
        if let Some(in_ram) = self.table.snapshot_entity(entity_id) {
            return Some(f(&in_ram));
        }
        let mut f_opt = Some(f);
        if let Some(res) =
            self.cold_cache
                .get_with(self.partition_id, entity_id, cache_handle, |ent| {
                    f_opt.take().map(|cb| cb(ent))
                })
        {
            return res;
        }
        let disk_entity = Arc::new(self.storage.read_entity(entity_id)?);
        let out = f_opt.take().map(|cb| cb(&disk_entity));
        self.cold_cache
            .insert(self.partition_id, disk_entity, cache_handle);
        out
    }

    /// Direct cold/RAM lookup without `DualCacheFF`.
    pub fn get_entity(&self, entity_id: usize) -> Option<EntityData> {
        self.table
            .snapshot_entity(entity_id)
            .or_else(|| self.storage.read_entity(entity_id))
    }

    pub fn get_int(&self, entity_id: usize, attr: &str) -> Option<u32> {
        let mut h = self.read_handle()?;
        h.get_int(entity_id, attr)
    }

    pub fn get_str(&self, entity_id: usize, attr: &str) -> Option<String> {
        let mut h = self.read_handle()?;
        h.get_str(entity_id, attr)
    }

    pub fn get_blob(&self, entity_id: usize, attr: &str) -> Option<Vec<u8>> {
        let mut h = self.read_handle()?;
        h.get_blob(entity_id, attr)
    }

    /// Executes a batch of query nodes under a single QSBR critical-section pin.
    pub fn execute_batch(&self, nodes: &[QueryNode<'_>], cb: impl FnMut(QueryResult<'_>)) {
        if let Some(mut part) = self.table.collector().domain().register() {
            let mut sess = QuerySession::new(&mut part, &self.table);
            sess.execute_batch(nodes, cb);
        }
    }

    /// Parses and executes a `cdDB` text query string under a single QSBR critical-section pin.
    pub fn query(
        &self,
        dsl: &str,
        cb: impl FnMut(QueryResult<'_>),
    ) -> Result<(), QueryParseError> {
        let nodes = parse_query(dsl)?;
        self.execute_batch(&nodes, cb);
        Ok(())
    }

    /// Writes a CRC32-verified columnar snapshot (`CDCS`) of the current in-memory table.
    pub fn save_columnar_snapshot(&self, fs: &dyn FileSystem, path: &str) -> Result<(), String> {
        let mut writer = ColumnarSnapshotWriter::new();
        writer.add_table(&self.table)?;
        writer.write_to(fs, path)
    }

    /// Evicts `entity_id` from in-memory RAM columns so it remains persisted on disk (`entities.bin`).
    pub fn evict_cold(&self, entity_id: usize) -> Result<bool, String> {
        self.table.evict_from_memory(entity_id).map_err(String::from)
    }

    /// Persists an entity durably through WAL + Storage + RAM and caches it with an explicit TTL deadline.
    #[cfg(feature = "dualcache-ff")]
    pub fn insert_entity_with_ttl(
        &self,
        entity: EntityData,
        ttl_ticks: u64,
        now_tick: u64,
        handle: &TtlEntityCacheHandle<MAX_THREADS>,
    ) -> Result<bool, String> {
        let arc_entity = Arc::new(entity.clone());
        self.insert_entity(entity)?;
        Ok(self
            .ttl_cache
            .insert_ttl(self.partition_id, arc_entity, ttl_ticks, now_tick, handle))
    }

    /// Zero-atomic TTL-aware lookup returning `None` immediately once `deadline_tick <= now_tick`.
    #[cfg(feature = "dualcache-ff")]
    pub fn get_entity_ttl(
        &self,
        entity_id: usize,
        now_tick: u64,
        handle: &TtlEntityCacheHandle<MAX_THREADS>,
    ) -> Option<Arc<EntityData>> {
        self.ttl_cache
            .get_live(self.partition_id, entity_id, now_tick, handle)
    }

    /// Advances the hierarchical timer wheel to `now_tick` and batch-evicts expired cached entities.
    #[cfg(feature = "dualcache-ff")]
    pub fn sweep_expired_entities(
        &self,
        now_tick: u64,
        handle: &TtlEntityCacheHandle<MAX_THREADS>,
    ) -> usize {
        self.ttl_cache.sweep_expired(now_tick, handle)
    }

    /// Compresses all live values of an integer column into the warm bit-packed tier (`BitPackedU64Page`).
    #[cfg(feature = "dualcache-ff")]
    pub fn compress_u32_column_to_warm(&self, attr: &str) -> Option<(usize, usize)> {
        let vals = {
            let mut part = self.table.collector().domain().register()?;
            let guard = part.pin();
            let snap = self.table.load_snapshot(&guard);
            let col_arr = snap.int_cols.get(attr)?;
            col_arr.load(&guard).collect_valid()
        };
        Some(
            self.warm_store
                .publish_u32_column(String::from(attr), &vals),
        )
    }

    /// Reads one `u32` element from the compressed warm column store in O(1) without decoding the page.
    #[cfg(feature = "dualcache-ff")]
    pub fn get_warm_u32_at(&self, attr: &str, idx: usize) -> Option<u32> {
        self.warm_store.get_u32_at(attr, idx)
    }

    /// Returns compression and accounting metrics for the warm compressed column store.
    #[cfg(feature = "dualcache-ff")]
    pub fn warm_store_stats(&self) -> ColdTierStats {
        self.warm_store.stats()
    }

    /// Flushes WAL, compacts `entities.bin`, and truncates the consumed WAL log.
    pub fn compact(&self) -> Result<usize, String> {
        self.wal.sync()?;
        let live = self.storage.compact()?;
        self.wal.truncate()?;
        Ok(live)
    }

    /// Flushes pending WAL records cleanly.
    pub fn sync(&self) -> Result<(), String> {
        self.wal.sync()
    }
}

/// Convenience helper for building an [`EntityData`] with one integer attribute.
pub fn entity_with_int(entity_id: usize, key: &str, value: u32) -> EntityData {
    let mut attributes_int = Attributes::new();
    attributes_int.insert(String::from(key), value);
    EntityData {
        entity_id,
        attributes: Attributes::new(),
        attributes_int,
        attributes_blob: Attributes::new(),
    }
}

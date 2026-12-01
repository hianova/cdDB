//! Postgres-style multi-partition concurrent database dispatcher with unified event-driven
//! (`thread::park`/`unpark`) worker-per-partition threads, group-commit WAL batching,
//! cooperative `DualCacheFF` reclamation, wait-free batch queries, and strict RAII join.

use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, Ordering, fence};
use no_std_tool::collections::BoundedQueue;
use no_std_tool::sync::Backoff;
use std::thread::{self, JoinHandle, Thread};
use std::time::Instant;

#[cfg(feature = "dualcache-ff")]
use crate::cache::{CacheConfig, ColdCache, ColdCacheHandle};
#[cfg(feature = "dualcache-ff")]
use crate::core::commands::EntityData;
#[cfg(not(feature = "dualcache-ff"))]
#[derive(Copy, Clone, Debug, Default)]
pub struct CacheConfig {
    pub daemon_mode: bool,
}

use crate::core::async_signal::{CompletionFuture, CompletionSignal};
use crate::core::column::TableEngine;
use crate::core::commands::{AHashMap, PartitionCommand, WriteCommand, new_ahash_map};
use crate::core::dsl::{QueryParseError, parse_query};
use crate::core::query::{QueryNode, QueryResult, QuerySession};
use crate::io::platform::{FileSystem, MemoryFs, StdFs};
use crate::io::storage::{Storage, collect_storage_ops, recover_into_table};
use crate::io::wal::{MemoryWal, NoopWal, StdWal, WalMode, WalProvider};

#[derive(Clone, Debug)]
pub struct PartitionMetrics {
    pub name: String,
    pub partition_id: u32,
    pub live_entities: usize,
    pub disk_entities: usize,
}

#[derive(Clone, Debug)]
pub struct DbMetrics {
    pub partitions: Vec<PartitionMetrics>,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub background_threads: usize,
}

const PARTITION_QUEUE_CAP: usize = if cfg!(miri) { 64 } else { 4096 };

struct PartitionRuntime<const BLOOM_WORDS: usize, const MAX_THREADS: usize> {
    name: String,
    partition_id: u32,
    table: Arc<TableEngine<BLOOM_WORDS, MAX_THREADS>>,
    storage: Arc<Storage<MAX_THREADS>>,
    queue: Arc<BoundedQueue<PartitionCommand, PARTITION_QUEUE_CAP>>,
    closed: Arc<AtomicBool>,
    worker_exited: Arc<AtomicBool>,
    worker_thread: Thread,
    thread: Option<JoinHandle<()>>,
}

/// Non-blocking group-commit handle waking the owning partition thread via event `unpark`.
#[derive(Clone)]
pub struct PartitionWriter {
    queue: Arc<BoundedQueue<PartitionCommand, PARTITION_QUEUE_CAP>>,
    closed: Arc<AtomicBool>,
    worker_exited: Arc<AtomicBool>,
    worker_thread: Thread,
}

impl PartitionWriter {
    fn push_blocking(&self, mut cmd: PartitionCommand) -> Result<(), &'static str> {
        let mut backoff = Backoff::new();
        for spin in 0..10_000 {
            if self.closed.load(Ordering::Acquire) {
                return Err("Partition worker shut down");
            }
            match self.queue.push(cmd) {
                Ok(()) => {
                    self.worker_thread.unpark();
                    return Ok(());
                }
                Err(returned) => {
                    cmd = returned;
                    if cfg!(miri) {
                        thread::yield_now();
                    } else {
                        backoff.snooze();
                        if spin > 64 {
                            thread::yield_now();
                        }
                    }
                }
            }
        }
        Err("Partition command queue congested")
    }

    fn enqueue_signal<T>(
        &self,
        make_cmd: impl FnOnce(Arc<CompletionSignal<T>>) -> PartitionCommand,
        on_err: impl FnOnce(&'static str) -> T,
    ) -> Result<Arc<CompletionSignal<T>>, T> {
        let sig = Arc::new(CompletionSignal::new());
        if let Err(err) = self.push_blocking(make_cmd(Arc::clone(&sig))) {
            return Err(on_err(err));
        }
        // Pair with the worker's `worker_exited.store(true, SeqCst)` before final queue drain
        // so a signal pushed concurrently with shutdown can never hang uncompleted.
        fence(Ordering::SeqCst);
        if self.worker_exited.load(Ordering::SeqCst) && !sig.is_done() {
            return Err(on_err("Partition worker shut down"));
        }
        Ok(sig)
    }

    pub fn send(&self, cmd: WriteCommand) -> Result<(), &'static str> {
        self.push_blocking(PartitionCommand::Write(cmd))
    }

    pub fn compact(&self) -> Result<(), &'static str> {
        self.push_blocking(PartitionCommand::Compact(None))
    }

    /// Blocks cleanly (via `thread::park`) until `entities.bin` is compacted and WAL truncated.
    pub fn compact_sync(&self) -> Result<usize, String> {
        match self.enqueue_signal(
            |s| PartitionCommand::Compact(Some(s)),
            |e| Err(String::from(e)),
        ) {
            Ok(sig) => sig.wait(),
            Err(err) => err,
        }
    }

    /// Blocks cleanly (via `thread::park`) until all previously enqueued commands are synced to WAL, Storage, and RAM.
    pub fn flush(&self) -> Result<(), &'static str> {
        match self.enqueue_signal(|s| PartitionCommand::Flush(Some(s)), Err) {
            Ok(sig) => sig.wait(),
            Err(err) => err,
        }
    }

    /// Returns a zero-dependency, runtime-agnostic `Future` resolving once all prior commands flush durably.
    pub fn flush_async(&self) -> CompletionFuture<Result<(), &'static str>> {
        match self.enqueue_signal(|s| PartitionCommand::Flush(Some(s)), Err) {
            Ok(sig) => CompletionFuture::pending(sig),
            Err(err) => CompletionFuture::ready(err),
        }
    }

    /// Enqueues `cmd` and returns a runtime-agnostic `Future` resolving once it is durable and visible.
    pub fn commit_async(&self, cmd: WriteCommand) -> CompletionFuture<Result<(), &'static str>> {
        if let Err(err) = self.send(cmd) {
            return CompletionFuture::ready(Err(err));
        }
        self.flush_async()
    }

    /// Enqueues partition compaction and returns a `Future` resolving to the surviving live entity count.
    pub fn compact_async(&self) -> CompletionFuture<Result<usize, String>> {
        match self.enqueue_signal(|s| PartitionCommand::Compact(Some(s)), |e| Err(String::from(e))) {
            Ok(sig) => CompletionFuture::pending(sig),
            Err(err) => CompletionFuture::ready(err),
        }
    }
}

/// Multi-partition concurrent database engine (`Postgres`-style unified worker-per-partition routing).
pub struct CdDBDispatcher<const BLOOM_WORDS: usize = 1024, const MAX_THREADS: usize = 64> {
    base_path: String,
    fs: Arc<dyn FileSystem>,
    partitions: AHashMap<String, PartitionRuntime<BLOOM_WORDS, MAX_THREADS>>,
    next_partition_id: u32,
    #[cfg(feature = "dualcache-ff")]
    cold_cache: Arc<ColdCache<MAX_THREADS>>,
    #[cfg(feature = "dualcache-ff")]
    cache_daemon_enabled: bool,
}

impl<const BLOOM_WORDS: usize, const MAX_THREADS: usize>
    CdDBDispatcher<BLOOM_WORDS, MAX_THREADS>
{
    /// Creates a new dispatcher backed by real OS files (`StdFs`).
    pub fn new_std(base_path: &str, cache_config: CacheConfig) -> Self {
        Self::new_with_fs(base_path, Arc::new(StdFs), cache_config)
    }

    /// Creates a new dispatcher backed by `MemoryFs` (ideal for fast tests & Miri).
    pub fn new_memory(base_path: &str, cache_config: CacheConfig) -> Self {
        Self::new_with_fs(base_path, Arc::new(MemoryFs::new()), cache_config)
    }

    pub fn new_with_fs(
        base_path: &str,
        fs: Arc<dyn FileSystem>,
        cache_config: CacheConfig,
    ) -> Self {
        let _ = fs.create_dir_all(base_path);
        #[cfg(not(feature = "dualcache-ff"))]
        let _ = cache_config;
        Self {
            base_path: String::from(base_path),
            fs,
            partitions: new_ahash_map(),
            next_partition_id: 1,
            #[cfg(feature = "dualcache-ff")]
            cold_cache: Arc::new(ColdCache::new(cache_config)),
            #[cfg(feature = "dualcache-ff")]
            cache_daemon_enabled: cache_config.daemon_mode,
        }
    }

    #[cfg(feature = "dualcache-ff")]
    pub fn cold_cache(&self) -> &ColdCache<MAX_THREADS> {
        &self.cold_cache
    }

    /// Exact count of active background OS threads owned by this dispatcher (`P` partitions + optional cache daemon).
    pub fn background_thread_count(&self) -> usize {
        #[cfg(feature = "dualcache-ff")]
        let cache_threads = usize::from(self.cache_daemon_enabled);
        #[cfg(not(feature = "dualcache-ff"))]
        let cache_threads = 0usize;
        self.partitions.len() + cache_threads
    }

    /// Registers a named partition with [`WalMode::Sync`] durability and spawns its unified worker thread.
    pub fn register_partition(&mut self, name: &str) -> Result<PartitionWriter, String> {
        self.register_partition_with_wal(name, WalMode::Sync)
    }

    /// Registers a named partition with explicit [`WalMode`]. Both WAL group-commit batching and
    /// `DualCacheFF` cooperative reclamation run on the single partition worker thread (`0` extra WAL/cache threads).
    pub fn register_partition_with_wal(
        &mut self,
        name: &str,
        wal_mode: WalMode,
    ) -> Result<PartitionWriter, String> {
        if let Some(existing) = self.partitions.get(name) {
            return Ok(PartitionWriter {
                queue: Arc::clone(&existing.queue),
                closed: Arc::clone(&existing.closed),
                worker_exited: Arc::clone(&existing.worker_exited),
                worker_thread: existing.worker_thread.clone(),
            });
        }

        let part_dir = format!("{}/{}", self.base_path.trim_end_matches('/'), name);
        self.fs.create_dir_all(&part_dir)?;
        let wal_path = format!("{part_dir}/wal.log");
        let (wal, group_interval): (Arc<dyn WalProvider>, Option<core::time::Duration>) =
            match wal_mode {
                WalMode::Noop => (Arc::new(NoopWal), None),
                WalMode::AsyncGroupCommit(interval) if self.fs.is_std() => (
                    Arc::new(StdWal::new_buffered(wal_path, self.fs.clone())?),
                    Some(interval),
                ),
                WalMode::Sync if self.fs.is_std() => (
                    Arc::new(StdWal::new(wal_path, self.fs.clone(), WalMode::Sync)?),
                    None,
                ),
                _ => (Arc::new(MemoryWal::new(wal_path, self.fs.clone())), None),
            };

        let storage = Arc::new(Storage::open(part_dir, self.fs.clone())?);
        let table = Arc::new(TableEngine::new());
        recover_into_table(&storage, &*wal, &table)?;

        let partition_id = self.next_partition_id;
        self.next_partition_id += 1;

        let queue: Arc<BoundedQueue<PartitionCommand, PARTITION_QUEUE_CAP>> =
            Arc::from(BoundedQueue::<PartitionCommand, PARTITION_QUEUE_CAP>::new_boxed());
        let closed = Arc::new(AtomicBool::new(false));
        let worker_exited = Arc::new(AtomicBool::new(false));
        let q_bg = Arc::clone(&queue);
        let worker_exited_bg = Arc::clone(&worker_exited);
        let table_bg = Arc::clone(&table);
        let storage_bg = Arc::clone(&storage);
        #[cfg(feature = "dualcache-ff")]
        let cache_bg = Arc::clone(&self.cold_cache);
        #[cfg(feature = "dualcache-ff")]
        let cooperative_cache = !self.cache_daemon_enabled;

        let jh = thread::spawn(move || {
            let mut batch_cmds: Vec<WriteCommand> = Vec::with_capacity(256);
            let mut dirty_wal = false;
            let mut last_sync = Instant::now();

            loop {
                let mut saw_shutdown = false;
                let mut saw_compact = false;
                let mut compact_signals: Vec<Arc<CompletionSignal<Result<usize, String>>>> =
                    Vec::new();
                let mut flush_signals: Vec<Arc<CompletionSignal<Result<(), &'static str>>>> =
                    Vec::new();

                while batch_cmds.len() < 1024 {
                    match q_bg.pop() {
                        Some(PartitionCommand::Write(w)) => batch_cmds.push(w),
                        Some(PartitionCommand::Compact(opt_sig)) => {
                            saw_compact = true;
                            if let Some(sig) = opt_sig {
                                compact_signals.push(sig);
                            }
                        }
                        Some(PartitionCommand::Flush(Some(sig))) => flush_signals.push(sig),
                        Some(PartitionCommand::Flush(None)) => {}
                        Some(PartitionCommand::Shutdown) => {
                            saw_shutdown = true;
                            break;
                        }
                        None => break,
                    }
                }

                let had_work = !batch_cmds.is_empty()
                    || saw_compact
                    || !compact_signals.is_empty()
                    || !flush_signals.is_empty();

                if !batch_cmds.is_empty() {
                    let refs: Vec<&WriteCommand> = batch_cmds.iter().collect();
                    let _ = wal.append_batch(&refs);
                    let (upserts, deletes) = collect_storage_ops(&batch_cmds);
                    let _ = storage_bg.append_ops(&upserts, &deletes);
                    let _ = table_bg.apply_batch(&batch_cmds);
                    batch_cmds.clear();
                    if let Some(interval) = group_interval {
                        if last_sync.elapsed() >= interval {
                            let _ = wal.sync();
                            dirty_wal = false;
                            last_sync = Instant::now();
                        } else {
                            dirty_wal = true;
                        }
                    }
                    #[cfg(feature = "dualcache-ff")]
                    if cooperative_cache {
                        let _ = cache_bg.reclaim_step(256);
                    }
                }

                if saw_compact {
                    let compact_res = match wal.sync() {
                        Ok(()) => {
                            dirty_wal = false;
                            last_sync = Instant::now();
                            let res = storage_bg.compact();
                            if res.is_ok() {
                                let _ = wal.truncate();
                            }
                            res
                        }
                        Err(e) => Err(e),
                    };
                    for sig in compact_signals {
                        sig.complete(compact_res.clone());
                    }
                }

                if !flush_signals.is_empty() || (saw_shutdown && dirty_wal) {
                    let sync_res = wal.sync();
                    let flush_status = match sync_res {
                        Ok(()) => {
                            dirty_wal = false;
                            last_sync = Instant::now();
                            Ok(())
                        }
                        Err(_) => Err("WAL sync failed"),
                    };
                    for sig in flush_signals {
                        sig.complete(flush_status);
                    }
                }

                if saw_shutdown {
                    worker_exited_bg.store(true, Ordering::SeqCst);
                    fence(Ordering::SeqCst);
                    while let Some(cmd) = q_bg.pop() {
                        match cmd {
                            PartitionCommand::Flush(Some(sig)) => {
                                sig.complete(Err("Partition worker shut down"));
                            }
                            PartitionCommand::Compact(Some(sig)) => {
                                sig.complete(Err(String::from("Partition worker shut down")));
                            }
                            _ => {}
                        }
                    }
                    break;
                }

                if had_work {
                    continue;
                }

                if dirty_wal && let Some(interval) = group_interval {
                    let elapsed = last_sync.elapsed();
                    if elapsed >= interval {
                        let _ = wal.sync();
                        dirty_wal = false;
                        last_sync = Instant::now();
                    } else if cfg!(miri) {
                        thread::yield_now();
                    } else {
                        thread::park_timeout(interval - elapsed);
                    }
                } else {
                    thread::park();
                }
            }
        });
        let worker_thread = jh.thread().clone();

        let writer = PartitionWriter {
            queue: Arc::clone(&queue),
            closed: Arc::clone(&closed),
            worker_exited: Arc::clone(&worker_exited),
            worker_thread: worker_thread.clone(),
        };
        self.partitions.insert(
            String::from(name),
            PartitionRuntime {
                name: String::from(name),
                partition_id,
                table,
                storage,
                queue,
                closed,
                worker_exited,
                worker_thread,
                thread: Some(jh),
            },
        );
        Ok(writer)
    }

    /// Executes a batch of [`QueryNode`]s against `partition` under a single QSBR read pin.
    pub fn execute_batch(
        &self,
        partition: &str,
        nodes: &[QueryNode<'_>],
        cb: impl FnMut(QueryResult<'_>),
    ) {
        let Some(rt) = self.partitions.get(partition) else {
            return;
        };
        if let Some(mut part) = rt.table.collector().domain().register() {
            let mut sess = QuerySession::new(&mut part, &rt.table);
            sess.execute_batch(nodes, cb);
        }
    }

    /// Parses and executes a `cdDB` text query string against `partition` under a single QSBR pin.
    pub fn query(
        &self,
        partition: &str,
        dsl: &str,
        cb: impl FnMut(QueryResult<'_>),
    ) -> Result<(), QueryParseError> {
        let nodes = parse_query(dsl)?;
        self.execute_batch(partition, &nodes, cb);
        Ok(())
    }

    /// Returns a shared handle to a partition's [`TableEngine`] for zero-overhead multi-thread reader loops.
    pub fn partition_table(
        &self,
        partition: &str,
    ) -> Option<Arc<TableEngine<BLOOM_WORDS, MAX_THREADS>>> {
        self.partitions.get(partition).map(|rt| Arc::clone(&rt.table))
    }

    /// Evicts an entity from RAM in `partition`, keeping it on disk (`entities.bin`).
    pub fn evict_cold(&self, partition: &str, entity_id: usize) -> Result<bool, String> {
        let Some(rt) = self.partitions.get(partition) else {
            return Err(format!("partition not found: {partition}"));
        };
        rt.table.evict_from_memory(entity_id).map_err(String::from)
    }

    /// Reads an entity with `DualCacheFF` zero-copy `Arc<EntityData>` cold promotion across partitions.
    #[cfg(feature = "dualcache-ff")]
    pub fn get_entity_tiered(
        &self,
        partition: &str,
        entity_id: usize,
        cache_handle: &ColdCacheHandle<MAX_THREADS>,
    ) -> Option<Arc<EntityData>> {
        let rt = self.partitions.get(partition)?;
        if let Some(e) = rt.table.snapshot_entity(entity_id) {
            return Some(Arc::new(e));
        }
        if let Some(cached) = self.cold_cache.get(rt.partition_id, entity_id, cache_handle) {
            return Some(cached);
        }
        let disk = Arc::new(rt.storage.read_entity(entity_id)?);
        self.cold_cache
            .insert(rt.partition_id, Arc::clone(&disk), cache_handle);
        Some(disk)
    }

    /// Returns per-partition entity counts, active background threads, and `DualCacheFF` metrics.
    pub fn metrics(&self) -> DbMetrics {
        let partitions = self
            .partitions
            .values()
            .map(|rt| PartitionMetrics {
                name: rt.name.clone(),
                partition_id: rt.partition_id,
                live_entities: rt.table.live_entities(),
                disk_entities: rt.storage.live_count(),
            })
            .collect();

        #[cfg(feature = "dualcache-ff")]
        let (cache_hits, cache_misses) = {
            let s = self.cold_cache.stats();
            (s.total_hits(), s.misses)
        };
        #[cfg(not(feature = "dualcache-ff"))]
        let (cache_hits, cache_misses) = (0, 0);

        DbMetrics {
            partitions,
            cache_hits,
            cache_misses,
            background_threads: self.background_thread_count(),
        }
    }
}

impl<const BLOOM_WORDS: usize, const MAX_THREADS: usize> Drop
    for CdDBDispatcher<BLOOM_WORDS, MAX_THREADS>
{
    fn drop(&mut self) {
        for rt in self.partitions.values_mut() {
            rt.closed.store(true, Ordering::Release);
            let mut backoff = Backoff::new();
            while rt.queue.push(PartitionCommand::Shutdown).is_err() {
                if cfg!(miri) {
                    thread::yield_now();
                } else {
                    backoff.snooze();
                    thread::yield_now();
                }
            }
            rt.worker_thread.unpark();
        }
        for rt in self.partitions.values_mut() {
            if let Some(jh) = rt.thread.take() {
                let _ = jh.join();
            }
        }
    }
}

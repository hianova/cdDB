# cdDB v5

**Hardware-affinity DOD columnar + WAL tiered storage engine built strictly with `#![forbid(unsafe_code)]` atop [`no_std_tool`](../no_std_tool) (ARM64 NEON + x86_64 AVX2) and [`DualCache-FF`](../DualCache-FF).**

`cdDB` unifies three deployment modes behind a single zero-unsafe Rust core:

1. **Bare-metal `#![no_std]` + `alloc` (`wasm32` / embedded kernels)**:
   - Paged contiguous [`ColumnData`] (`4,096` rows/page = `16 KB` L1/L2 friendly, O(page) CoW + 64-bit validity bitmaps), sharded [`ShardedEntityIndex`] (`256` `Arc`-wrapped directory shards) + paged [`PagedRowToEntity`] (`O(1/shards)`/`O(page)` CoW inserts, zero snapshot-swap on in-place updates), [`DictColumn`] dictionary-compressed string columns, wait-free [`TableEngine`] (`RcuCell` + `QsbrCollector`), single-pin [`QuerySession`] batch execution with hoisted column handles over generalized `CmpOp` (`>`, `>=`, `<`, `<=`, `==`) & valid-masked `AggregateOp` (`count_valid_u32`, `sum_valid_u32`, `min_valid_u32`, `max_valid_u32`) ARM64 NEON & x86_64 AVX2 SIMD kernels, Slice-by-8 IEEE 802.3 CRC32 `CDCS` [`ColumnarSnapshotWriter`]/[`ColumnarSnapshotReader`] selective byte-range projection, IEEE 802.3 CRC32 WAL frames, and [`MemoryFs`].
   - Minimalist zero-dep Schema & Query syntax: declarative [`cddb_table!`] macro, zero-allocation [`cddb_query!`] batch macro, and zero-copy [`parse_query`] text DSL.
2. **SQLite-style Embedded File Engine (`EmbeddedDb`)**:
   - Synchronous durable `open(path, wal_mode)` with CRC32-verified `wal.log` + `entities.bin` crash recovery (including WAL storage backfill for consistent `evict_cold`), zero-clone `collect_storage_op_refs` + `append_op_refs`, persistent `BufWriter` + lock-free Unix `pread` cold reads, atomic rename compaction, reusable thread-local [`ReadHandle`] (zero per-call QSBR registration), and zero-copy `Arc<EntityData>` / zero-clone [`get_entity_tiered_with`] `DualCacheFF` tiering (`daemon_mode = false` default):
     - **TTL Hot Entity Tier ([`TtlEntityCache`])**: `insert_entity_with_ttl`, `get_entity_ttl`, `sweep_expired_entities` backed by a 2-level hierarchical timer wheel (`0` idle wakeups/sec, `next_deadline_tick() == None` when empty).
     - **Lock-Free RCU Compressed Warm Column Tier ([`CompressedWarmStore`])**: `RcuCell`-backed zero-allocation `&str` lookup with reusable [`WarmReadHandle`], `compress_u32_column_to_warm` (`BitPackedU64Page` Frame-of-Reference with O(1) random lookup `get_warm_u32_at`), bit-exact `LosslessFloatPage` (`store_f64_column` / `decode_f64_column` preserving `-0.0`, subnormals, `±Inf`, and exact `NaN` payloads), and `warm_store_stats()`.
3. **Postgres-style Multi-Partition Engine (`CdDBDispatcher`)**:
   - Named partitions backed by dedicated event-driven writer threads (`thread::park`/`unpark`) over lock-free `BoundedQueue` channels with group-commit batching (`StdWal::new_buffered` coalescing writes until group-commit flush/sync boundaries), wait-free concurrent batch reads under a single QSBR pin, zero-dependency runtime-agnostic `core::future::Future` write/flush/compact APIs (`commit_async`, `flush_async`, `compact_async`), shared `DualCacheFF` hot cache, and strict RAII `.join()` shutdown.

## Safety & Verification Boundary

- **`#![no_std]` & `#![forbid(unsafe_code)]`** across the entire `cd_db` crate, tests, and examples.
- Zero `tokio`, `futures`, or runtime crate bloat: async completion uses [`CompletionSignal`] + [`CompletionFuture`] (`core::future::Future` + `core::task::Waker`), working identically on `tokio`, `smol`, `embassy`, `wasm32`, or custom wakers. Reads stay strictly synchronous & wait-free so `QsbrGuard` is never held across `.await`.
- All unsafe concurrency (`RcuCell`, `QsbrCollector`, `BoundedQueue`), multi-arch SIMD predicates (ARM64 NEON + x86_64 AVX2 `count_cmp_u32`, `sum_cmp_u32`, `filter_cmp_u32`, `count_valid_u32`, `sum_valid_u32`, `min_valid_u32`, `max_valid_u32`), and cache-line padding (`128B` on Apple Silicon / `64B` on x86_64) live exclusively inside `no_std_tool`.
- Verified across `--all-features` (**21/21** tests pass: `1` unit test in `src/lib.rs`, `11` in `core_and_concurrency`, `4` in `durability_and_recovery`, `5` in `v4_tiering_and_ttl`), `--no-default-features --features std` (**15/15** pass), `--test v4_tiering_and_ttl --no-default-features --features dualcache-ff` (**3/3** pass), `--no-default-features`, `clippy --all-targets --all-features -- -D warnings` (0 warnings), `x86_64-apple-darwin`, and `wasm32-unknown-unknown`.
- **Miri & Static Audits**:
  - `cargo +nightly miri test --all-features --test core_and_concurrency --test v4_tiering_and_ttl`: **`16/16` passed** (`11/11` + `5/5`, 0 UB, 0 leaks, 0 data races).
  - `Auditor v2.0.0` (`auditor scan --bugs --strict`): **`PROVED=3 VIOLATION=0`**.
  - `INFO` cross-repo structural audit (`no_std_tool` × `DualCache-FF` × `cdDB`): `0` multi-repo logic clone clusters.

## Apple Silicon M1 Benchmark (`examples/cddb_bench.rs`, `--release`)

| Benchmark | Baseline | `cdDB` v5 (`#![forbid(unsafe_code)]`) | Notes |
|---|---:|---:|---|
| **DOD Paged NEON Scan (4M `u32`, 2 passes)** | Scalar `4.896 ms` | **NEON `1.850 ms` (`17.30 GB/s`)** | **2.65x** speedup (`filter_gt`: `8.869 ms`, no 16 MB zero-fill) |
| **4M `u32` Aggregates (`87.5%` valid, NEON masked)** | v4 scalar `~4.04 ms` | **`Count` `0.0104 ms` / `Sum` `0.446 ms` / `Min` `0.454 ms` / `Max` `0.475 ms`** | **~388x** `Count` (`count_valid_u32`) & **~8.9x** `Sum`/`Min`/`Max` |
| **100K-Row `TableEngine` CoW Directory Scaling** | v4 O(N) clone `~200 us` | **In-place `0.95 us/commit` \| New row `5.88 us/commit`** | `256`-shard `Arc` index + paged `row_to_entity` |
| **1M-Row Paged CoW Update (`245` pages)** | Full-column clone | **`1.28 us/update`** | **`244/245` pages shared via `Arc` CoW** |
| **Wait-Free Batch Query (1T, 64/pin)** | `RwLock<HashMap>` `70.05 M QPS` | **`92.98 M QPS`** | **1.33x** faster (hoisted `TableSnapshot` & `ColumnData`) |
| **Wait-Free Batch Query (4T, 64/pin)** | `RwLock<HashMap>` `10.42 M QPS` | **`227.63 M QPS`** | **21.84x** faster (scales cleanly) |
| **Wait-Free Batch Query (8T, 64/pin)** | `RwLock<HashMap>` `4.23 M QPS` | **`293.63 M QPS`** | **69.46x** faster |
| **Embedded WAL Throughput** | `Sync` `287 ops/s` | **`AsyncGroupCommit` `81,965 ops/s`** | **285.8x** (Slice-by-8 CRC32 + zero-clone storage refs) |
| **Cold Disk (`pread`) vs `DualCacheFF` v6 `get_with`** | `entities.bin` `575.6 ns/op` | **Promoted `19.7 ns/op` (`get_with` `18.1 ns/op`)** | **31.9x** faster (`0` `Arc::clone` on `get_entity_tiered_with`) |
| **4-Partition Cluster (`AsyncGroupCommit`)** | Dual-Daemon (`5` threads) `48.26 M` / `1.93M` | **Unified (`4` threads) `52.48 M` / `2.10M`** | **P50 `443 us`**, **`0` idle wakeups/sec** |
| **Zero-Dep Async Future (`commit_async`)** | — | **`56,876 commits/s`** | **P50 `15 us`**, **P99 `47 us` (`0` `tokio` deps)** |
| **1.5M-Row `CDCS` Snapshot + NEON (`<=`, `==`)** | v4 `115.2 ms` / `104.5 ms` | **save `21.3 ms` / proj_load `10.3 ms`** | **5.41x** save / **10.15x** load (Slice-by-8 CRC32 + `as_chunks`); NEON `<=` `0.096 ms` (`62.40 GB/s`) |
| **v5 TTL Cache (`TtlEntityCache`, 4T + Sweep)** | — | **4T `get_live` `23.97 M ops/s`** | **`sweep(2048)` `170.1 us` (`next_deadline = None` idle)** |
| **v5 RCU Compressed Warm Tier (`CompressedWarmStore`)** | Raw `u32` / IEEE `f64` | **`BitPackedU64Page` `4.57x` over `u32` (`8.7 ns` 1T, `244.80 M ops/s` 4T RCU)** | **`LosslessF64` `3.75x` (`2.74 ms` decode)** |

## Quick Start

### Embedded SQLite-style (`EmbeddedDb`)

```rust
use cd_db::{EmbeddedDb, QueryNode, WalMode, entity_with_int};

let db = EmbeddedDb::<64>::open("./my_db", WalMode::Sync).unwrap();
db.insert_entity(entity_with_int(1, "score", 420)).unwrap();

db.execute_batch(&[QueryNode::CountGt { attr: "score", threshold: 100 }], |res| {
    println!("matches: {:?}", res);
});
let _ = db.compact().unwrap();
```

### Multi-Partition Postgres-style (`CdDBDispatcher`, Sync & Zero-Dep Async)

```rust
use cd_db::{CacheConfig, CdDBDispatcher, QueryNode, WriteCommand, entity_with_int};

let mut db = CdDBDispatcher::<64>::new_std("./cluster_data", CacheConfig::default());
let users = db.register_partition("users").unwrap();

// Sync path:
users.send(WriteCommand::Insert(entity_with_int(1, "xp", 99))).unwrap();
users.flush().unwrap();

// Zero-dep async path (works on any executor via core::future::Future + Waker):
// users.commit_async(WriteCommand::Insert(entity_with_int(2, "xp", 150))).await.unwrap();
// let live_rows = users.compact_async().await.unwrap();

// Wait-free sync read (never holds QsbrGuard across .await):
db.execute_batch("users", &[QueryNode::Get { entity_id: 1, attr: "xp" }], |res| {
    assert_eq!(res.as_int(), Some(99));
});
```

### Schema & Query Syntax (`cddb_table!`, `cddb_query!`, `parse_query`) + Columnar Projection

```rust
use cd_db::{cddb_table, cddb_query, CmpOp, ColumnarSnapshotReader, ColumnarSnapshotWriter, StdFs};

cddb_table! {
    struct WorkEvent { event_ts: u32, title: String }
}

let q = cddb_query![
    get 1 => "title",
    count "event_ts" <= 20260501,
    filter "event_ts" >= 20250101,
    agg "event_ts" => min,
];
db.execute_batch(&q, |res| { /* ... */ });
db.query("GET 1.title; COUNT event_ts <= 20260501", |res| { /* ... */ }).unwrap();

// Selective single-column byte-range load without scanning unrelated columns:
let ts_col = ColumnarSnapshotReader::load_u32_column(&StdFs, "./radar.cdcs", "event_ts").unwrap();
let cut_hits = ts_col.count_cmp(CmpOp::Le, 20260501);
```

## Verification Gates

```sh
cargo check --no-default-features
cargo check --target x86_64-apple-darwin --all-features
cargo check --target wasm32-unknown-unknown --no-default-features
cargo check --target wasm32-unknown-unknown --no-default-features --features dualcache-ff
cargo test --test v4_tiering_and_ttl --no-default-features --features dualcache-ff
cargo test --no-default-features --features std
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo +nightly miri test --all-features --test core_and_concurrency --test v4_tiering_and_ttl
cargo run --release --example cddb_bench --all-features
```

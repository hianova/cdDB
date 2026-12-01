# cdDB v4

**Hardware-affinity DOD columnar + WAL tiered storage engine built strictly with `#![forbid(unsafe_code)]` atop [`no_std_tool`](../no_std_tool) (ARM64 NEON + x86_64 AVX2) and [`DualCache-FF`](../DualCache-FF) v5.0.0.**

`cdDB` unifies three deployment modes behind a single zero-unsafe Rust core:

1. **Bare-metal `#![no_std]` + `alloc` (`wasm32` / embedded kernels)**:
   - Paged contiguous [`ColumnData`] (`4,096` rows/page = `16 KB` L1/L2 friendly, O(page) CoW + 64-bit validity bitmaps), [`DictColumn`] dictionary-compressed string columns, wait-free [`TableEngine`] (`RcuCell` + `QsbrCollector`), single-pin [`QuerySession`] batch execution over generalized `CmpOp` (`>`, `>=`, `<`, `<=`, `==`) ARM64 NEON & x86_64 AVX2 SIMD predicates (`no_std_tool::active_simd_backend()`), CRC32-verified `CDCS` [`ColumnarSnapshotWriter`]/[`ColumnarSnapshotReader`] selective byte-range projection, IEEE 802.3 CRC32 WAL frames, and [`MemoryFs`].
   - Minimalist zero-dep Schema & Query syntax: declarative [`cddb_table!`] macro, zero-allocation [`cddb_query!`] batch macro, and zero-copy [`parse_query`] text DSL.
2. **SQLite-style Embedded File Engine (`EmbeddedDb`)**:
   - Synchronous durable `open(path, wal_mode)` with CRC32-verified `wal.log` + `entities.bin` crash recovery (including WAL storage backfill for consistent `evict_cold`), persistent `BufWriter` + lock-free Unix `pread` cold reads, atomic rename compaction, and zero-copy `Arc<EntityData>` `DualCacheFF` v5 tiering (`daemon_mode = false` default):
     - **TTL Hot Entity Tier ([`TtlEntityCache`])**: `insert_entity_with_ttl`, `get_entity_ttl`, `sweep_expired_entities` backed by a 2-level hierarchical timer wheel (`0` idle wakeups/sec, `next_deadline_tick() == None` when empty).
     - **Compressed Warm Column Tier ([`CompressedWarmStore`])**: `compress_u32_column_to_warm` (`BitPackedU64Page` Frame-of-Reference with O(1) random lookup `get_warm_u32_at`), bit-exact `LosslessFloatPage` (`store_f64_column` / `decode_f64_column` preserving `-0.0`, subnormals, `±Inf`, and exact `NaN` payloads), and `warm_store_stats()`.
3. **Postgres-style Multi-Partition Engine (`CdDBDispatcher`)**:
   - Named partitions backed by dedicated event-driven writer threads (`thread::park`/`unpark`) over lock-free `BoundedQueue` channels with group-commit batching, wait-free concurrent batch reads under a single QSBR pin, zero-dependency runtime-agnostic `core::future::Future` write/flush/compact APIs (`commit_async`, `flush_async`, `compact_async`), shared `DualCacheFF` hot cache, and strict RAII `.join()` shutdown.

## Safety & Verification Boundary

- **`#![no_std]` & `#![forbid(unsafe_code)]`** across the entire `cd_db` crate, tests, and examples.
- Zero `tokio`, `futures`, or runtime crate bloat: async completion uses [`CompletionSignal`] + [`CompletionFuture`] (`core::future::Future` + `core::task::Waker`), working identically on `tokio`, `smol`, `embassy`, `wasm32`, or custom wakers. Reads stay strictly synchronous & wait-free so `QsbrGuard` is never held across `.await`.
- All unsafe concurrency (`RcuCell`, `QsbrCollector`, `BoundedQueue`), multi-arch SIMD predicates (ARM64 NEON + x86_64 AVX2 `count_cmp_u32`, `sum_cmp_u32`, `filter_cmp_u32` across `>`, `>=`, `<`, `<=`, `==`), and cache-line padding (`128B` on Apple Silicon / `64B` on x86_64) live exclusively inside `no_std_tool`.
- Verified across `--all-features` (**18/18** tests pass across `core_and_concurrency`, `durability_and_recovery`, `v4_tiering_and_ttl`), `--no-default-features --features std` (**13/13** pass), `no_std + alloc + dualcache-ff`, `clippy -D warnings`, `x86_64-apple-darwin`, and `wasm32-unknown-unknown`.
- **Miri & Static Audits**:
  - `cargo +nightly miri test --all-features --test core_and_concurrency --test v4_tiering_and_ttl`: **`14/14` passed** (0 UB, 0 leaks, 0 data races).
  - `Auditor v2.0.0` (`auditor scan --bugs --strict`): **`PROVED=2 VIOLATION=0`**.

## Apple Silicon M1 Benchmark (`examples/cddb_bench.rs`, `--release`)

| Benchmark | Baseline | `cdDB` v4 (`#![forbid(unsafe_code)]`) | Notes |
|---|---:|---:|---|
| **DOD Paged NEON Scan (4M `u32`, 2 passes)** | Scalar `4.898 ms` | **NEON `1.821 ms` (`17.57 GB/s`)** | **2.69x** speedup (`filter_gt`: `8.816 ms`) |
| **1M-Row Paged CoW Update (`245` pages)** | Full-column clone | **`1.24 us/update`** | **`244/245` pages shared via `Arc` CoW** |
| **Wait-Free Batch Query (1T, 64/pin)** | `RwLock<HashMap>` `70.57 M QPS` | **`64.40 M QPS`** | **0.91x** (single hash, no Bloom overhead) |
| **Wait-Free Batch Query (4T, 64/pin)** | `RwLock<HashMap>` `14.53 M QPS` | **`181.99 M QPS`** | **12.53x** faster (scales linearly) |
| **Embedded WAL Throughput** | `Sync` `282 ops/s` | **`AsyncGroupCommit` `41,253 ops/s`** | **146.3x** (`BufWriter` + persistent handle) |
| **Cold Disk (`pread`) vs `DualCacheFF` `Arc`** | `entities.bin` `842.2 ns/op` | **Promoted `DualCacheFF` `13.5 ns/op`** | **62.2x** faster |
| **4-Partition Cluster (`AsyncGroupCommit`)** | Dual-Daemon (`5` threads) `53.12 M` / `2.12M` | **Unified (`4` threads) `54.27 M` / `2.17M`** | **P50 `301 us`**, **`0` idle wakeups/sec** |
| **Zero-Dep Async Future (`commit_async`)** | — | **`66,636 commits/s`** | **P50 `14 us`**, **P99 `25 us` (`0` `tokio` deps)** |
| **1.5M-Row `CDCS` Snapshot + NEON (`<=`, `==`)** | — | **save `115.2 ms` / load `104.5 ms`** | **NEON `<=` `0.084 ms` (`71.77 GB/s`)**, **Dict `==` `0.079 ms`** |
| **v4 TTL Cache (`TtlEntityCache`, 4T + Sweep)** | — | **4T `get_live` `60.16 M ops/s`** | **`sweep(2048)` `106.7 us` (`next_deadline = None` idle)** |
| **v4 Compressed Warm Tier (`CompressedWarmStore`)** | Raw `u32` / IEEE `f64` | **`BitPackedU64Page` `4.57x` over `u32`** | **O(1) `get_warm_u32_at` `27.9 ns`**, **`LosslessF64` `3.75x` (`2.55 ms` decode)** |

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

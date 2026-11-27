# cdDB v3

**Hardware-affinity DOD columnar + WAL tiered storage engine built strictly with `#![forbid(unsafe_code)]` atop [`no_std_tool`](../no_std_tool) and [`DualCache-FF`](../DualCache-FF) v3.**

`cdDB` unifies three deployment modes behind a single zero-unsafe Rust core:

1. **Bare-metal `#![no_std]` + `alloc` (`wasm32` / embedded kernels)**:
   - Contiguous [`ColumnData`] + packed 64-bit validity bitmaps, wait-free [`TableEngine`] (`RcuCell` + `QsbrCollector`), single-pin [`QuerySession`] batch execution, IEEE 802.3 CRC32 binary WAL frames, and [`MemoryFs`].
2. **SQLite-style Embedded File Engine (`EmbeddedDb`)**:
   - Synchronous durable `open(path, wal_mode)` with CRC32-verified `wal.log` + `entities.bin` crash recovery, tombstone compaction, atomic rename checkpointing, and `DualCacheFF` v3 cold-to-hot tiering.
3. **Postgres-style Multi-Partition Engine (`CdDBDispatcher`)**:
   - Named partitions backed by dedicated writer threads over lock-free `BoundedQueue` channels with group-commit batching, wait-free concurrent batch reads under a single QSBR pin, shared `DualCacheFF` v3 hot cache, and strict RAII `.join()` shutdown.

## Safety & Verification Boundary

- **`#![no_std]` & `#![forbid(unsafe_code)]`** across the entire `cd_db` crate, tests, and examples.
- All unsafe concurrency (`RcuCell`, `QsbrCollector`, `BoundedQueue`), ARM64 NEON predicates (`count_gt_u32`, `sum_gt_u32`, `filter_gt_u32`), and cache-line padding (`128B` on Apple Silicon / `64B` on x86_64) live exclusively inside `no_std_tool`.
- Miri-verified (`cargo +nightly miri test --all-features --test core_and_concurrency`): 0 UB, 0 leaks, 0 data races.

## Apple Silicon M1 Benchmark (`examples/cddb_bench.rs`, `--release`)

| Benchmark | Baseline | `cdDB` v3 (`#![forbid(unsafe_code)]`) | Notes |
|---|---:|---:|---|
| **DOD Columnar Scan (4M `u32`, 2 passes)** | Scalar `5.585 ms` | **NEON `1.872 ms` (`17.09 GB/s`)** | **2.98x** speedup (`filter_gt`: `8.928 ms`) |
| **Wait-Free Batch Query (1T, 64/pin)** | `RwLock<HashMap>` `66.09 M QPS` | **`61.99 M QPS`** | 0.94x |
| **Wait-Free Batch Query (4T, 64/pin)** | `RwLock<HashMap>` `15.64 M QPS` | **`165.38 M QPS`** | **10.57x** faster (scales linearly) |
| **Embedded WAL Throughput** | `Sync` `252 ops/s` | **`AsyncGroupCommit` `20,725 ops/s`** | **82.4x** group-commit speedup |
| **Cold Disk vs `DualCacheFF` Tiering** | `entities.bin` `13,471.8 ns/op` | **Promoted `DualCacheFF` `59.8 ns/op`** | **225.3x** faster hot access |

## Quick Start

### Embedded SQLite-style (`EmbeddedDb`)

```rust
use cd_db::{EmbeddedDb, QueryNode, WalMode, entity_with_int};

let db = EmbeddedDb::<1024, 64>::open("./my_db", WalMode::Sync).unwrap();
db.insert_entity(entity_with_int(1, "score", 420)).unwrap();

db.execute_batch(&[QueryNode::CountGt { attr: "score", threshold: 100 }], |res| {
    println!("matches: {:?}", res);
});
let _ = db.compact().unwrap();
```

### Multi-Partition Postgres-style (`CdDBDispatcher`)

```rust
use cd_db::{CacheConfig, CdDBDispatcher, QueryNode, WriteCommand, entity_with_int};

let mut db = CdDBDispatcher::<1024, 64>::new_std("./cluster_data", CacheConfig::default());
let users = db.register_partition("users").unwrap();
users.send(WriteCommand::Insert(entity_with_int(1, "xp", 99))).unwrap();
users.flush().unwrap();

db.execute_batch("users", &[QueryNode::Get { entity_id: 1, attr: "xp" }], |res| {
    assert_eq!(res.as_int(), Some(99));
});
```

## Verification Gates

```sh
cargo check --no-default-features
cargo check --target wasm32-unknown-unknown --no-default-features
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo +nightly miri test --all-features --test core_and_concurrency
cargo run --release --example cddb_bench --all-features
```

#![no_std]
#![forbid(unsafe_code)]
//! `cd_db` v5 — Hardware-affinity DOD columnar + WAL tiered storage engine.
//!
//! Built strictly with `#![forbid(unsafe_code)]`, delegating all QSBR reclamation,
//! `RcuCell`, `BoundedQueue`, NEON/AVX2 SIMD scans, and `DualCacheFF` caching
//! cleanly to `no_std_tool` and `dualcache-ff`.

extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

#[cfg(feature = "dualcache-ff")]
pub mod cache;
pub mod core;
pub mod engine;
pub mod io;

#[cfg(feature = "dualcache-ff")]
pub use cache::{
    CacheConfig, ColdCache, ColdCacheHandle, CompressedWarmStore, TtlEntityCache,
    TtlEntityCacheHandle, WarmReadHandle,
};
#[cfg(feature = "dualcache-ff")]
pub use dualcache_ff::ColdTierStats;
#[cfg(not(feature = "dualcache-ff"))]
#[cfg(feature = "std")]
pub use engine::dispatcher::CacheConfig;

pub use no_std_tool::simd::CmpOp;

pub use crate::core::async_signal::{CompletionFuture, CompletionSignal};
pub use crate::core::codec::{crc32_ieee, decode_frames, encode_frame};
pub use crate::core::column::{
    AggregateOp, AggregateOutput, COLUMN_PAGE_ROWS, ColumnArray, ColumnData, ColumnPage,
    TableEngine, TableSnapshot,
};
pub use crate::core::commands::{
    AHashMap, Attributes, ColumnValue, EntityData, PartitionCommand, WriteCommand, new_ahash_map,
    new_ahash_map_with_capacity,
};
pub use crate::core::dict::{DictColumn, StringDict};
pub use crate::core::dsl::{CddbFieldCodec, QueryParseError, parse_query};
pub use crate::core::query::{QueryNode, QueryResult, QuerySession};
#[cfg(feature = "std")]
pub use crate::engine::dispatcher::{CdDBDispatcher, DbMetrics, PartitionMetrics, PartitionWriter};
pub use crate::engine::embedded::{EmbeddedDb, ReadHandle, entity_with_int};
pub use crate::io::columnar_snapshot::{
    ColumnKind, ColumnMeta, ColumnarSnapshotReader, ColumnarSnapshotWriter, write_entities_snapshot,
};
pub use crate::io::platform::{FileSystem, MemoryFs};
#[cfg(feature = "std")]
pub use crate::io::platform::StdFs;
pub use crate::io::storage::Storage;
#[cfg(feature = "std")]
pub use crate::io::wal::StdWal;
pub use crate::io::wal::{MemoryWal, NoopWal, WalMode, WalProvider};

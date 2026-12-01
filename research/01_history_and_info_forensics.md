# 01｜`INFO` Git History 審計與 `cdDB` 結構密度剖析

> 本文基於 [`INFO`](../../INFO/README.md)（`tools/info_history_audit.py`、`tools/info_ecosystem_audit.py`、`build/info eval-bpb`）對 `cdDB` 全歷史 `70` 次 commit 進行時間與空間資訊論體檢。

---

## 1. `INFO` 時間軸歷史審計

執行 `python3 ~/Documents/INFO/tools/info_history_audit.py audit --repo ~/Documents/cdDB`：

| 指標 | 實測數值 | 結構意義 |
| :--- | :--- | :--- |
| **總 Commit 數** | `70` | 歷經 `v0.5 → v1.0.1 (3ed5c9f archive-rust-legacy) → v3 (dbf7433) → v4 (536fbf5)` |
| **`HEAD` 工作樹總大小** | `257,196 B` | 極度精煉的純無 unsafe `#![no_std]` 三模引擎核心 |
| **`.git` 與 Dead Blobs** | `.git = 2,291,712 B`；Reachable `22,373,147 B`；Dead `98.9%` | 遠比多數同級專案乾淨（僅 2.29 MB 歷史封包），`Snapshot Amp = 716.65×` |
| **Transition 純淨度** | `59` 次轉移中 **`59` 次皆為實質結構變更（`0` α-cosmetic 雜訊）** | Mean `raw_ncd = 0.2516`, `alpha_ncd = 0.5321` |
| **高歷史變動檔案** | `src/lib.rs` (`40` rev, `25.9%` 冗餘)、`src/engine/dispatcher.rs` (`22` rev, `40.9%`)、`Cargo.toml` (`35` rev, `84.9%`) | `dispatcher.rs` 是持續併發打磨的核心 |

### History Orphans（歷史被裁撤但高資訊密度檔案 Top 10）

| Rank | Path | Last Commit | Inv Density | Novelty | Score | 考古判讀 |
| ---: | :--- | :--- | ---: | ---: | ---: | :--- |
| 1 | `tool/asm_scan.py` | `80ae0f3e` | `3.45` | `1.000` | **9.2** | `covopt` 時期掃描碎片檔腳本，已成歷史工具 |
| 2 | `update_perf.sh` | `be4d0a58` | `2.00` | `0.846` | **2.6** | 舊基準輸出自動化腳本 |
| 3 | **`src/core/hot_index.rs`** | `3ed5c9fa` | `1.99` | `0.788` | **2.5** | `HotIndexProvider` 抽象（`warmup` / `DualCacheFF` 鍵值零值索引）；v3 後合併並升級為 [`src/cache.rs`](../src/cache.rs)（Zero-Copy `Arc<EntityData>` + `TtlEntityCache` + `CompressedWarmStore`），並在 `536fbf5` 徹底移除 `TableEngine` 過期 Bloom filter |
| 4 | **`src/engine/simple_kv.rs`** | `dbf7433f` | `1.68` | `0.796` | **2.4** | v3 前保留的 `SimpleKvStore` 樣板（`9cb182e` 正確裁剪） |
| 5–10 | `delete_test.rs` / `src/sync/no_std.rs` / `loom_tests.rs` / `benches/*` | `96a83247`–`9fbf7f1c` | `1.49–2.00` | `0.702–0.771` | **2.1–2.3** | 同步原語下沉至 [`no_std_tool`](../../../no_std_tool/src/lib.rs) 前的舊版測項與測試套 |

---

## 2. `./build/info eval-bpb` 核心模組資訊密度分佈

| 模組路徑 | 檔案大小 (`B`) | Compressed `bits_q12` | Equivalent `bpb` | 算法模式命中 (`alg_hits`) | 體檢判斷 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| [`src/core/codec.rs`](../src/core/codec.rs) | `3,272 B` | `36,502,662` | `~2.72 bpb` | `2,285` | 極短檔案（含 `read_u32/u64` 與 **11 行純量 bit-by-bit CRC32**），適合直接擴充安全 `Slice-by-8` 查表 |
| [`src/cache.rs`](../src/cache.rs) | `8,535 B` | `65,158,825` | `~1.86 bpb` | `7,289` | `ColdCache` + `TtlEntityCache` 與 `CompressedWarmStore` 封裝精煉，重點在於移除 `get_u32_at` 的 `String::from` ＋ `SpinMutex` |
| [`src/core/query.rs`](../src/core/query.rs) | `11,930 B` | `57,429,217` | `~1.17 bpb` | `30,569` | **`alg_hits` 比例最高（強結構重複）**——`Get` / `Range` / `FilterGt` / `FilterCmp` / `CountGt` / `CountCmp` / `SumGt` / `SumCmp` 大量重複執行 `snap.int_cols.get(*attr)` |
| [`src/io/wal.rs`](../src/io/wal.rs) | `12,752 B` | `83,597,542` | `~1.60 bpb` | `27,083` | `Sync` 與 `AsyncGroupCommit` 每批次強制 `flush()` 與深拷貝編碼 |
| [`src/io/storage.rs`](../src/io/storage.rs) | `17,971 B` | `128,787,636` | `~1.75 bpb` | `29,920` | `entities.bin` 與 `WAL` 重複序列化整批指令，且每次 `append_ops` 全量 clone `disk_index` |
| [`src/engine/dispatcher.rs`](../src/engine/dispatcher.rs) | `21,434 B` | `146,221,861` | `~1.67 bpb` | `35,472` | 分區工作執行緒事件驅動設計優秀（`park`/`unpark`），但底層受限於上列 `column.rs` / `wal.rs` / `storage.rs` 瓶頸 |
| [`src/core/column.rs`](../src/core/column.rs) | `26,428 B` | `157,838,731` | `~1.46 bpb` | `35,714` | **全倉最大檔案**：`stage_col_update` / `apply_batch` 全表目錄 `clone()`、`filter_cmp_into` 全表零填充，以及 `aggregate()` 純量 `trailing_zeros` 四合一迴圈皆集中於此 |

---

## 3. 結構總結

`cdDB v4` 已經擁有正確的宏觀骨架（**`4,096` 行分頁 `Arc` CoW ＋ RCU 無鎖讀 ＋ 分區事件工作執行緒 ＋ 零依賴 Future**），目前在微觀熱路徑尚有 **`5` 個量級跨越 `6×` 到 `900×` 的可挖潛力點**，由後面 4 份報告逐一實測釘死。

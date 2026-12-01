# 05｜WAL 雙寫放大、NEON 聚合斷層與 `cdDB v5` 實作藍圖

> 本文所有數據來自 [`probes/04_wal_double_write_probe.rs`](./probes/04_wal_double_write_probe.rs)（[`build/04_wal_double_write.json`](./build/04_wal_double_write.json)）與 [`probes/05_simd_agg_and_filter_probe.rs`](./probes/05_simd_agg_and_filter_probe.rs)（[`build/05_simd_agg_and_filter.json`](./build/05_simd_agg_and_filter.json)）。

---

## 1. WAL ＋ `entities.bin` 寫入雙倍放大解剖

檢查 [`EmbeddedDb::apply_batch`](../src/engine/embedded.rs#L129-L138) 與 [`CdDBDispatcher`](../src/engine/dispatcher.rs#L323-L337)：每寫入一批指令會依序執行：
1. `wal.append_batch`（編碼每條 `WriteCommand` ＋ 計算 bit-by-bit CRC32 ＋ [`wal.rs:273`](../src/io/wal.rs#L273) 呼叫 **`BufWriter::flush()`** 觸發 `write(2)` syscall）。
2. `collect_storage_ops(cmds)`（[`storage.rs:16-27`](../src/io/storage.rs#L16-L27) 深拷貝全批 `EntityData` 與內層字串/`AHashMap`）。
3. `storage.append_ops`（重新編碼相同資料成另一批 Frame ＋ 第二次 bit-by-bit CRC32 ＋ [`storage.rs:94`](../src/io/storage.rs#L94) 再次呼叫 **`BufWriter::flush()`**）。

在真實本機 APFS 暫存目錄下實測（對齊緩衝管道，並另附 `batch=256 sync_data` 物理磁碟屏障對照）：

| 批次大小 | 寫入管線模式 | 耗時 (`us/batch`) | 吞吐 (`ops/s`) | 相對 `v4` 加速 |
| :---: | :--- | :---: | :---: | :---: |
| `batch=1` | `v4_double_encode_double_flush` | `7.229 us` | `138,334.5` | `1.00×` |
| `batch=1` | `v5_single_encode_slice8_buffered` | `0.049 us` | `20,548,015.6` | **`148.54×`** |
| **`batch=1`** | **`v5_wal_only_deferred_checkpoint`** | **`0.034 us`** | **`29,197,080.3`** | **`211.06×`** |
| `batch=16` | `v4_double_encode_double_flush` | `10.302 us` | `1,553,071.3` | `1.00×` |
| `batch=16` | `v5_single_encode_slice8_buffered` | `0.445 us` | `35,918,088.8` | `23.13×` |
| **`batch=16`** | **`v5_wal_only_deferred_checkpoint`** | **`0.368 us`** | **`43,473,299.2`** | **`27.99×`** |
| `batch=256` | `v4_double_encode_double_flush` | `89.604 us` | `2,857,023.3` | `1.00×` |
| `batch=256` | `v5_single_encode_slice8_buffered` | `7.026 us` | `36,435,861.1` | `12.75×` |
| **`batch=256`** | **`v5_wal_only_deferred_checkpoint`** | **`5.694 us`** | **`44,956,645.8`** | **`15.74×`** |
| `batch=256` | *(對照：`APFS F_FULLFSYNC` `sync_data` 牆)* | `3,707.114 us` | `69,056.4` | — |

**工程判讀**：
- 在 `AsyncGroupCommit(interval)` 模式下（[`wal.rs:228-242`](../src/io/wal.rs#L228-L242) + [`storage.rs`](../src/io/storage.rs#L87-L96)），兩次強制 `flush()` 與雙重 `bit CRC32 + deep clone` 完全吃光 CPU 與寫入合併優勢；僅移除雙重序列化與無謂 flush，緩衝管線吞吐便能從 `138K–2.86M ops/s` 拉高 **`12.75×–211.06×`**。若再將 `entities.bin` 下沉為背景 checkpoint / compaction，可徹底消滅雙重寫入。

---

## 2. 400 萬列 `Aggregate` 與 `filter_cmp_into` NEON 斷層實測

檢查 [`src/core/column.rs#L374-L425`](../src/core/column.rs#L374-L425) 與 [`column.rs#L288-L308`](../src/core/column.rs#L288-L308)：
- `aggregate(op)` 已經擁有 [`no_std_tool::simd`](../../../no_std_tool/src/simd.rs) 可呼叫，卻**仍使用純量 `trailing_zeros` 且無論傳入何種 `AggregateOp`，每一列都同步計算 `count + sum + min + max`**！
- `filter_cmp_into` 每呼叫一次就先執行 `out.resize(self.len, 0)`（16 MB 預清零），且每頁寫完又回頭二掃加 `base`。

### 2.1 `4,000,000` 列 (`16 MB`) 聚合實測

| 資料有效率 | 聚合運算 | 模式 | 耗時 (`ms`) | 實測頻寬 (`GB/s`) | 相對 `v4` 加速 |
| :---: | :---: | :--- | :---: | :---: | :---: |
| `dense 100%` | `Count` | `v4_scalar_tz_all4` | `4.0429 ms` | `3.96` | `1.00×` |
| **`dense 100%`** | **`Count`** | **`v5_specialized_dense_autovec`** | **`0.0125 ms`** | **`1,280.82`** | **`323.64×`!** |
| `dense 100%` | `Sum` | `v4_scalar_tz_all4` | `4.0734 ms` | `3.93` | `1.00×` |
| **`dense 100%`** | **`Sum`** | **`v5_specialized_dense_autovec`** | **`0.2670 ms`** | **`59.93`** | **`15.26×`!** |
| `dense 100%` | `MinMax` | `v4_scalar_tz_all4` | `4.0413 ms` | `3.96` | `1.00×` |
| **`dense 100%`** | **`MinMax`** | **`v5_specialized_dense_autovec`** | **`0.3492 ms`** | **`45.82`** | **`11.57×`!** |
| `valid 90%` | `Count` | `v4_scalar_tz_all4` | `3.7342 ms` | `4.28` | `1.00×` |
| **`valid 90%`** | **`Count`** | **`v5_specialized_dense_autovec`** | **`0.0125 ms`** | **`1,279.43`** | **`298.61×`!** |
| `valid 90%` | `Sum` | `v4_scalar_tz_all4` | `3.7414 ms` | `4.28` | `1.00×` |
| `valid 90%` | `Sum` | `v5_specialized_dense_autovec` | `2.8859 ms` | `5.54` | **`1.30×` *(退化回純量分支!)*** |
| `valid 90%` | `MinMax` | `v4_scalar_tz_all4` | `3.7292 ms` | `4.29` | `1.00×` |
| `valid 90%` | `MinMax` | `v5_specialized_dense_autovec` | `3.1239 ms` | `5.12` | **`1.19×` *(退化回純量分支!)*** |

**關鍵架構警訊**：`valid 90%` 的 `Sum/MinMax` 若只靠 `if valid_word == u64::MAX` 進向量路徑、否則退回 `trailing_zeros`，只要每 64 列有 1 個 null 就瞬間損失 **`10.8×`** 向量速度！正確解是直接複用並擴充 `no_std_tool::simd` 的 **NEON 遮罩累加／極值核心**（`AggregateOp::Count` 用 `count_ones()`, `Sum` 直接呼叫現成 `sum_cmp_u32(CmpOp::Ge, 0)` 或帶位元遮罩之 NEON `vminq_u32`/`vmaxq_u32`）。

### 2.2 `4,000,000` 列 `filter_gt` 跨越選擇率 (`1% → 90%`)

| 選擇率 (`匹配列數`) | `v4_resize_full_plus_second_pass` (`ms`) | `v5_fused_base_no_zerofill` (`ms`) | 實測加速 |
| :---: | :---: | :---: | :---: |
| **`1%`** (`40,001`) | `4.2883 ms` | **`0.6668 ms`** | **`6.43×`** |
| **`10%`** (`399,967`) | `4.3441 ms` | **`0.9829 ms`** | **`4.42×`** |
| `50%` (`1,999,972`) | `4.7831 ms` | `2.7180 ms` | `1.76×` |
| `90%` (`3,599,999`) | `4.7519 ms` | `4.0678 ms` | `1.17×` |

移除 `out.resize(len, 0)` 預清零與二掃加 `base`，對分析型高選擇過濾（`1%–10%`）立即省下 **`3.36–3.62 ms`**（**`4.4×–6.4×`**）。

---

## 3. `cdDB v5` P0/P1/P2 工程藍圖與硬體 CI 守門員

### 3.1 分期落地順序（嚴格維持 `#![no_std]` ＋ `#![forbid(unsafe_code)]`）

| 優先級 | 優化項目 | 目標檔案 | 實測支撐預期效益 |
| :---: | :--- | :--- | :--- |
| **P0-1** | **Slice-by-8 CRC32（位元全等）＋ `CDCS` `chunks_exact(4)`** | [`src/core/codec.rs`](../src/core/codec.rs), [`column.rs`](../src/core/column.rs), [`columnar_snapshot.rs`](../src/io/columnar_snapshot.rs) | CRC32 吞吐 **`16.2×–24.4×`**（`112.7 → 1,825–3,051 MB/s`）；`1.5M CDCS` **`104.4 → 7.24 ms`**（**`14.4×`**） |
| **P0-2** | **消除「既有列目錄全表 `clone()`」＋ `256`-Shard RCU 目錄 / `disk_index`** | [`src/core/column.rs`](../src/core/column.rs#L676), [`src/io/storage.rs`](../src/io/storage.rs#L377) | `500K` 列單筆更新 **`1,759 → 1.95 us` (`900.7×`)**；新增列 **`575 → 107,490–124,153 commits/s` (`187×–216×`)** |
| **P0-3** | **`QuerySession` 批次欄位提升（`Hoist ColRef`）＋ `EmbeddedDb` 常駐執行緒 `ReadHandle`** | [`src/core/query.rs`](../src/core/query.rs), [`src/engine/embedded.rs`](../src/engine/embedded.rs) | 消滅 8T QSBR 註冊倒退；1T/4T/8T batch 吞吐直接倍增（8T `336 → 612–1,088 M QPS`） |
| **P1-1** | **`CompressedWarmStore` 改採 `RcuCell` + `&str` 借用鍵（移除 `String::from` ＋ `SpinMutex`）** | [`src/cache.rs`](../src/cache.rs#L207-L294) | 4T `get_u32_at` **`14.80 → 119.14 M/s` (`8.05×`)** |
| **P1-2** | **`AggregateOp` 分流特化 ＋ `no_std_tool::simd` 稀疏遮罩 NEON Min/Max ＋ `filter_cmp_into` 免 16MB 預清零** | [`src/core/column.rs`](../src/core/column.rs#L288-L425), [`no_std_tool/src/simd.rs`](../../../no_std_tool/src/simd.rs) | `Count` **`323×`** (`0.0125 ms`)、`Sum` **`15.3×`**、`1% filter` **`6.43×`** |
| **P2** | **WAL/Storage 單次編碼＋非同步組提交延遲 flush ＋ 整合 `DualCacheFF v6`（本地退休環 + `get_with` 零 `Arc::clone`）** | [`src/io/wal.rs`](../src/io/wal.rs), [`storage.rs`](../src/io/storage.rs), [`dispatcher.rs`](../src/engine/dispatcher.rs), [`cache.rs`](../src/cache.rs) | 緩衝組提交吞吐 **`12.75×–211×`**；並全面繼承 `DualCache-FF v6` 熱層表現 |

### 3.2 `cdDB v5` 量化回歸紅線（CI Gates）

1. **CoW Scaling Gate**：`100,000` 列單筆更新既有一列必須 `< 5 us`、`100K` 新增列必須 `< 15 us`（嚴禁 $O(N)$ 全目錄複製回歸）。
2. **CRC32 Parity & Bandwidth Gate**：`crc32_ieee(64 KB)` 吞吐必須 `≥ 1,500 MB/s` 且與標準多項式 `0xEDB88320` 100% 位元相符。
3. **Lock-Free Read Scaling Gate**：`QuerySession` 與 `CompressedWarmStore` 4T 必須相對 1T 保持正擴展（禁止因 `SpinMutex` / `RwLock` / QSBR 反覆註冊出現 4T/8T 負擴展）。
4. **Formal & Safety Gate**：`#![no_std]` + `#![forbid(unsafe_code)]` + `--all-features` / `wasm32` / Miri 100% 通過 ＋ `auditor scan --bugs --strict` **`VIOLATION=0`**。

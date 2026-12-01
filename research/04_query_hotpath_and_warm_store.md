# 04｜查詢熱路徑 QSBR 註冊稅、`Batch` 欄位提升與 `WarmStore` 鎖爭搶

> 本文所有數據來自微探針 [`probes/03_query_hotpath_probe.rs`](./probes/03_query_hotpath_probe.rs)（[`build/03_query_hotpath.json`](./build/03_query_hotpath.json)）與 [`probes/04_wal_double_write_probe.rs`](./probes/04_wal_double_write_probe.rs) WarmStore 段落（[`build/04_wal_double_write.json`](./build/04_wal_double_write.json)）。

---

## 1. 點查詢與批次查詢熱路徑的 3 層架構稅

檢查 [`EmbeddedDb::get_int`](../src/engine/embedded.rs#L182-L190) 與 [`QuerySession::get_attr`](../src/core/query.rs#L135-L159)，熱路徑存在 3 個隱形成本：

1. **QSBR Slot 反覆註冊/反註冊稅**：`EmbeddedDb::get_int/get_str/get_blob`、`snapshot_entity`（[`column.rs#L747`](../src/core/column.rs#L747)）、`Storage::read_entity`（[`storage.rs#L397`](../src/io/storage.rs#L397)）在**每一次單筆查詢**都要呼叫 `domain().register()`（CAS 爭搶全域 64-slot QSBR 陣列）→ `pin()` → 查詢 → `unpin()` → `unregister()`（Store Offline）！多執行緒併發時 8 條執行緒共搶同一列槽位。
2. **Batch 查詢重複拆箱 Hash 查找**：`QuerySession::execute_batch` 雖已共用單一 `QsbrGuard`，但即使執行 64 個同欄位 `QueryNode::Get`，[`get_attr`](../src/core/query.rs#L139-L147) 仍在每個 node 重新執行 `table.load_snapshot(&guard)` → `snap.int_cols.get("score")` 字串雜湊 → `arr.load(&guard)` → `snap.entity_to_row.get(&eid)`！
3. **兩段間接索引**：每個 `eid` 皆須經過 `AHash` 查找 `entity_to_row` 再查分頁陣列 `ColumnData`。

### 實測數據：`100,000` 列分頁查詢分解（`1T / 4T / 8T`, `batch = 64`）

| 執行緒數 | 查詢路徑配置 | 吞吐 (`M QPS`) | 單筆耗時 (`ns/q`) | P99 (`ns/q`) | 相對 `v4_point` 加速 |
| :---: | :--- | :---: | :---: | :---: | :---: |
| `1T` | `v4_point_reregister_qsbr` | `31.83` | `31.413 ns` | `37` | `1.00×` |
| `1T` | `v4_batch64_per_node_str_hash` | `74.42` | `13.437 ns` | `16` | `2.34×` |
| `1T` | **`v5_batch64_hoisted_col_ref`** | **`153.24`** | **`6.526 ns`** | `8` | **`4.81×`** |
| **`1T`** | **`v5_batch64_dense_direct`** | **`252.99`** | **`3.953 ns`** | **`4`** | **`7.95×`** |
| `4T` | `v4_point_reregister_qsbr` | `42.86` | `23.334 ns` | `125` | `1.00×` |
| `4T` | `v4_batch64_per_node_str_hash` | `280.61` | `3.564 ns` | `16` | `6.55×` |
| `4T` | **`v5_batch64_hoisted_col_ref`** | **`482.80`** | **`2.071 ns`** | `25` | **`11.26×`** |
| **`4T`** | **`v5_batch64_dense_direct`** | **`935.14`** | **`1.069 ns`** | **`4`** | **`21.82×`** |
| `8T` | `v4_point_reregister_qsbr` | **`18.56` (多核倒退!)** | **`53.888 ns`** | **`563`** | `1.00×` |
| `8T` | `v4_batch64_per_node_str_hash` | `336.73` | `2.970 ns` | `52` | `18.14×` |
| `8T` | **`v5_batch64_hoisted_col_ref`** | **`612.07`** | **`1.634 ns`** | `24` | **`32.98×`** |
| **`8T`** | **`v5_batch64_dense_direct`** | **`1,088.50`** | **`0.919 ns`** | **`13`** | **`58.65×`!** |

```mermaid
xychart-beta
    title "cdDB 100K-Row Query Scaling: Point QSBR vs Batch Hoist vs Dense Direct (M QPS)"
    x-axis ["1T", "4T", "8T"]
    y-axis "M QPS" 0 --> 1120
    bar [31.83, 42.86, 18.56]
    line [252.99, 935.14, 1088.50]
```

**核心發現**：
- `v4_point_reregister_qsbr` 在 8T 出現嚴重的 **負向擴展**（`4T 42.86 M → 8T 18.56 M`），只因反覆 CAS 搶佔 64 格 QSBR 陣列。公開一個輕量級 `QueryHandle` / `ReadSession`（與 `DualCacheFF::register_thread` 同理，執行緒生命週期只註冊一次），可即時消滅此退化。
- 即便不改索引資料結構，僅在 `QuerySession::execute_batch` 內對連續相同欄位快取解析好的 `(entity_to_row, &ColumnData)`（`v5_batch64_hoisted_col_ref`），無需改動任何外部架構就能讓 1T/4T/8T 吞吐翻倍（`74 → 153 M QPS`、`280 → 482 M QPS`、`336 → 612 M QPS`）。

---

## 2. `CompressedWarmStore::get_u32_at` 爭搶與堆配置診斷

現行 [`src/cache.rs#L238-L245`](../src/cache.rs#L238-L245) 與 [`embedded.rs#L306-L309`](../src/engine/embedded.rs#L306-L309)：每次隨機讀取一個壓縮整數必須執行：
1. `self.warm_store.lock()`（**全域排他 `SpinMutex`**，連純讀也互斥！）
2. `store.get_page(&String::from(key))`（因 `ColdTierStore::get_page(&K)` 鍵型別為 `String`，**每次唯讀都做一次 Heap `String::from` 分配與釋放！**）

實測 `04_wal_double_write_probe.rs`（`500k` ops/T）：

| 執行緒數 | `CompressedWarmStore` 實作策略 | 吞吐 (`Mops/s`) | 延遲 (`ns/op`) | 相對 `v4` 加速 |
| :---: | :--- | :---: | :---: | :---: |
| `1T` | `v4_string_alloc_spinmutex`（現行） | `24.50` | `40.823` | `1.00×` |
| `1T` | `v5_borrowed_str_rwlock` | `31.29` | `31.961` | `1.28×` |
| `1T` | `v5_borrowed_str_lockfree` (RCU + `&str`) | `32.30` | `30.955` | `1.32×` |
| `4T` | `v4_string_alloc_spinmutex`（現行） | `14.80`（負擴展 `-40%`） | `270.323` | `1.00×` |
| **`4T`** | **`v5_borrowed_str_rwlock`** | **`13.84`（`0.94×` 依然卡死！）** | **`288.925`** | **`0.94×`** |
| **`4T`** | **`v5_borrowed_str_lockfree` (RCU + `&str`)** | **`119.14`** | **`33.574`** | **`8.05×`!** |

**關鍵警示**：多核情境下千萬別把 `SpinMutex` 隨手換成 `RwLock` 就以為優化完成——`RwLock::read()` 依然對同一個原子鎖字進行 RMW，在 M1 上導致與 `SpinMutex` 同等的快取線乒乓崩潰！唯有把 `CompressedWarmStore` 包裝進現成的 `no_std_tool::RcuCell` 並用 `Arc<BitPackedU64Page>`（或靜態支援 `Borrow<Q>` 的查表鍵），才能讓 4T 擴展至 **`119.14 Mops/s`（`8.05×`）**。

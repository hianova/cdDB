# 02｜`TableSnapshot` 與 `disk_index` 的 O(N) Monolithic CoW 複製懸崖

> 本文所有數據來自微探針 [`probes/01_cow_directory_probe.rs`](./probes/01_cow_directory_probe.rs)（三輪中位數），原始 JSON 輸出位於 [`build/01_cow_directory.json`](./build/01_cow_directory.json)。

---

## 1. 程式碼屍檢：為什麼「分頁 16 KB CoW」沒有阻止 $O(N)$ 退化？

[`cdDB` ReadMe.md](../ReadMe.md#L32) 在 `1M` 行壓測中展現了 `244/245 pages shared via Arc CoW` (`1.24 us/update`)——但檢查真實程式碼會發現一個巨大的結構裂縫：

1. **只靠 `ColumnData` 本身是 O(page) CoW，但 `TableEngine::apply_batch` 與 `evict_from_memory` 不是！**  
   在 [`src/core/column.rs#L621-L677`](../src/core/column.rs#L621-L677)：
   - `writer_lock` 持有完整的 **`TableSnapshot`（內含 `entity_to_row: AHashMap<usize, usize>`、`row_to_entity: Vec<Option<usize>>`、`free_rows: Vec<usize>`）**。
   - 第 `676` 行執行 **`self.snapshot.swap(snap.clone(), &self.collector)`**！每提交哪怕只有 `1` 筆 `Insert`/`Delete`（甚至**原地更新已存在實體的屬性，行目錄根本沒變！**），仍強迫深拷貝整張 `O(N)` 的 `entity_to_row` 雜湊表與 `row_to_entity` 向量！
2. **磁碟索引同樣陷入全表複製**：  
   在 [`src/io/storage.rs#L377`](../src/io/storage.rs#L377)：`Storage::append_ops` 每次寫入都在第 `377` 行執行 **`self.disk_index.swap(state.index.clone(), &self.collector)`**，把整張 `O(N)` `AHashMap<usize, DiskEntry>` 再複製一份丟給 RCU 回收！
3. **同批次單執行緒的無謂 Clone**：  
   在 [`column.rs#L534-L535`](../src/core/column.rs#L534-L535) 與 [`storage.rs#L16-L27`](../src/io/storage.rs#L16-L27)，每個屬性還克隆整批 `ColumnData`（所幸內部 `Vec<Arc<ColumnPage>>` 只複製頁指標陣列），外加 `collect_storage_ops` 對整個 `EntityData` 深拷貝。

---

## 2. 實測數據：`1,000 → 500,000` 列的 $O(N)$ 崩塌曲線

透過 `01_cow_directory_probe.rs` 量測單筆更新（`update_existing`）與單筆新增（`insert_new`）跨越 `1K → 500K` 列時的真實提交延遲：

| 表規模 (`rows`) | 操作類型 | 架構模式 | 單筆 Commit 耗時 (`us`) | 吞吐 (`commits/s`) | 相對 `v4` 加速 |
| :---: | :---: | :--- | :---: | :---: | :---: |
| `1,000` | 更新既有 | `v4_monolithic_clone_all` | `19.563 us` | `51,116.6` | `1.00×` |
| `1,000` | 更新既有 | **`v5_inplace_skip_dir_clone`** | **`0.184 us`** | **`5,441,991.8`** | **`106.46×`** |
| `1,000` | 新增列 | `v4_monolithic_clone_all` | `9.946 us` | `100,546.7` | `1.00×` |
| `1,000` | 新增列 | **`v5_sharded_arc_dir_256`** | **`2.542 us`** | **`393,345.9`** | **`3.91×`** |
| `1,000` | 新增列 | `v5_paged_dense_dir` | `8.183 us` | `122,211.7` | `1.22×` |
| `10,000` | 更新既有 | `v4_monolithic_clone_all` | `23.648 us` | `42,287.0` | `1.00×` |
| `10,000` | 更新既有 | **`v5_inplace_skip_dir_clone`** | **`0.297 us`** | **`3,365,256.2`** | **`79.58×`** |
| `10,000` | 新增列 | `v4_monolithic_clone_all` | `23.194 us` | `43,113.8` | `1.00×` |
| `10,000` | 新增列 | **`v5_sharded_arc_dir_256`** | **`3.612 us`** | **`276,840.6`** | **`6.42×`** |
| `10,000` | 新增列 | `v5_paged_dense_dir` | `7.454 us` | `134,150.9` | `3.11×` |
| `100,000` | 更新既有 | `v4_monolithic_clone_all` | `210.804 us` | `4,743.7` | `1.00×` |
| `100,000` | 更新既有 | **`v5_inplace_skip_dir_clone`** | **`1.115 us`** | **`896,539.4`** | **`188.99×`** |
| `100,000` | 新增列 | `v4_monolithic_clone_all` | `189.133 us` | `5,287.3` | `1.00×` |
| `100,000` | 新增列 | **`v5_sharded_arc_dir_256`** | **`5.499 us`** | **`181,840.2`** | **`34.39×`** |
| `100,000` | 新增列 | `v5_paged_dense_dir` | `7.434 us` | `134,525.4` | `25.44×` |
| `500,000` | 更新既有 | `v4_monolithic_clone_all` | `1,759.604 us` | `568.3` | `1.00×` |
| **`500,000`** | **更新既有** | **`v5_inplace_skip_dir_clone`** | **`1.954 us`** | **`511,869.0`** | **`900.69×`!** |
| `500,000` | 新增列 | `v4_monolithic_clone_all` | `1,739.552 us` | `574.9` | `1.00×` |
| `500,000` | 新增列 | `v5_sharded_arc_dir_256` | `9.303 us` | `107,489.8` | `186.98×` |
| **`500,000`** | **新增列** | **`v5_paged_dense_dir`** | **`8.055 us`** | **`124,152.6`** | **`215.97×`!** |

```mermaid
xychart-beta
    title "cdDB Commit Throughput vs Row Count (1K -> 500K rows, log-scale intuition)"
    x-axis ["1K", "10K", "100K", "500K"]
    y-axis "Latency us/commit (Lower is Better)" 0 --> 1800
    bar [19.56, 23.65, 210.80, 1759.60]
    line [2.54, 3.61, 5.50, 9.30]
```

---

## 3. 設計決策建議

1. **最優先 P0（零結構破壞）**：追蹤 `dir_dirty: bool` 與 `schema_dirty: bool`。若該批次所有 `Insert` 的 `entity_id` 都已存在且無新增欄位名，**只需要替換各個 `ColumnArray` 內的 `Arc<ColumnPage>`，完全跳過 `self.snapshot.swap(snap.clone())`**（直接釋放 **`79×–900×`** 既有列更新效能，並省下數十 MB 的 RCU 短命垃圾！）。
2. **新增列與密集/分片 RCU 目錄（P1）**：將 `entity_to_row` 與 `Storage::disk_index` 升級為 **`Vec<Arc<AHashMap<...>>>`（`256` 分片）** 或針對整數密鑰的 **`4,096`-entry `PagedDenseDirectory`**（兼享查表零雜湊優勢，見 [`04_query_hotpath_and_warm_store.md`](./04_query_hotpath_and_warm_store.md)），把 `500K` 列新增吞吐從 `575 commits/s` 救回 **`107,490–124,153 commits/s`（`187×–216×`）**。

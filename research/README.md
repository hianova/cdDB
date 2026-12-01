# `cdDB` 第一性原理矽片調研與 v5 演進實證（`./research`）

> 比照 [`BLOOM/research`](../../bloom/research/README.md) 與 [`DualCache-FF/research`](../../DualCache-FF/research/README.md) 方法論，結合 [`INFO`](../../INFO/README.md) Git 歷史審計與 5 支獨立零依賴 `#![forbid(unsafe_code)]` Rust 微探針，對 `cdDB v4.0.0`（`TableEngine` / `QuerySession` / `EmbeddedDb` / `CdDBDispatcher` / `CDCS` / `WAL` / `CompressedWarmStore`）進行全鏈路硬體剖析。

所有數據皆實測於本機 **`Apple M1` (`4P + 4E = 8 logical`, `APFS NVMe`, `128 B cache line`, `16 KB VM page`)**，採用 `rustc --edition 2024 -C opt-level=3 -C target-cpu=native -D warnings`（三輪中位數），且**完全不修改** `src/`、`tests/`、`Cargo.toml` 或 `../no_std_tool`。

---

## 0. 一鍵重現所有實測數據

```bash
make -C /Users/kuangtalin/Documents/cdDB/research/probes clean && \
make -C /Users/kuangtalin/Documents/cdDB/research/probes run-all
```

---

## 1. 研究報告目錄與核心實測結論

| 文件 / 探針 | 主題與核心實證結論 |
| :--- | :--- |
| **[`01_history_and_info_forensics.md`](./01_history_and_info_forensics.md)** | **`INFO` Git History 與程式碼密度審計**：`70` commits 中 `59/59` 次轉移皆為實質結構演進（`0` α-cosmetic 雜訊、`98.9%` dead blobs、`.git = 2.29 MB` vs `HEAD = 257,196 B`）；盤點被刪除的 `hot_index.rs` 與 `simple_kv.rs` 遺產，並透過 `eval-bpb` 標定出 `column.rs` (`26,428 B`)、`storage.rs` (`17,971 B`)、`dispatcher.rs` (`21,434 B`) 為重結構化與性能主戰場 |
| **[`02_cow_directory_scaling.md`](./02_cow_directory_scaling.md)** | **O(N) Monolithic CoW 目錄複製懸崖**：揭示 [`TableEngine::apply_batch`](../src/core/column.rs#L676) 與 [`Storage::append_ops`](../src/io/storage.rs#L377) 每筆交易整張 `clone()` 全表索引導致 **`500K` 列僅剩 `568 commits/s` (`1,759.6 us`)**；改用既有列跳過目錄 CoW 達 **`511,869 commits/s` (`900.69×`!)**，新列改採 `256`-Shard Arc 或 Paged Dense 目錄達 **`107,490–124,153 commits/s` (`186.98×–215.97×`)** |
| **[`03_crc32_codec_and_cdcs.md`](./03_crc32_codec_and_cdcs.md)** | **CRC32 算力牆與 `CDCS` 列式編解碼**：現況 [`codec.rs`](../src/core/codec.rs#L12-L22) bit-by-bit 迴圈卡在 **`112.7 MB/s`** 頻寬地板；純安全 Slice-by-8 CRC32 在位元全等檢驗下衝上 **`1,825.7–3,051.8 MB/s` (`16.19×–24.39×`)**，將 `1.5M u32` `CDCS` 讀寫週期由 `104.38 ms` 壓低至 **`7.24 ms` (`14.41×`)** |
| **[`04_query_hotpath_and_warm_store.md`](./04_query_hotpath_and_warm_store.md)** | **查詢熱路徑 QSBR 稅、批次提升與 WarmStore**：揭露 [`EmbeddedDb::get_int`](../src/engine/embedded.rs#L182-L190) 每筆重新註冊 64-slot QSBR 導致 8T 倒退為 **`18.56 M QPS` (`53.89 ns/q`)**；批次提升 `&ColumnData` 參考＋密集頁式直連可達 **`1,088.50 M QPS` (`0.92 ns/q`, `58.6×`)**；實證 `CompressedWarmStore` 僅改 `RwLock` 仍會在 4T 發生快取線 ping-pong（`13.84 M/s`），須配合無鎖 RCU 才會跳升 **`119.14 M/s` (`8.05×`)** |
| **[`05_wal_amplification_simd_and_v5_blueprint.md`](./05_wal_amplification_simd_and_v5_blueprint.md)** | **WAL/Storage 雙寫放大、NEON 聚合斷層與 `cdDB v5` 藍圖**：單筆寫入消除「雙編碼 + 深拷貝 + 雙 `flush()`」達 **`148.5×–211.1×`**（`batch=256` 達 **`12.75×–15.74×`**）；400 萬列 `Aggregate::Count` 由 `4.04 ms` 縮至 **`0.0125 ms` (`323.6×`, `1,280.8 GB/s`)**、`Sum` 達 **`15.26×`**、`1% filter_gt` 由 `4.29 ms` 降至 **`0.667 ms` (`6.43×`)**；同時揪出 `90% valid` 稀疏聚合退化，給出 `cdDB v5` 完整 P0–P2 工程藍圖 |
| [`probes/01_cow_directory_probe.rs`](./probes/01_cow_directory_probe.rs) | 1K–500K 列單筆更新/插入 CoW 目錄基準（輸出 [`build/01_cow_directory.json`](./build/01_cow_directory.json)） |
| [`probes/02_crc32_and_codec_probe.rs`](./probes/02_crc32_and_codec_probe.rs) | Bit-by-bit vs LUT256 vs Slice-by-8 CRC32 與 `1.5M u32` `CDCS` 探針（輸出 [`build/02_crc32_and_codec.json`](./build/02_crc32_and_codec.json)） |
| [`probes/03_query_hotpath_probe.rs`](./probes/03_query_hotpath_probe.rs) | Point QSBR vs Batch64 字串雜湊 vs 提升欄位指標 vs 密集頁式直連（輸出 [`build/03_query_hotpath.json`](./build/03_query_hotpath.json)） |
| [`probes/04_wal_double_write_probe.rs`](./probes/04_wal_double_write_probe.rs) | APFS 雙寫放大與 `CompressedWarmStore` 鎖爭搶探針（輸出 [`build/04_wal_double_write.json`](./build/04_wal_double_write.json)） |
| [`probes/05_simd_agg_and_filter_probe.rs`](./probes/05_simd_agg_and_filter_probe.rs) | 400 萬列 `Aggregate`（`100%`/`90%` valid）與 `filter_gt` 選擇率探針（輸出 [`build/05_simd_agg_and_filter.json`](./build/05_simd_agg_and_filter.json)） |

---

## 2. 本次調研打破的三項性能誤區

1. **誤區一：「只要 `ColumnPage` 改成 16 KB CoW，更新就一直是 $O(1)$」**  
   實測 [`01_cow_directory.json`](./build/01_cow_directory.json) 證實：**錯！** [`TableEngine::apply_batch`](../src/core/column.rs#L676) 仍完整 `snap.clone()` 整張 `entity_to_row` + `row_to_entity`，[`Storage::append_ops`](../src/io/storage.rs#L377) 也完整 `state.index.clone()`——在 `500,000` 列規模下把原本該 `1.95 µs` 的 16 KB 頁面更新拖慢 **`900.69×`** 到 `1,759.60 µs`！
2. **誤區二：「`CompressedWarmStore` 讀多寫少只要把 `SpinMutex` 換成 `RwLock` 就能多核擴展」**  
   實測 [`04_wal_double_write.json`](./build/04_wal_double_write.json) 證實：**錯！** `RwLock::read()` 在 4T 高頻讀取時仍對同一個鎖字執行 RMW，4T 吞吐 **`13.84 M/s` 甚至小輸 `SpinMutex` (`14.80 M/s`)**；唯有徹底無寫入的 RCU（`RcuCell` + `&str` 零配置查詢）才會線性衝上 **`119.14 M/s` (`8.05×`)**！
3. **誤區三：「90% valid 稀疏列只要把 `valid_word == u64::MAX` 快速路徑抽出來就會自動向量化」**  
   實測 [`05_simd_agg_and_filter.json`](./build/05_simd_agg_and_filter.json) 證實：**不完全對！** 當每 10 列就有 1 個 null 時，幾乎每組 64-bit mask 都不是 `u64::MAX`，跳回純量 `trailing_zeros` 後 400 萬列 `Sum` 只快了 `1.30×`（`3.741 → 2.886 ms`），vs 100% 密集列的 **`15.26×` (`0.267 ms`)** 落差 `10.8×`！**必須採用無分支位元遮罩乘加 / `no_std_tool::simd` 謂詞歸約**，才能讓有 null 的真實資料表一樣跑滿 NEON/AVX2。

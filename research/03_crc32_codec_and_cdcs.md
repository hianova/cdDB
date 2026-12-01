# 03｜IEEE 802.3 CRC32 算力牆與 `CDCS` 列式編解碼加速

> 本文所有數據來自微探針 [`probes/02_crc32_and_codec_probe.rs`](./probes/02_crc32_and_codec_probe.rs)（三輪中位數，均通過與 `crc32_ieee` 位元全等 `assert_eq!` 驗證），原始 JSON 輸出位於 [`build/02_crc32_and_codec.json`](./build/02_crc32_and_codec.json)。

---

## 1. 瓶頸來源：為何 `CDCS` Snapshot 儲存/讀取吃掉上百毫秒？

檢查 [`cdDB` ReadMe.md](../ReadMe.md#L39)：`1.5M-Row CDCS Snapshot` **save `115.2 ms` / load `104.5 ms`**。

再翻開 [`src/core/codec.rs#L12-L22`](../src/core/codec.rs#L12-L22)：
```rust
for &b in bytes {
    crc ^= b as u32;
    for _ in 0..8 { ... } // 每 1 byte 執行 8 次串行相依位元移位與分支
}
```
在每條 WAL Frame、每筆 `entities.bin` Record 與每個 `CDCS` Column Block 都套用這段 `bit-by-bit` 迴圈，把 Apple M1 高速 NVMe 與記憶體匯流排活生生鎖死在 **`~112.7 MB/s`** 的純量計算地板上！

---

## 2. 純安全 `#![forbid(unsafe_code)]` CRC32 對決實測

使用編譯期常數 `const fn build_slice8_tables()`（僅 `8 KB` 常數靜態表，完全 `#![no_std]`、完全無指標/無 unsafe）於 Apple M1 橫掃 `64 B → 6 MB`（對齊 `1.5M u32` = `6,000,000 B`）：

| Buffer 大小 | 算法 | 耗時 (`ms/iter`) | 實測吞吐 (`MB/s`) | 相對 `v4` 加速 |
| :---: | :--- | :---: | :---: | :---: |
| `64 B` | `v4_crc32_bit_by_bit` | `0.000488 ms` | `125.13` | `1.00×` |
| `64 B` | `v5_crc32_lut256` (`1 KB` 表) | `0.000091 ms` | `667.15` | `5.33×` |
| **`64 B`** | **`v5_crc32_slice_by_8` (`8 KB` 表)** | **`0.000020 ms`** | **`3,051.78`** | **`24.39×`** |
| `4,096 B` | `v4_crc32_bit_by_bit` | `0.034644 ms` | `112.75` | `1.00×` |
| `4,096 B` | `v5_crc32_lut256` | `0.010196 ms` | `383.11` | `3.40×` |
| **`4,096 B`** | **`v5_crc32_slice_by_8`** | **`0.002115 ms`** | **`1,846.94`** | **`16.38×`** |
| `65,536 B` | `v4_crc32_bit_by_bit` | `0.554506 ms` | `112.71` | `1.00×` |
| `65,536 B` | `v5_crc32_lut256` | `0.164127 ms` | `380.80` | `3.38×` |
| **`65,536 B`** | **`v5_crc32_slice_by_8`** | **`0.034131 ms`** | **`1,831.18`** | **`16.25×`** |
| `6,000,000 B` | `v4_crc32_bit_by_bit` | `50.738726 ms` | `112.77` | `1.00×` |
| `6,000,000 B` | `v5_crc32_lut256` | `15.038908 ms` | `380.48` | `3.37×` |
| **`6,000,000 B`** | **`v5_crc32_slice_by_8`** | **`3.134244 ms`** | **`1,825.65`** | **`16.19×`** |

---

## 3. `1.5M u32` `CDCS` 列編碼＋校驗＋解碼端到端對比

| 模式 (`1.5M u32`, `6 MB`) | Encode + CRC (`ms`) | Verify + Decode (`ms`) | 總耗時 (`ms`) | 加速比 |
| :--- | :---: | :---: | :---: | :---: |
| `v4_push_loop_bit_crc` | `51.615 ms` | `52.765 ms` | `104.380 ms` | `1.00×` |
| **`v5_bulk_chunks_slice8_crc`** | **`3.978 ms`** | **`3.264 ms`** | **`7.242 ms`** | **`14.41×`!** |

---

## 4. 工程結論

1. **僅替換 [`codec.rs::crc32_ieee`](../src/core/codec.rs#L12-L22) 一處函數（約 45 行純安全 `const` + `chunks_exact(8)`，零新依賴、零 format 不相容）**，即可讓 WAL、Storage 與 `CDCS` 的校驗吞吐同步躍升 **`16.2×–24.4×`**。
2. 結合 `CDCS` 讀寫端的 `reserve()` + `chunks_exact(4)` 預留空間，單張 `1.5M`-row 整數列的雙向轉換時間能從超過 **`104 ms`**（接近整體 save/load 耗時的大半）直接壓縮至 **`7.24 ms`**；若在 `no_std_tool::simd` 額外選配 ARMv8 CRC32 指令硬體加速後端（如同 NEON SIMD 的抽象模式），還可以進一步觸及 `10+ GB/s` 物理記憶體上限。

#![forbid(unsafe_code)]

use std::env;
use std::fs;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::Instant;

// Exact cdDB/src/core/codec.rs bit-by-bit IEEE 802.3 CRC32
#[inline(never)]
fn crc32_bit_by_bit(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

const fn build_slice8_tables() -> [[u32; 256]; 8] {
    let mut t = [[0u32; 256]; 8];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut b = 0;
        while b < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
            b += 1;
        }
        t[0][i] = crc;
        i += 1;
    }
    let mut k = 1usize;
    while k < 8 {
        let mut j = 0usize;
        while j < 256 {
            let prev = t[k - 1][j];
            t[k][j] = (prev >> 8) ^ t[0][(prev & 0xFF) as usize];
            j += 1;
        }
        k += 1;
    }
    t
}

static CRC_T: [[u32; 256]; 8] = build_slice8_tables();

#[inline(never)]
fn crc32_lut256(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    let t0 = &CRC_T[0];
    for &b in bytes {
        crc = t0[((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

#[inline(never)]
fn crc32_slice_by_8(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    let chunks = bytes.chunks_exact(8);
    let rem = chunks.remainder();
    for c in chunks {
        let lo = u32::from_le_bytes([c[0], c[1], c[2], c[3]]) ^ crc;
        let hi = u32::from_le_bytes([c[4], c[5], c[6], c[7]]);
        crc = CRC_T[7][(lo & 0xFF) as usize]
            ^ CRC_T[6][((lo >> 8) & 0xFF) as usize]
            ^ CRC_T[5][((lo >> 16) & 0xFF) as usize]
            ^ CRC_T[4][((lo >> 24) & 0xFF) as usize]
            ^ CRC_T[3][(hi & 0xFF) as usize]
            ^ CRC_T[2][((hi >> 8) & 0xFF) as usize]
            ^ CRC_T[1][((hi >> 16) & 0xFF) as usize]
            ^ CRC_T[0][((hi >> 24) & 0xFF) as usize];
    }
    for &b in rem {
        crc = CRC_T[0][((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

fn measure_median3<F: FnMut() -> f64>(mut f: F) -> f64 {
    let _ = f();
    let mut s = [f(), f(), f()];
    s.sort_by(|a, b| a.total_cmp(b));
    s[1]
}

struct CrcRow {
    size_bytes: usize,
    algo: &'static str,
    ms_per_iter: f64,
    mb_per_sec: f64,
    speedup_vs_bit: f64,
}

struct CdcsRow {
    mode: &'static str,
    encode_crc_ms: f64,
    verify_decode_ms: f64,
    total_ms: f64,
    speedup: f64,
}

fn parse_json_arg() -> Option<PathBuf> {
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--json" {
            return args.next().map(PathBuf::from);
        }
    }
    None
}

fn main() {
    let json_path = parse_json_arg();
    // Self-verify bit-exact parity across odd and aligned lengths
    for len in [0usize, 1, 7, 8, 13, 64, 137, 4096, 65_541] {
        let test_buf: Vec<u8> = (0..len).map(|i| ((i * 131) ^ (i >> 3)) as u8).collect();
        let ref_crc = crc32_bit_by_bit(&test_buf);
        assert_eq!(crc32_lut256(&test_buf), ref_crc, "LUT256 parity fail at len={len}");
        assert_eq!(crc32_slice_by_8(&test_buf), ref_crc, "Slice8 parity fail at len={len}");
    }

    let sizes: &[(usize, usize)] = &[
        (64, 500_000),
        (4096, 20_000),
        (65_536, 2_000),
        (6_000_000, 30),
    ];

    let mut crc_rows = Vec::new();
    println!("=== CRC32 Parity & Throughput (median of 3) ===");
    for &(sz, base_iters) in sizes {
        let buf: Vec<u8> = (0..sz).map(|i| ((i * 73) ^ (i >> 5)) as u8).collect();
        let ref_crc = crc32_bit_by_bit(&buf);
        assert_eq!(crc32_slice_by_8(&buf), ref_crc);

        let bit_ms = measure_median3(|| {
            let t0 = Instant::now();
            let mut acc = 0u32;
            for _ in 0..base_iters {
                acc ^= crc32_bit_by_bit(black_box(&buf));
            }
            black_box(acc);
            t0.elapsed().as_secs_f64() * 1000.0 / base_iters as f64
        });

        let lut_iters = base_iters * 4;
        let lut_ms = measure_median3(|| {
            let t0 = Instant::now();
            let mut acc = 0u32;
            for _ in 0..lut_iters {
                acc ^= crc32_lut256(black_box(&buf));
            }
            black_box(acc);
            t0.elapsed().as_secs_f64() * 1000.0 / lut_iters as f64
        });

        let s8_iters = base_iters * 8;
        let s8_ms = measure_median3(|| {
            let t0 = Instant::now();
            let mut acc = 0u32;
            for _ in 0..s8_iters {
                acc ^= crc32_slice_by_8(black_box(&buf));
            }
            black_box(acc);
            t0.elapsed().as_secs_f64() * 1000.0 / s8_iters as f64
        });

        for (algo, ms) in [
            ("v4_crc32_bit_by_bit", bit_ms),
            ("v5_crc32_lut256", lut_ms),
            ("v5_crc32_slice_by_8", s8_ms),
        ] {
            let mbps = (sz as f64 / (1024.0 * 1024.0)) / (ms / 1000.0);
            let sp = bit_ms / ms;
            println!(
                "  {:>9} B {:<22} | {:8.5} ms | {:9.1} MB/s | {:5.2}x",
                sz, algo, ms, mbps, sp
            );
            crc_rows.push(CrcRow {
                size_bytes: sz,
                algo,
                ms_per_iter: ms,
                mb_per_sec: mbps,
                speedup_vs_bit: sp,
            });
        }
    }

    // 1.5M u32 CDCS Column Encode + CRC32 + Verify + Decode
    const ROWS: usize = 1_500_000;
    let col: Vec<u32> = (0..ROWS).map(|i| (i as u32).wrapping_mul(2654435761)).collect();
    let iters = 10usize;

    let mut enc_buf = Vec::with_capacity(ROWS * 4 + 16);
    let mut dec_buf = Vec::with_capacity(ROWS);

    let v4_enc_ms = measure_median3(|| {
        let t0 = Instant::now();
        let mut crc_sum = 0u32;
        for _ in 0..iters {
            enc_buf.clear();
            for &v in &col {
                enc_buf.extend_from_slice(&v.to_le_bytes());
            }
            crc_sum ^= crc32_bit_by_bit(&enc_buf);
        }
        black_box(crc_sum);
        t0.elapsed().as_secs_f64() * 1000.0 / iters as f64
    });
    let expected_crc = crc32_bit_by_bit(&enc_buf);

    let v4_dec_ms = measure_median3(|| {
        let t0 = Instant::now();
        for _ in 0..iters {
            assert_eq!(crc32_bit_by_bit(&enc_buf), expected_crc);
            dec_buf.clear();
            let mut pos = 0usize;
            while pos + 4 <= enc_buf.len() {
                dec_buf.push(u32::from_le_bytes([
                    enc_buf[pos],
                    enc_buf[pos + 1],
                    enc_buf[pos + 2],
                    enc_buf[pos + 3],
                ]));
                pos += 4;
            }
            black_box(dec_buf.len());
        }
        t0.elapsed().as_secs_f64() * 1000.0 / iters as f64
    });

    let v5_enc_ms = measure_median3(|| {
        let t0 = Instant::now();
        let mut crc_sum = 0u32;
        for _ in 0..iters {
            enc_buf.clear();
            let need = col.len() * 4;
            enc_buf.reserve(need);
            for &v in &col {
                enc_buf.extend_from_slice(&v.to_le_bytes());
            }
            crc_sum ^= crc32_slice_by_8(&enc_buf);
        }
        black_box(crc_sum);
        t0.elapsed().as_secs_f64() * 1000.0 / iters as f64
    });
    assert_eq!(crc32_slice_by_8(&enc_buf), expected_crc);

    let v5_dec_ms = measure_median3(|| {
        let t0 = Instant::now();
        for _ in 0..iters {
            assert_eq!(crc32_slice_by_8(&enc_buf), expected_crc);
            dec_buf.clear();
            dec_buf.extend(
                enc_buf
                    .chunks_exact(4)
                    .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]])),
            );
            black_box(dec_buf.len());
        }
        t0.elapsed().as_secs_f64() * 1000.0 / iters as f64
    });

    let v4_tot = v4_enc_ms + v4_dec_ms;
    let v5_tot = v5_enc_ms + v5_dec_ms;
    let cdcs_rows = vec![
        CdcsRow {
            mode: "v4_push_loop_bit_crc",
            encode_crc_ms: v4_enc_ms,
            verify_decode_ms: v4_dec_ms,
            total_ms: v4_tot,
            speedup: 1.0,
        },
        CdcsRow {
            mode: "v5_bulk_chunks_slice8_crc",
            encode_crc_ms: v5_enc_ms,
            verify_decode_ms: v5_dec_ms,
            total_ms: v5_tot,
            speedup: v4_tot / v5_tot,
        },
    ];

    println!("=== 1.5M u32 CDCS Column Encode+CRC+Verify+Decode ===");
    for r in &cdcs_rows {
        println!(
            "  {:<28} | enc+crc={:6.3} ms | verify+dec={:6.3} ms | total={:6.3} ms ({:.2}x)",
            r.mode, r.encode_crc_ms, r.verify_decode_ms, r.total_ms, r.speedup
        );
    }

    if let Some(path) = json_path {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let mut j = String::new();
        j.push_str("{\n  \"crc32_bench\": [\n");
        for (i, r) in crc_rows.iter().enumerate() {
            let comma = if i + 1 < crc_rows.len() { "," } else { "" };
            j.push_str(&format!(
                "    {{\"size_bytes\": {}, \"algo\": \"{}\", \"ms_per_iter\": {:.6}, \"mb_per_sec\": {:.2}, \"speedup_vs_bit\": {:.2}}}{}\n",
                r.size_bytes, r.algo, r.ms_per_iter, r.mb_per_sec, r.speedup_vs_bit, comma
            ));
        }
        j.push_str("  ],\n  \"cdcs_1_5m_u32\": [\n");
        for (i, r) in cdcs_rows.iter().enumerate() {
            let comma = if i + 1 < cdcs_rows.len() { "," } else { "" };
            j.push_str(&format!(
                "    {{\"mode\": \"{}\", \"encode_crc_ms\": {:.3}, \"verify_decode_ms\": {:.3}, \"total_ms\": {:.3}, \"speedup\": {:.2}}}{}\n",
                r.mode, r.encode_crc_ms, r.verify_decode_ms, r.total_ms, r.speedup, comma
            ));
        }
        j.push_str("  ]\n}\n");
        fs::write(&path, j).unwrap();
        println!("Wrote JSON -> {}", path.display());
    }
}

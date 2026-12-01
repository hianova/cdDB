#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::env;
use std::fs::{self, OpenOptions};
use std::io::{BufWriter, Write};
use std::hint::black_box;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, RwLock};
use std::thread;
use std::time::Instant;

const FRAME_MAGIC: [u8; 4] = *b"CDDB";

#[derive(Clone)]
struct Entity {
    id: usize,
    attr: String,
    val: u32,
}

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

fn encode_entity_payload(e: &Entity, out: &mut Vec<u8>) {
    out.clear();
    out.push(0); // Upsert / entity tag
    out.extend_from_slice(&(e.id as u64).to_le_bytes());
    out.extend_from_slice(&(e.attr.len() as u32).to_le_bytes());
    out.extend_from_slice(e.attr.as_bytes());
    out.extend_from_slice(&e.val.to_le_bytes());
}

fn encode_frame(payload: &[u8], out: &mut Vec<u8>, slice8: bool) {
    let len = payload.len() as u32;
    let crc = if slice8 {
        crc32_slice_by_8(payload)
    } else {
        crc32_bit_by_bit(payload)
    };
    out.extend_from_slice(&FRAME_MAGIC);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(payload);
}

struct WalRow {
    batch_size: usize,
    mode: &'static str,
    us_per_batch: f64,
    ops_per_sec: f64,
    speedup_vs_v4: f64,
}

struct WarmRow {
    mode: &'static str,
    threads: usize,
    mops: f64,
    ns_per_op: f64,
    speedup_vs_v4: f64,
}

struct TempCleanup(PathBuf);
impl Drop for TempCleanup {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct SafeSpinMutex<T> {
    flag: AtomicBool,
    inner: std::sync::Mutex<T>,
}

impl<T> SafeSpinMutex<T> {
    fn new(v: T) -> Self {
        Self {
            flag: AtomicBool::new(false),
            inner: std::sync::Mutex::new(v),
        }
    }
    #[inline(always)]
    fn with<R>(&self, f: impl FnOnce(&T) -> R) -> R {
        while self
            .flag
            .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            std::hint::spin_loop();
        }
        let res = {
            let guard = self.inner.lock().unwrap();
            f(&guard)
        };
        self.flag.store(false, Ordering::Release);
        res
    }
}
struct BitPackedPage {
    min_v: u64,
    bits: u8,
    words: Vec<u64>,
}

impl BitPackedPage {
    fn new(len: usize) -> Self {
        Self {
            min_v: 100,
            bits: 10,
            words: (0..(len * 10).div_ceil(64)).map(|i| (i as u64).wrapping_mul(0x9E37_79B9)).collect(),
        }
    }

    #[inline(always)]
    fn get(&self, idx: usize) -> u32 {
        let bit_off = idx * (self.bits as usize);
        let word_idx = bit_off >> 6;
        let shift = bit_off & 63;
        let lo = self.words[word_idx] >> shift;
        let mask = (1u64 << self.bits) - 1;
        (self.min_v + (lo & mask)) as u32
    }
}

fn measure_median3<F: FnMut() -> f64>(mut f: F) -> f64 {
    let _ = f();
    let mut s = [f(), f(), f()];
    s.sort_by(|a, b| a.total_cmp(b));
    s[1]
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
    let dir = env::temp_dir().join("cddb_probe_04");
    let _cleanup = TempCleanup(dir.clone());
    fs::create_dir_all(&dir).unwrap();

    let batch_sizes = [1usize, 16, 256];
    let mut wal_rows = Vec::new();
    println!("=== cdDB WAL + Storage Double-Write Amplification (temp APFS dir, median of 3) ===");
    for &bsz in &batch_sizes {
        let batches_count = match bsz {
            1 => 2_000,
            16 => 1_000,
            _ => 200,
        };
        let batch: Vec<Entity> = (0..bsz)
            .map(|i| Entity {
                id: i,
                attr: String::from("score"),
                val: (i as u32) * 17,
            })
            .collect();

        // 1. v4: double encode + bit-by-bit CRC32 + deep clone + double BufWriter flush
        let v4_us = measure_median3(|| {
            let wal_p = dir.join("v4_wal.log");
            let sto_p = dir.join("v4_entities.bin");
            let mut wal_w = BufWriter::with_capacity(
                64 * 1024,
                OpenOptions::new().create(true).write(true).truncate(true).open(&wal_p).unwrap(),
            );
            let mut sto_w = BufWriter::with_capacity(
                64 * 1024,
                OpenOptions::new().create(true).write(true).truncate(true).open(&sto_p).unwrap(),
            );
            let mut payload = Vec::with_capacity(64);
            let t0 = Instant::now();
            for _ in 0..batches_count {
                // WAL encode & flush
                let mut wbuf = Vec::with_capacity(bsz * 64);
                for e in &batch {
                    encode_entity_payload(e, &mut payload);
                    encode_frame(&payload, &mut wbuf, false);
                }
                wal_w.write_all(&wbuf).unwrap();
                wal_w.flush().unwrap();

                // collect_storage_ops deep clone
                let cloned: Vec<Entity> = batch.to_vec();
                // Storage encode & flush
                let mut sbuf = Vec::with_capacity(cloned.len() * 64);
                for e in &cloned {
                    encode_entity_payload(e, &mut payload);
                    encode_frame(&payload, &mut sbuf, false);
                }
                sto_w.write_all(&sbuf).unwrap();
                sto_w.flush().unwrap();
            }
            let dt = t0.elapsed();
            dt.as_nanos() as f64 / (batches_count as f64 * 1000.0)
        });

        // 2. v5 single encode + slice8 + deferred BufWriter flush (both files)
        let v5_single_us = measure_median3(|| {
            let wal_p = dir.join("v5s_wal.log");
            let sto_p = dir.join("v5s_entities.bin");
            let mut wal_w = BufWriter::with_capacity(
                64 * 1024,
                OpenOptions::new().create(true).write(true).truncate(true).open(&wal_p).unwrap(),
            );
            let mut sto_w = BufWriter::with_capacity(
                64 * 1024,
                OpenOptions::new().create(true).write(true).truncate(true).open(&sto_p).unwrap(),
            );
            let mut payload = Vec::with_capacity(64);
            let mut shared_buf = Vec::with_capacity(bsz * 64);
            let t0 = Instant::now();
            for _ in 0..batches_count {
                shared_buf.clear();
                for e in &batch {
                    encode_entity_payload(e, &mut payload);
                    encode_frame(&payload, &mut shared_buf, true);
                }
                wal_w.write_all(&shared_buf).unwrap();
                sto_w.write_all(&shared_buf).unwrap();
            }
            wal_w.flush().unwrap();
            sto_w.flush().unwrap();
            t0.elapsed().as_nanos() as f64 / (batches_count as f64 * 1000.0)
        });

        // 3. v5 WAL-only deferred checkpoint (slice8 + 1 buffered file)
        let v5_wal_only_us = measure_median3(|| {
            let wal_p = dir.join("v5w_wal.log");
            let mut wal_w = BufWriter::with_capacity(
                64 * 1024,
                OpenOptions::new().create(true).write(true).truncate(true).open(&wal_p).unwrap(),
            );
            let mut payload = Vec::with_capacity(64);
            let mut shared_buf = Vec::with_capacity(bsz * 64);
            let t0 = Instant::now();
            for _ in 0..batches_count {
                shared_buf.clear();
                for e in &batch {
                    encode_entity_payload(e, &mut payload);
                    encode_frame(&payload, &mut shared_buf, true);
                }
                wal_w.write_all(&shared_buf).unwrap();
            }
            wal_w.flush().unwrap();
            t0.elapsed().as_nanos() as f64 / (batches_count as f64 * 1000.0)
        });

        for (mode, us) in [
            ("v4_double_encode_double_flush", v4_us),
            ("v5_single_encode_slice8_buffered", v5_single_us),
            ("v5_wal_only_deferred_checkpoint", v5_wal_only_us),
        ] {
            let ops_s = (bsz as f64) * 1_000_000.0 / us.max(1e-6);
            let sp = v4_us / us;
            println!(
                "  batch={:>3} {:<32} | {:7.2} us/batch | {:10.0} ops/s | {:5.2}x",
                bsz, mode, us, ops_s, sp
            );
            wal_rows.push(WalRow {
                batch_size: bsz,
                mode,
                us_per_batch: us,
                ops_per_sec: ops_s,
                speedup_vs_v4: sp,
            });
        }
    }

    // Compare against real APFS sync_data per 256-entity group commit
    let sync256_us = measure_median3(|| {
        let wal_p = dir.join("sync256.log");
        let mut wal_w = BufWriter::with_capacity(
            64 * 1024,
            OpenOptions::new().create(true).write(true).truncate(true).open(&wal_p).unwrap(),
        );
        let batch: Vec<Entity> = (0..256)
            .map(|i| Entity { id: i, attr: String::from("score"), val: i as u32 })
            .collect();
        let mut payload = Vec::with_capacity(64);
        let mut buf = Vec::with_capacity(256 * 64);
        let t0 = Instant::now();
        for _ in 0..15 {
            buf.clear();
            for e in &batch {
                encode_entity_payload(e, &mut payload);
                encode_frame(&payload, &mut buf, true);
            }
            wal_w.write_all(&buf).unwrap();
            wal_w.flush().unwrap();
            wal_w.get_ref().sync_data().unwrap();
        }
        t0.elapsed().as_nanos() as f64 / (15.0 * 1000.0)
    });
    println!(
        "  batch=256 sync_data (NVMe F_FULLFSYNC/barrier) : {:7.2} us/batch ({:.0} ops/s)",
        sync256_us,
        256.0 * 1_000_000.0 / sync256_us
    );

    // Part 2: CompressedWarmStore get_u32_at contention & String alloc elimination
    println!("=== CompressedWarmStore::get_u32_at Contention (500k ops/T, median of 3) ===");
    let mut map: HashMap<String, BitPackedPage> = HashMap::new();
    map.insert(String::from("score"), BitPackedPage::new(100_000));
    let spin_store = Arc::new(SafeSpinMutex::new(map));

    let mut rw_map: HashMap<String, BitPackedPage> = HashMap::new();
    rw_map.insert(String::from("score"), BitPackedPage::new(100_000));
    let rw_store = Arc::new(RwLock::new(rw_map));

    let mut lf_map: HashMap<String, BitPackedPage> = HashMap::new();
    lf_map.insert(String::from("score"), BitPackedPage::new(100_000));
    let lf_store = Arc::new(lf_map);

    let mut warm_rows = Vec::new();
    for &t in &[1usize, 4usize] {
        let ops = 500_000usize;

        let run_spin = || {
            let bar = Arc::new(Barrier::new(t));
            let t0 = Instant::now();
            thread::scope(|s| {
                let mut hs = Vec::with_capacity(t);
                for tid in 0..t {
                    let st = Arc::clone(&spin_store);
                    let b = Arc::clone(&bar);
                    hs.push(s.spawn(move || {
                        let key_slice = black_box("score");
                        let mut acc = 0u64;
                        let mut idx = tid * 131;
                        b.wait();
                        for _ in 0..ops {
                            idx = (idx + 7) % 100_000;
                            let val = st.with(|m| {
                                m.get(&String::from(key_slice)).map(|p| p.get(idx))
                            });
                            acc = acc.wrapping_add(val.unwrap_or(0) as u64);
                        }
                        black_box(acc);
                    }));
                }
                for h in hs {
                    h.join().unwrap();
                }
            });
            (t * ops) as f64 / t0.elapsed().as_secs_f64() / 1e6
        };

        let run_rw = || {
            let bar = Arc::new(Barrier::new(t));
            let t0 = Instant::now();
            thread::scope(|s| {
                let mut hs = Vec::with_capacity(t);
                for tid in 0..t {
                    let st = Arc::clone(&rw_store);
                    let b = Arc::clone(&bar);
                    hs.push(s.spawn(move || {
                        let key_slice = black_box("score");
                        let mut acc = 0u64;
                        let mut idx = tid * 131;
                        b.wait();
                        for _ in 0..ops {
                            idx = (idx + 7) % 100_000;
                            let g = st.read().unwrap();
                            let val = g.get(key_slice).map(|p| p.get(idx));
                            acc = acc.wrapping_add(val.unwrap_or(0) as u64);
                        }
                        black_box(acc);
                    }));
                }
                for h in hs {
                    h.join().unwrap();
                }
            });
            (t * ops) as f64 / t0.elapsed().as_secs_f64() / 1e6
        };

        let run_lf = || {
            let bar = Arc::new(Barrier::new(t));
            let t0 = Instant::now();
            thread::scope(|s| {
                let mut hs = Vec::with_capacity(t);
                for tid in 0..t {
                    let st = Arc::clone(&lf_store);
                    let b = Arc::clone(&bar);
                    hs.push(s.spawn(move || {
                        let key_slice = black_box("score");
                        let mut acc = 0u64;
                        let mut idx = tid * 131;
                        b.wait();
                        for _ in 0..ops {
                            idx = (idx + 7) % 100_000;
                            let val = st.get(key_slice).map(|p| p.get(idx));
                            acc = acc.wrapping_add(val.unwrap_or(0) as u64);
                        }
                        black_box(acc);
                    }));
                }
                for h in hs {
                    h.join().unwrap();
                }
            });
            (t * ops) as f64 / t0.elapsed().as_secs_f64() / 1e6
        };

        let m_spin = measure_median3(run_spin);
        let m_rw = measure_median3(run_rw);
        let m_lf = measure_median3(run_lf);

        for (mode, mops) in [
            ("v4_string_alloc_spinmutex", m_spin),
            ("v5_borrowed_str_rwlock", m_rw),
            ("v5_borrowed_str_lockfree", m_lf),
        ] {
            let ns = 1000.0 * (t as f64) / mops;
            let sp = mops / m_spin;
            println!(
                "  {}T {:<28} | {:6.2} M/s | {:6.2} ns/op | {:5.2}x",
                t, mode, mops, ns, sp
            );
            warm_rows.push(WarmRow {
                mode,
                threads: t,
                mops,
                ns_per_op: ns,
                speedup_vs_v4: sp,
            });
        }
    }

    if let Some(path) = json_path {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let mut j = String::new();
        j.push_str("{\n  \"wal_storage_bench\": [\n");
        for (i, r) in wal_rows.iter().enumerate() {
            let comma = if i + 1 < wal_rows.len() { "," } else { "" };
            j.push_str(&format!(
                "    {{\"batch_size\": {}, \"mode\": \"{}\", \"us_per_batch\": {:.3}, \"ops_per_sec\": {:.1}, \"speedup_vs_v4\": {:.2}}}{}\n",
                r.batch_size, r.mode, r.us_per_batch, r.ops_per_sec, r.speedup_vs_v4, comma
            ));
        }
        j.push_str("  ],\n");
        j.push_str(&format!(
            "  \"sync_data_batch256\": {{\"us_per_batch\": {:.3}, \"ops_per_sec\": {:.1}}},\n",
            sync256_us,
            256.0 * 1_000_000.0 / sync256_us
        ));
        j.push_str("  \"warm_store_get_u32\": [\n");
        for (i, r) in warm_rows.iter().enumerate() {
            let comma = if i + 1 < warm_rows.len() { "," } else { "" };
            j.push_str(&format!(
                "    {{\"mode\": \"{}\", \"threads\": {}, \"mops\": {:.2}, \"ns_per_op\": {:.3}, \"speedup_vs_v4\": {:.2}}}{}\n",
                r.mode, r.threads, r.mops, r.ns_per_op, r.speedup_vs_v4, comma
            ));
        }
        j.push_str("  ]\n}\n");
        fs::write(&path, j).unwrap();
        println!("Wrote JSON -> {}", path.display());
    }
}

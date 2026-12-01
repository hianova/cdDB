#![forbid(unsafe_code)]

use std::env;
use std::fs;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::Instant;

const TOTAL_ROWS: usize = 4_000_000;
const PAGE_ROWS: usize = 4_096;

struct Page {
    data: Vec<u32>,
    valid: Vec<u64>,
}

fn build_pages(dense: bool) -> Vec<Page> {
    let num_pages = TOTAL_ROWS.div_ceil(PAGE_ROWS);
    let mut pages = Vec::with_capacity(num_pages);
    for p in 0..num_pages {
        let len = (TOTAL_ROWS - p * PAGE_ROWS).min(PAGE_ROWS);
        let mut data = Vec::with_capacity(len);
        let words = len.div_ceil(64);
        let mut valid = vec![0u64; words];
        for i in 0..len {
            let g = (p * PAGE_ROWS + i) as u32;
            data.push(g.wrapping_mul(1_664_525).wrapping_add(1_013_904_223) % 1_000_000);
            let is_v = if dense { true } else { (i % 10) != 0 };
            if is_v {
                valid[i >> 6] |= 1u64 << (i & 63);
            }
        }
        pages.push(Page { data, valid });
    }
    pages
}

#[inline(never)]
fn v4_agg_all4(pages: &[Page], op_kind: u8) -> u64 {
    let mut count = 0usize;
    let mut sum = 0u64;
    let mut min_v = u32::MAX;
    let mut max_v = u32::MIN;

    for page in pages {
        let plen = page.data.len();
        let full_words = plen >> 6;
        for w in 0..full_words {
            let mut mask = page.valid[w];
            let base = w << 6;
            while mask != 0 {
                let tz = mask.trailing_zeros() as usize;
                let v = page.data[base + tz];
                count += 1;
                sum += v as u64;
                if v < min_v {
                    min_v = v;
                }
                if v > max_v {
                    max_v = v;
                }
                mask &= mask - 1;
            }
        }
        for idx in (full_words << 6)..plen {
            let w = idx >> 6;
            if ((page.valid[w] >> (idx & 63)) & 1) != 0 {
                let v = page.data[idx];
                count += 1;
                sum += v as u64;
                if v < min_v {
                    min_v = v;
                }
                if v > max_v {
                    max_v = v;
                }
            }
        }
    }

    match op_kind {
        0 => count as u64,
        1 => sum,
        _ => ((min_v as u64) << 32) | (max_v as u64),
    }
}

#[inline(never)]
fn v5_count_specialized(pages: &[Page]) -> u64 {
    let mut total = 0u64;
    for page in pages {
        let plen = page.data.len();
        let full_words = plen >> 6;
        for &w in &page.valid[..full_words] {
            total += w.count_ones() as u64;
        }
        for idx in (full_words << 6)..plen {
            total += (page.valid[idx >> 6] >> (idx & 63)) & 1;
        }
    }
    total
}

#[inline(never)]
fn v5_sum_specialized(pages: &[Page]) -> u64 {
    let mut sum = 0u64;
    for page in pages {
        let plen = page.data.len();
        let full_words = plen >> 6;
        for w in 0..full_words {
            let mask = page.valid[w];
            let base = w << 6;
            let chunk = &page.data[base..base + 64];
            if mask == u64::MAX {
                let mut s0 = 0u64;
                let mut s1 = 0u64;
                let mut s2 = 0u64;
                let mut s3 = 0u64;
                for lane in chunk.chunks_exact(4) {
                    s0 += lane[0] as u64;
                    s1 += lane[1] as u64;
                    s2 += lane[2] as u64;
                    s3 += lane[3] as u64;
                }
                sum += s0 + s1 + s2 + s3;
            } else {
                let mut m = mask;
                while m != 0 {
                    let tz = m.trailing_zeros() as usize;
                    sum += chunk[tz] as u64;
                    m &= m - 1;
                }
            }
        }
        for idx in (full_words << 6)..plen {
            if ((page.valid[idx >> 6] >> (idx & 63)) & 1) != 0 {
                sum += page.data[idx] as u64;
            }
        }
    }
    sum
}

#[inline(never)]
fn v5_minmax_specialized(pages: &[Page]) -> u64 {
    let mut min_v = u32::MAX;
    let mut max_v = u32::MIN;
    for page in pages {
        let plen = page.data.len();
        let full_words = plen >> 6;
        for w in 0..full_words {
            let mask = page.valid[w];
            let base = w << 6;
            let chunk = &page.data[base..base + 64];
            if mask == u64::MAX {
                let mut mn = [u32::MAX; 4];
                let mut mx = [u32::MIN; 4];
                for lane in chunk.chunks_exact(4) {
                    mn[0] = mn[0].min(lane[0]);
                    mn[1] = mn[1].min(lane[1]);
                    mn[2] = mn[2].min(lane[2]);
                    mn[3] = mn[3].min(lane[3]);
                    mx[0] = mx[0].max(lane[0]);
                    mx[1] = mx[1].max(lane[1]);
                    mx[2] = mx[2].max(lane[2]);
                    mx[3] = mx[3].max(lane[3]);
                }
                min_v = min_v.min(mn[0].min(mn[1]).min(mn[2].min(mn[3])));
                max_v = max_v.max(mx[0].max(mx[1]).max(mx[2].max(mx[3])));
            } else {
                let mut m = mask;
                while m != 0 {
                    let tz = m.trailing_zeros() as usize;
                    let v = chunk[tz];
                    min_v = min_v.min(v);
                    max_v = max_v.max(v);
                    m &= m - 1;
                }
            }
        }
        for idx in (full_words << 6)..plen {
            if ((page.valid[idx >> 6] >> (idx & 63)) & 1) != 0 {
                let v = page.data[idx];
                min_v = min_v.min(v);
                max_v = max_v.max(v);
            }
        }
    }
    ((min_v as u64) << 32) | (max_v as u64)
}

// Reproduces column.rs:288-308 (`out.resize(len, 0)` zero-fill + second pass `+ base`)
#[inline(never)]
fn v4_filter_gt(pages: &[Page], threshold: u32, out: &mut Vec<u32>) -> usize {
    if out.len() < TOTAL_ROWS {
        out.resize(TOTAL_ROWS, 0);
    }
    let mut written = 0usize;
    for (pidx, page) in pages.iter().enumerate() {
        let mut page_written = 0usize;
        let plen = page.data.len();
        let full_words = plen >> 6;
        for w in 0..full_words {
            let mut m = page.valid[w];
            let base_w = w << 6;
            while m != 0 {
                let tz = m.trailing_zeros() as usize;
                let idx = base_w + tz;
                if page.data[idx] > threshold {
                    out[written + page_written] = idx as u32;
                    page_written += 1;
                }
                m &= m - 1;
            }
        }
        for idx in (full_words << 6)..plen {
            if ((page.valid[idx >> 6] >> (idx & 63)) & 1) != 0 && page.data[idx] > threshold {
                out[written + page_written] = idx as u32;
                page_written += 1;
            }
        }
        if pidx > 0 && page_written > 0 {
            let base = (pidx * PAGE_ROWS) as u32;
            for slot in &mut out[written..written + page_written] {
                *slot += base;
            }
        }
        written += page_written;
    }
    out.truncate(written);
    written
}

// Fused base + no 16MB zero-fill resize; branchless dense 8-elem chunk match check
#[inline(never)]
fn v5_filter_gt_fused(pages: &[Page], threshold: u32, out: &mut Vec<u32>) -> usize {
    out.clear();
    if out.capacity() < TOTAL_ROWS {
        out.reserve(TOTAL_ROWS - out.capacity());
    }
    for (pidx, page) in pages.iter().enumerate() {
        let base = (pidx * PAGE_ROWS) as u32;
        let plen = page.data.len();
        let full_words = plen >> 6;
        for w in 0..full_words {
            let mask = page.valid[w];
            let wbase = w << 6;
            let chunk = &page.data[wbase..wbase + 64];
            if mask == u64::MAX {
                let mut hit_bits = 0u64;
                for (i, &v) in chunk.iter().enumerate() {
                    if v > threshold {
                        hit_bits |= 1u64 << i;
                    }
                }
                let mut m = hit_bits;
                while m != 0 {
                    let tz = m.trailing_zeros();
                    out.push(base + (wbase as u32) + tz);
                    m &= m - 1;
                }
            } else {
                let mut m = mask;
                while m != 0 {
                    let tz = m.trailing_zeros() as usize;
                    if chunk[tz] > threshold {
                        out.push(base + (wbase + tz) as u32);
                    }
                    m &= m - 1;
                }
            }
        }
        for idx in (full_words << 6)..plen {
            if ((page.valid[idx >> 6] >> (idx & 63)) & 1) != 0 && page.data[idx] > threshold {
                out.push(base + idx as u32);
            }
        }
    }
    out.len()
}

fn measure_median3<F: FnMut() -> f64>(mut f: F) -> f64 {
    let _ = f();
    let mut s = [f(), f(), f()];
    s.sort_by(|a, b| a.total_cmp(b));
    s[1]
}

struct AggRow {
    dataset: &'static str,
    op: &'static str,
    mode: &'static str,
    ms: f64,
    gb_per_sec: f64,
    speedup_vs_v4: f64,
}

struct FilterRow {
    selectivity_pct: usize,
    mode: &'static str,
    matched: usize,
    ms: f64,
    speedup_vs_v4: f64,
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
    let dense = build_pages(true);
    let sparse90 = build_pages(false);
    let bytes_scanned = (TOTAL_ROWS * 4) as f64;
    let iters = 30usize;

    let mut agg_rows = Vec::new();
    println!("=== 4M-Row Column Aggregate Micro-Probe (16 MB, median of 3) ===");
    for (dlabel, pages) in [("dense_100pct", &dense[..]), ("valid_90pct", &sparse90[..])] {
        // Parity assert
        assert_eq!(v4_agg_all4(pages, 0), v5_count_specialized(pages));
        assert_eq!(v4_agg_all4(pages, 1), v5_sum_specialized(pages));
        assert_eq!(v4_agg_all4(pages, 2), v5_minmax_specialized(pages));

        let v4_cnt_ms = measure_median3(|| {
            let t0 = Instant::now();
            let mut acc = 0u64;
            for _ in 0..iters { acc ^= v4_agg_all4(pages, 0); }
            black_box(acc);
            t0.elapsed().as_secs_f64() * 1000.0 / iters as f64
        });
        let v5_cnt_ms = measure_median3(|| {
            let t0 = Instant::now();
            let mut acc = 0u64;
            for _ in 0..(iters * 4) { acc ^= v5_count_specialized(pages); }
            black_box(acc);
            t0.elapsed().as_secs_f64() * 1000.0 / (iters * 4) as f64
        });
        let v4_sum_ms = measure_median3(|| {
            let t0 = Instant::now();
            let mut acc = 0u64;
            for _ in 0..iters { acc ^= v4_agg_all4(pages, 1); }
            black_box(acc);
            t0.elapsed().as_secs_f64() * 1000.0 / iters as f64
        });
        let v5_sum_ms = measure_median3(|| {
            let t0 = Instant::now();
            let mut acc = 0u64;
            for _ in 0..iters { acc ^= v5_sum_specialized(pages); }
            black_box(acc);
            t0.elapsed().as_secs_f64() * 1000.0 / iters as f64
        });
        let v4_mm_ms = measure_median3(|| {
            let t0 = Instant::now();
            let mut acc = 0u64;
            for _ in 0..iters { acc ^= v4_agg_all4(pages, 2); }
            black_box(acc);
            t0.elapsed().as_secs_f64() * 1000.0 / iters as f64
        });
        let v5_mm_ms = measure_median3(|| {
            let t0 = Instant::now();
            let mut acc = 0u64;
            for _ in 0..iters { acc ^= v5_minmax_specialized(pages); }
            black_box(acc);
            t0.elapsed().as_secs_f64() * 1000.0 / iters as f64
        });

        for (op, v4m, v5m) in [
            ("count", v4_cnt_ms, v5_cnt_ms),
            ("sum", v4_sum_ms, v5_sum_ms),
            ("minmax", v4_mm_ms, v5_mm_ms),
        ] {
            for (mode, ms, sp) in [
                ("v4_scalar_tz_all4", v4m, 1.0),
                ("v5_specialized_dense_autovec", v5m, v4m / v5m),
            ] {
                let gbps = (bytes_scanned / 1e9) / (ms / 1000.0);
                println!(
                    "  {:<13} {:<7} {:<29} | {:6.3} ms | {:6.2} GB/s | {:6.2}x",
                    dlabel, op, mode, ms, gbps, sp
                );
                agg_rows.push(AggRow {
                    dataset: dlabel,
                    op,
                    mode,
                    ms,
                    gb_per_sec: gbps,
                    speedup_vs_v4: sp,
                });
            }
        }
    }

    let mut filter_rows = Vec::new();
    println!("=== 4M-Row Filter (filter_gt) Across Selectivities (median of 3) ===");
    for &(sel_pct, thresh) in &[(1usize, 990_000u32), (10, 900_000), (50, 500_000), (90, 100_000)] {
        let mut out_a = Vec::new();
        let mut out_b = Vec::new();
        let n_a = v4_filter_gt(&dense, thresh, &mut out_a);
        let n_b = v5_filter_gt_fused(&dense, thresh, &mut out_b);
        assert_eq!(n_a, n_b);
        assert_eq!(out_a, out_b, "filter parity failed at sel={sel_pct}%");

        let v4_ms = measure_median3(|| {
            let t0 = Instant::now();
            let mut s = 0usize;
            for _ in 0..15 {
                s ^= v4_filter_gt(&dense, thresh, &mut out_a);
            }
            black_box((s, out_a.len()));
            t0.elapsed().as_secs_f64() * 1000.0 / 15.0
        });
        let v5_ms = measure_median3(|| {
            let t0 = Instant::now();
            let mut s = 0usize;
            for _ in 0..15 {
                s ^= v5_filter_gt_fused(&dense, thresh, &mut out_b);
            }
            black_box((s, out_b.len()));
            t0.elapsed().as_secs_f64() * 1000.0 / 15.0
        });

        for (mode, ms, sp) in [
            ("v4_resize_full_plus_second_pass", v4_ms, 1.0),
            ("v5_fused_base_no_zerofill", v5_ms, v4_ms / v5_ms),
        ] {
            println!(
                "  sel={:>2}% ({:>7} rows) {:<31} | {:6.3} ms | {:5.2}x",
                sel_pct, n_a, mode, ms, sp
            );
            filter_rows.push(FilterRow {
                selectivity_pct: sel_pct,
                mode,
                matched: n_a,
                ms,
                speedup_vs_v4: sp,
            });
        }
    }

    if let Some(path) = json_path {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let mut j = String::new();
        j.push_str("{\n  \"aggregates\": [\n");
        for (i, r) in agg_rows.iter().enumerate() {
            let comma = if i + 1 < agg_rows.len() { "," } else { "" };
            j.push_str(&format!(
                "    {{\"dataset\": \"{}\", \"op\": \"{}\", \"mode\": \"{}\", \"ms\": {:.4}, \"gb_per_sec\": {:.2}, \"speedup_vs_v4\": {:.2}}}{}\n",
                r.dataset, r.op, r.mode, r.ms, r.gb_per_sec, r.speedup_vs_v4, comma
            ));
        }
        j.push_str("  ],\n  \"filter_gt\": [\n");
        for (i, r) in filter_rows.iter().enumerate() {
            let comma = if i + 1 < filter_rows.len() { "," } else { "" };
            j.push_str(&format!(
                "    {{\"selectivity_pct\": {}, \"matched\": {}, \"mode\": \"{}\", \"ms\": {:.4}, \"speedup_vs_v4\": {:.2}}}{}\n",
                r.selectivity_pct, r.matched, r.mode, r.ms, r.speedup_vs_v4, comma
            ));
        }
        j.push_str("  ]\n}\n");
        fs::write(&path, j).unwrap();
        println!("Wrote JSON -> {}", path.display());
    }
}

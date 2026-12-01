#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::env;
use std::fs;
use std::hash::{BuildHasherDefault, Hasher};
use std::hint::black_box;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

const NUM_ROWS: usize = 100_000;
const PAGE_ROWS: usize = 4096;
const MAX_THREADS: usize = 64;

#[repr(align(128))]
struct CachePadded<T>(T);

impl<T> CachePadded<T> {
    fn new(v: T) -> Self {
        Self(v)
    }
}

#[derive(Default)]
struct AHashLite(u64);

impl Hasher for AHashLite {
    #[inline(always)]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = self.0 ^ 0x517C_C1B7_2722_0A95;
        for &b in bytes {
            h = h.wrapping_add(b as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            h ^= h >> 27;
        }
        self.0 = h;
    }
    #[inline(always)]
    fn write_usize(&mut self, i: usize) {
        let mut x = (i as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        self.0 = x ^ (x >> 31);
    }
    #[inline(always)]
    fn finish(&self) -> u64 {
        self.0
    }
}

type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<AHashLite>>;

struct ColPage {
    data: Vec<u32>,
    valid: Vec<u64>,
}

impl ColPage {
    #[inline(always)]
    fn get(&self, idx: usize) -> Option<u32> {
        let block = idx >> 6;
        let bit = idx & 63;
        if block < self.valid.len() && (self.valid[block] & (1u64 << bit)) != 0 {
            self.data.get(idx).copied()
        } else {
            None
        }
    }
}

struct ColumnData {
    pages: Vec<Arc<ColPage>>,
}

impl ColumnData {
    #[inline(always)]
    fn get(&self, row: usize) -> Option<u32> {
        let p = row / PAGE_ROWS;
        let off = row % PAGE_ROWS;
        self.pages.get(p).and_then(|pg| pg.get(off))
    }
}

struct Snapshot {
    entity_to_row: FastMap<usize, usize>,
    dense_e2r_pages: Vec<Arc<Vec<u32>>>,
    int_cols: FastMap<String, Arc<ColumnData>>,
}

impl Snapshot {
    fn build(n: usize) -> Self {
        let mut entity_to_row = FastMap::with_capacity_and_hasher(n, Default::default());
        let num_pages = n.div_ceil(PAGE_ROWS);
        let mut dense_e2r_pages = Vec::with_capacity(num_pages);
        let mut col_pages = Vec::with_capacity(num_pages);
        for p in 0..num_pages {
            let start = p * PAGE_ROWS;
            let len = (n - start).min(PAGE_ROWS);
            let mut rp = Vec::with_capacity(len);
            let mut cp = Vec::with_capacity(len);
            for o in 0..len {
                let id = start + o;
                entity_to_row.insert(id, id);
                rp.push(id as u32);
                cp.push((id as u32).wrapping_mul(31));
            }
            dense_e2r_pages.push(Arc::new(rp));
            col_pages.push(Arc::new(ColPage {
                data: cp,
                valid: vec![u64::MAX; len.div_ceil(64)],
            }));
        }
        let mut int_cols = FastMap::with_capacity_and_hasher(8, Default::default());
        int_cols.insert(
            String::from("score"),
            Arc::new(ColumnData { pages: col_pages }),
        );
        Self {
            entity_to_row,
            dense_e2r_pages,
            int_cols,
        }
    }

    #[inline(always)]
    fn dense_row(&self, eid: usize) -> Option<usize> {
        let p = eid / PAGE_ROWS;
        let off = eid % PAGE_ROWS;
        let r = *self.dense_e2r_pages.get(p)?.get(off)?;
        if r == u32::MAX { None } else { Some(r as usize) }
    }
}

struct QsbrModel {
    global_epoch: CachePadded<AtomicU64>,
    slots: Vec<CachePadded<AtomicU64>>,
    snap_epoch_ptr: CachePadded<AtomicU64>,
}

impl QsbrModel {
    fn new() -> Self {
        Self {
            global_epoch: CachePadded::new(AtomicU64::new(2)),
            slots: (0..MAX_THREADS)
                .map(|_| CachePadded::new(AtomicU64::new(0)))
                .collect(),
            snap_epoch_ptr: CachePadded::new(AtomicU64::new(1)),
        }
    }

    #[inline(always)]
    fn register(&self) -> usize {
        for (i, sl) in self.slots.iter().enumerate() {
            if sl
                .0
                .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return i;
            }
        }
        panic!("slots full");
    }

    #[inline(always)]
    fn unregister(&self, idx: usize) {
        self.slots[idx].0.store(0, Ordering::Release);
    }

    #[inline(always)]
    fn pin(&self, idx: usize) {
        let ep = self.global_epoch.0.load(Ordering::Acquire);
        self.slots[idx].0.store(ep, Ordering::SeqCst);
    }

    #[inline(always)]
    fn unpin(&self, idx: usize) {
        self.slots[idx].0.store(1, Ordering::Release);
    }
}

#[derive(Copy, Clone)]
enum QueryMode {
    V4PointReregisterQsbr,
    V4Batch64PerNodeStrHash,
    V5Batch64HoistedColRef,
    V5Batch64DenseDirect,
}

impl QueryMode {
    fn label(self) -> &'static str {
        match self {
            Self::V4PointReregisterQsbr => "v4_point_reregister_qsbr",
            Self::V4Batch64PerNodeStrHash => "v4_batch64_per_node_str_hash",
            Self::V5Batch64HoistedColRef => "v5_batch64_hoisted_col_ref",
            Self::V5Batch64DenseDirect => "v5_batch64_dense_direct",
        }
    }
}

#[inline(always)]
fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn percentile_ns(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    sorted[((sorted.len() as f64) * pct).min((sorted.len() - 1) as f64) as usize]
}

struct QueryRow {
    mode: &'static str,
    threads: usize,
    mqps: f64,
    ns_per_query: f64,
    p99_ns: u64,
}

fn run_once(
    mode: QueryMode,
    threads: usize,
    batches_per_thread: usize,
    snap: &Arc<Snapshot>,
    qsbr: &Arc<QsbrModel>,
) -> QueryRow {
    let bar = Arc::new(Barrier::new(threads));
    let mut all_lats = Vec::with_capacity(threads * (batches_per_thread / 16 + 1));

    let start = Instant::now();
    thread::scope(|s| {
        let mut hs = Vec::with_capacity(threads);
        for tid in 0..threads {
            let sn = Arc::clone(snap);
            let q = Arc::clone(qsbr);
            let b = Arc::clone(&bar);
            hs.push(s.spawn(move || {
                let mut rng = 0x517C_C1B7_2722_0A95u64 ^ ((tid as u64 + 1) * 0x9E37_79B9);
                let mut sum = 0u64;
                let mut lats = Vec::with_capacity(batches_per_thread / 16 + 1);
                let persistent_slot = if matches!(mode, QueryMode::V4PointReregisterQsbr) {
                    None
                } else {
                    Some(q.register())
                };
                let attr = black_box("score");

                b.wait();
                for bi in 0..batches_per_thread {
                    let t0 = if (bi & 15) == 0 {
                        Some(Instant::now())
                    } else {
                        None
                    };
                    match mode {
                        QueryMode::V4PointReregisterQsbr => {
                            for _ in 0..64 {
                                let eid = (xorshift64(&mut rng) as usize) % NUM_ROWS;
                                let idx = q.register();
                                q.pin(idx);
                                let _ = q.snap_epoch_ptr.0.load(Ordering::Acquire);
                                if let Some(&row) = sn.entity_to_row.get(&eid)
                                    && let Some(col) = sn.int_cols.get(attr)
                                    && let Some(v) = col.get(row)
                                {
                                    sum = sum.wrapping_add(v as u64);
                                }
                                q.unpin(idx);
                                q.unregister(idx);
                            }
                        }
                        QueryMode::V4Batch64PerNodeStrHash => {
                            let idx = persistent_slot.unwrap();
                            q.pin(idx);
                            for _ in 0..64 {
                                let eid = (xorshift64(&mut rng) as usize) % NUM_ROWS;
                                let _ = q.snap_epoch_ptr.0.load(Ordering::Acquire);
                                if let Some(&row) = sn.entity_to_row.get(&eid)
                                    && let Some(col) = sn.int_cols.get(attr)
                                    && let Some(v) = col.get(row)
                                {
                                    sum = sum.wrapping_add(v as u64);
                                }
                            }
                            q.unpin(idx);
                        }
                        QueryMode::V5Batch64HoistedColRef => {
                            let idx = persistent_slot.unwrap();
                            q.pin(idx);
                            let _ = q.snap_epoch_ptr.0.load(Ordering::Acquire);
                            let col = sn.int_cols.get(attr).unwrap();
                            for _ in 0..64 {
                                let eid = (xorshift64(&mut rng) as usize) % NUM_ROWS;
                                if let Some(&row) = sn.entity_to_row.get(&eid)
                                    && let Some(v) = col.get(row)
                                {
                                    sum = sum.wrapping_add(v as u64);
                                }
                            }
                            q.unpin(idx);
                        }
                        QueryMode::V5Batch64DenseDirect => {
                            let idx = persistent_slot.unwrap();
                            q.pin(idx);
                            let _ = q.snap_epoch_ptr.0.load(Ordering::Acquire);
                            let col = sn.int_cols.get(attr).unwrap();
                            for _ in 0..64 {
                                let eid = (xorshift64(&mut rng) as usize) % NUM_ROWS;
                                if let Some(row) = sn.dense_row(eid)
                                    && let Some(v) = col.get(row)
                                {
                                    sum = sum.wrapping_add(v as u64);
                                }
                            }
                            q.unpin(idx);
                        }
                    }
                    if let Some(ts) = t0 {
                        // ns per single query inside the 64-query batch
                        lats.push(ts.elapsed().as_nanos() as u64 / 64);
                    }
                }
                if let Some(idx) = persistent_slot {
                    q.unregister(idx);
                }
                black_box(sum);
                lats
            }));
        }
        for h in hs {
            all_lats.extend(h.join().unwrap());
        }
    });
    let elapsed = start.elapsed();
    let total_q = (threads * batches_per_thread * 64) as f64;
    all_lats.sort_unstable();
    QueryRow {
        mode: mode.label(),
        threads,
        mqps: total_q / elapsed.as_secs_f64() / 1e6,
        ns_per_query: elapsed.as_nanos() as f64 / total_q,
        p99_ns: percentile_ns(&all_lats, 0.99),
    }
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
    let snap = Arc::new(Snapshot::build(NUM_ROWS));
    let qsbr = Arc::new(QsbrModel::new());
    let mut rows = Vec::new();

    println!("=== cdDB Query Hotpath Breakdown (100K rows, batch=64, median of 3) ===");
    for &t in &[1usize, 4usize, 8usize] {
        for mode in [
            QueryMode::V4PointReregisterQsbr,
            QueryMode::V4Batch64PerNodeStrHash,
            QueryMode::V5Batch64HoistedColRef,
            QueryMode::V5Batch64DenseDirect,
        ] {
            let batches = match mode {
                QueryMode::V4PointReregisterQsbr => 8_000,
                _ => 40_000,
            };
            let _ = run_once(mode, t, batches / 4, &snap, &qsbr);
            let mut trials = vec![
                run_once(mode, t, batches, &snap, &qsbr),
                run_once(mode, t, batches, &snap, &qsbr),
                run_once(mode, t, batches, &snap, &qsbr),
            ];
            trials.sort_by(|a, b| a.mqps.total_cmp(&b.mqps));
            let r = trials.swap_remove(1);
            println!(
                "  {}T {:<28} | {:7.2} M QPS | {:6.2} ns/q | P99={:4} ns/q",
                r.threads, r.mode, r.mqps, r.ns_per_query, r.p99_ns
            );
            rows.push(r);
        }
    }

    if let Some(path) = json_path {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let mut j = String::new();
        j.push_str("{\n  \"results\": [\n");
        for (i, r) in rows.iter().enumerate() {
            let comma = if i + 1 < rows.len() { "," } else { "" };
            j.push_str(&format!(
                "    {{\"mode\": \"{}\", \"threads\": {}, \"mqps\": {:.2}, \"ns_per_query\": {:.3}, \"p99_ns\": {}}}{}\n",
                r.mode, r.threads, r.mqps, r.ns_per_query, r.p99_ns, comma
            ));
        }
        j.push_str("  ]\n}\n");
        fs::write(&path, j).unwrap();
        println!("Wrote JSON -> {}", path.display());
    }
}

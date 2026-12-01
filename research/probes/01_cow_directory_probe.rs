#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::env;
use std::fs;
use std::hash::{BuildHasherDefault, Hasher};
use std::hint::black_box;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

const PAGE_ROWS: usize = 4096;
const SHARDS: usize = 256;

#[derive(Default)]
struct FastHasher(u64);

impl Hasher for FastHasher {
    #[inline(always)]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = (self.0 ^ (b as u64)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        }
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

type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<FastHasher>>;

#[derive(Clone)]
struct ColPage {
    data: Vec<u32>,
    valid: Vec<u64>,
}

impl ColPage {
    fn filled(len: usize) -> Self {
        Self {
            data: (0..len).map(|i| i as u32).collect(),
            valid: vec![u64::MAX; len.div_ceil(64)],
        }
    }

    #[inline(always)]
    fn set(&mut self, idx: usize, v: u32) {
        if idx >= self.data.len() {
            self.data.resize(idx + 1, 0);
            self.valid.resize((idx + 1).div_ceil(64), 0);
        }
        self.data[idx] = v;
        self.valid[idx >> 6] |= 1u64 << (idx & 63);
    }
}

struct MonolithicState {
    entity_to_row: FastMap<usize, usize>,
    row_to_entity: Vec<Option<usize>>,
    disk_index: FastMap<usize, (u64, usize)>,
    pages: Vec<Arc<ColPage>>,
}

impl MonolithicState {
    fn new(n: usize) -> Self {
        let mut entity_to_row = FastMap::with_capacity_and_hasher(n, Default::default());
        let mut row_to_entity = Vec::with_capacity(n + 1024);
        let mut disk_index = FastMap::with_capacity_and_hasher(n, Default::default());
        for i in 0..n {
            entity_to_row.insert(i, i);
            row_to_entity.push(Some(i));
            disk_index.insert(i, (i as u64 * 64, 64));
        }
        let num_pages = n.div_ceil(PAGE_ROWS);
        let mut pages = Vec::with_capacity(num_pages);
        for p in 0..num_pages {
            let len = if p + 1 == num_pages {
                n - p * PAGE_ROWS
            } else {
                PAGE_ROWS
            };
            pages.push(Arc::new(ColPage::filled(len)));
        }
        Self {
            entity_to_row,
            row_to_entity,
            disk_index,
            pages,
        }
    }
}

struct ShardedState {
    entity_shards: Vec<Arc<FastMap<usize, usize>>>,
    disk_shards: Vec<Arc<FastMap<usize, (u64, usize)>>>,
    row_pages: Vec<Arc<Vec<Option<usize>>>>,
    pages: Vec<Arc<ColPage>>,
    next_row: usize,
}

impl ShardedState {
    fn new(n: usize) -> Self {
        let mut es: Vec<FastMap<usize, usize>> = (0..SHARDS)
            .map(|_| FastMap::with_capacity_and_hasher(n / SHARDS + 16, Default::default()))
            .collect();
        let mut ds: Vec<FastMap<usize, (u64, usize)>> = (0..SHARDS)
            .map(|_| FastMap::with_capacity_and_hasher(n / SHARDS + 16, Default::default()))
            .collect();
        for i in 0..n {
            let sh = i & (SHARDS - 1);
            es[sh].insert(i, i);
            ds[sh].insert(i, (i as u64 * 64, 64));
        }
        let num_pages = n.div_ceil(PAGE_ROWS);
        let mut row_pages = Vec::with_capacity(num_pages);
        let mut pages = Vec::with_capacity(num_pages);
        for p in 0..num_pages {
            let start = p * PAGE_ROWS;
            let len = (n - start).min(PAGE_ROWS);
            let rp: Vec<Option<usize>> = (0..len).map(|off| Some(start + off)).collect();
            row_pages.push(Arc::new(rp));
            pages.push(Arc::new(ColPage::filled(len)));
        }
        Self {
            entity_shards: es.into_iter().map(Arc::new).collect(),
            disk_shards: ds.into_iter().map(Arc::new).collect(),
            row_pages,
            pages,
            next_row: n,
        }
    }
}

struct DensePagedState {
    e2r_pages: Vec<Arc<Vec<u32>>>,
    disk_pages: Vec<Arc<Vec<(u64, u32)>>>,
    col_pages: Vec<Arc<ColPage>>,
    next_row: usize,
}

impl DensePagedState {
    fn new(n: usize) -> Self {
        let num_pages = n.div_ceil(PAGE_ROWS);
        let mut e2r_pages = Vec::with_capacity(num_pages);
        let mut disk_pages = Vec::with_capacity(num_pages);
        let mut col_pages = Vec::with_capacity(num_pages);
        for p in 0..num_pages {
            let start = p * PAGE_ROWS;
            let len = (n - start).min(PAGE_ROWS);
            let mut ep_vec = vec![u32::MAX; PAGE_ROWS];
            let mut dp_vec = vec![(0u64, 0u32); PAGE_ROWS];
            for o in 0..len {
                ep_vec[o] = (start + o) as u32;
                dp_vec[o] = (((start + o) as u64) * 64, 64u32);
            }
            e2r_pages.push(Arc::new(ep_vec));
            disk_pages.push(Arc::new(dp_vec));
            col_pages.push(Arc::new(ColPage::filled(len)));
        }
        Self {
            e2r_pages,
            disk_pages,
            col_pages,
            next_row: n,
        }
    }
}

fn measure_median3<F: FnMut() -> f64>(mut f: F) -> f64 {
    let _ = f(); // warmup
    let mut s = [f(), f(), f()];
    s.sort_by(|a, b| a.total_cmp(b));
    s[1]
}

struct CowRow {
    rows: usize,
    mode: &'static str,
    op_kind: &'static str,
    us_per_commit: f64,
    commits_per_sec: f64,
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
    let sizes = [1_000usize, 10_000, 100_000, 500_000];
    let mut results = Vec::new();

    println!("=== cdDB Single-Row CoW Commit Cliff vs Table Size (median of 3) ===");
    for &n in &sizes {
        let mono_iters = match n {
            1_000 => 400,
            10_000 => 60,
            100_000 => 10,
            _ => 4,
        };
        let fast_iters = match n {
            1_000 => 20_000,
            10_000 => 10_000,
            100_000 => 5_000,
            _ => 2_000,
        };

        // 1. v4 monolithic clone on update existing entity
        let v4_upd_us = measure_median3(|| {
            let st = MonolithicState::new(n);
            let mut active_snap = Arc::new((
                st.entity_to_row.clone(),
                st.row_to_entity.clone(),
                st.disk_index.clone(),
                st.pages.clone(),
            ));
            let t0 = Instant::now();
            for i in 0..mono_iters {
                let eid = (i * 7919) % n;
                let mut e2r = active_snap.0.clone();
                let mut r2e = active_snap.1.clone();
                let mut didx = active_snap.2.clone();
                let row = *e2r.get(&eid).unwrap();
                e2r.insert(eid, row);
                r2e[row] = Some(eid);
                didx.insert(eid, (i as u64, 64));
                let mut pages = active_snap.3.clone();
                let p = row / PAGE_ROWS;
                let off = row % PAGE_ROWS;
                Arc::make_mut(&mut pages[p]).set(off, i as u32);
                active_snap = Arc::new((e2r, r2e, didx, pages));
            }
            black_box(&active_snap);
            t0.elapsed().as_nanos() as f64 / (mono_iters as f64 * 1000.0)
        });

        // 2. v4 monolithic clone on insert new entity
        let v4_ins_us = measure_median3(|| {
            let mut st = MonolithicState::new(n);
            let mut pages = st.pages.clone();
            let t0 = Instant::now();
            for i in 0..mono_iters {
                let eid = n + i;
                let mut e2r = st.entity_to_row.clone();
                let mut r2e = st.row_to_entity.clone();
                let mut didx = st.disk_index.clone();
                let row = r2e.len();
                r2e.push(Some(eid));
                e2r.insert(eid, row);
                didx.insert(eid, (i as u64, 64));
                let p = row / PAGE_ROWS;
                let off = row % PAGE_ROWS;
                while pages.len() <= p {
                    pages.push(Arc::new(ColPage::filled(0)));
                }
                let mut new_pages = pages.clone();
                Arc::make_mut(&mut new_pages[p]).set(off, i as u32);
                st.entity_to_row = e2r;
                st.row_to_entity = r2e;
                st.disk_index = didx;
                pages = new_pages;
            }
            black_box((&st.entity_to_row, &pages));
            t0.elapsed().as_nanos() as f64 / (mono_iters as f64 * 1000.0)
        });

        // 3. v5 skip dir clone on update existing entity (only 16 KB page CoW)
        let v5_upd_us = measure_median3(|| {
            let mut st = MonolithicState::new(n);
            let mut live_snap_pages = st.pages.clone();
            let t0 = Instant::now();
            for i in 0..fast_iters {
                let eid = (i * 7919) % n;
                let row = *st.entity_to_row.get(&eid).unwrap();
                let p = row / PAGE_ROWS;
                let off = row % PAGE_ROWS;
                // Only CoW the touched page; directory unchanged!
                let mut new_page = (*live_snap_pages[p]).clone();
                new_page.set(off, i as u32);
                st.pages[p] = Arc::new(new_page);
                live_snap_pages[p] = Arc::clone(&st.pages[p]);
            }
            black_box(&live_snap_pages);
            t0.elapsed().as_nanos() as f64 / (fast_iters as f64 * 1000.0)
        });

        // 4. v5 sharded Arc dir (256 shards) on insert new entity
        let v5_sharded_ins_us = measure_median3(|| {
            let mut st = ShardedState::new(n);
            let mut active = (
                st.entity_shards.clone(),
                st.disk_shards.clone(),
                st.row_pages.clone(),
                st.pages.clone(),
            );
            let t0 = Instant::now();
            for i in 0..fast_iters.min(2_000) {
                let eid = n + i;
                let sh = eid & (SHARDS - 1);
                let row = st.next_row;
                st.next_row += 1;
                let p = row / PAGE_ROWS;
                let off = row % PAGE_ROWS;

                let mut sh_e = (*active.0[sh]).clone();
                sh_e.insert(eid, row);
                active.0[sh] = Arc::new(sh_e);

                let mut sh_d = (*active.1[sh]).clone();
                sh_d.insert(eid, (i as u64, 64));
                active.1[sh] = Arc::new(sh_d);

                while active.2.len() <= p {
                    active.2.push(Arc::new(Vec::with_capacity(PAGE_ROWS)));
                    active.3.push(Arc::new(ColPage::filled(0)));
                }
                let mut rp = (*active.2[p]).clone();
                if off >= rp.len() {
                    rp.resize(off + 1, None);
                }
                rp[off] = Some(eid);
                active.2[p] = Arc::new(rp);

                let mut cp = (*active.3[p]).clone();
                cp.set(off, i as u32);
                active.3[p] = Arc::new(cp);
            }
            black_box(&active);
            t0.elapsed().as_nanos() as f64 / (fast_iters.min(2_000) as f64 * 1000.0)
        });

        // 5. v5 dense paged directory on insert new entity
        let v5_dense_ins_us = measure_median3(|| {
            let mut st = DensePagedState::new(n);
            let mut active = (
                st.e2r_pages.clone(),
                st.disk_pages.clone(),
                st.col_pages.clone(),
            );
            let t0 = Instant::now();
            for i in 0..fast_iters.min(2_000) {
                let eid = n + i;
                let row = st.next_row;
                st.next_row += 1;
                let ep = eid / PAGE_ROWS;
                let eoff = eid % PAGE_ROWS;
                while active.0.len() <= ep {
                    active.0.push(Arc::new(vec![u32::MAX; PAGE_ROWS]));
                    active.1.push(Arc::new(vec![(0, 0); PAGE_ROWS]));
                }
                let mut epage = (*active.0[ep]).clone();
                epage[eoff] = row as u32;
                active.0[ep] = Arc::new(epage);

                let mut dpage = (*active.1[ep]).clone();
                dpage[eoff] = (i as u64, 64);
                active.1[ep] = Arc::new(dpage);

                let cp = row / PAGE_ROWS;
                let coff = row % PAGE_ROWS;
                while active.2.len() <= cp {
                    active.2.push(Arc::new(ColPage::filled(0)));
                }
                let mut cpage = (*active.2[cp]).clone();
                cpage.set(coff, i as u32);
                active.2[cp] = Arc::new(cpage);
            }
            black_box(&active);
            t0.elapsed().as_nanos() as f64 / (fast_iters.min(2_000) as f64 * 1000.0)
        });

        let rows_for_n = [
            ("v4_monolithic_clone_all", "update_existing", v4_upd_us, 1.0),
            ("v5_inplace_skip_dir_clone", "update_existing", v5_upd_us, v4_upd_us / v5_upd_us),
            ("v4_monolithic_clone_all", "insert_new", v4_ins_us, 1.0),
            ("v5_sharded_arc_dir_256", "insert_new", v5_sharded_ins_us, v4_ins_us / v5_sharded_ins_us),
            ("v5_paged_dense_dir", "insert_new", v5_dense_ins_us, v4_ins_us / v5_dense_ins_us),
        ];
        for (mode, op_kind, us, sp) in rows_for_n {
            let cps = 1_000_000.0 / us.max(1e-6);
            println!(
                "  N={:>6} {:<26} {:<15} | {:9.2} us/commit | {:9.0} commits/s | {:6.2}x",
                n, mode, op_kind, us, cps, sp
            );
            results.push(CowRow {
                rows: n,
                mode,
                op_kind,
                us_per_commit: us,
                commits_per_sec: cps,
                speedup_vs_v4: sp,
            });
        }
    }

    if let Some(path) = json_path {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        let mut j = String::new();
        j.push_str("{\n  \"results\": [\n");
        for (i, r) in results.iter().enumerate() {
            let comma = if i + 1 < results.len() { "," } else { "" };
            j.push_str(&format!(
                "    {{\"rows\": {}, \"mode\": \"{}\", \"op_kind\": \"{}\", \"us_per_commit\": {:.3}, \"commits_per_sec\": {:.1}, \"speedup_vs_v4\": {:.2}}}{}\n",
                r.rows, r.mode, r.op_kind, r.us_per_commit, r.commits_per_sec, r.speedup_vs_v4, comma
            ));
        }
        j.push_str("  ]\n}\n");
        fs::write(&path, j).unwrap();
        println!("Wrote JSON -> {}", path.display());
    }
}

#![forbid(unsafe_code)]

use cd_db::{
    AggregateOp, AggregateOutput, CacheConfig, CdDBDispatcher, CmpOp, ColumnData,
    ColumnarSnapshotReader, ColumnarSnapshotWriter, DictColumn, EmbeddedDb, QueryNode,
    QuerySession, StdFs, TableEngine, WalMode, WriteCommand, entity_with_int,
};
#[cfg(feature = "dualcache-ff")]
use cd_db::{CompressedWarmStore, TtlEntityCache};
use core::time::Duration;
use no_std_tool::simd::{count_gt_u32_scalar, filter_gt_u32_scalar, sum_gt_u32_scalar};
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::{Arc, Barrier, RwLock};
use std::thread;
use std::time::Instant;

fn bench_neon_columnar() {
    const N: usize = 4_000_000;
    let mut col = ColumnData::<u32>::with_capacity(N);
    let mut rng = 0x9E37_79B9_7F4A_7C15u64;
    for i in 0..N {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let v = (rng % 1000) as u32;
        if i % 8 != 0 {
            col.set(i, v);
        } else {
            col.set(i, v);
            col.clear_slot(i);
        }
    }
    let thresh = 500;

    let scalar_count_all = |c: &ColumnData<u32>| -> usize {
        c.pages()
            .iter()
            .map(|p| count_gt_u32_scalar(&p.data, &p.valid, thresh))
            .sum()
    };
    let scalar_sum_all = |c: &ColumnData<u32>| -> u64 {
        c.pages()
            .iter()
            .map(|p| sum_gt_u32_scalar(&p.data, &p.valid, thresh))
            .sum()
    };

    // Warmup & verify parity
    assert_eq!(col.count_gt(thresh), scalar_count_all(&col));
    assert_eq!(col.sum_gt(thresh), scalar_sum_all(&col));

    let iters = 20usize;
    let t0 = Instant::now();
    let mut scalar_sink = 0u64;
    for _ in 0..iters {
        scalar_sink ^= scalar_count_all(&col) as u64;
        scalar_sink ^= scalar_sum_all(&col);
    }
    let scalar_ms = t0.elapsed().as_secs_f64() * 1e3 / iters as f64;

    let t1 = Instant::now();
    let mut neon_sink = 0u64;
    for _ in 0..iters {
        neon_sink ^= col.count_gt(thresh) as u64;
        neon_sink ^= col.sum_gt(thresh);
    }
    let neon_ms = t1.elapsed().as_secs_f64() * 1e3 / iters as f64;
    assert_eq!(scalar_sink, neon_sink);

    let mut out_buf = Vec::new();
    let t2 = Instant::now();
    for _ in 0..iters {
        black_box(col.filter_gt_into(thresh, &mut out_buf));
    }
    let filter_ms = t2.elapsed().as_secs_f64() * 1e3 / iters as f64;

    let mut scalar_out = vec![0u32; 4096];
    let mut sw = 0usize;
    for p in col.pages() {
        sw += filter_gt_u32_scalar(&p.data, &p.valid, thresh, &mut scalar_out);
    }
    assert_eq!(out_buf.len(), sw);

    let gb = ((N * 4) as f64 * 2.0) / 1e9;
    println!(
        "[Bench 1] DOD Paged NEON Scan (4M u32, 2 passes): Scalar={scalar_ms:.3} ms | NEON={neon_ms:.3} ms ({:.2} GB/s, {:.2}x) | NEON filter_gt={filter_ms:.3} ms",
        gb / (neon_ms / 1e3),
        scalar_ms / neon_ms,
    );

    let t_cnt = Instant::now();
    let mut agg_cnt = 0usize;
    for _ in 0..iters {
        if let Some(AggregateOutput::Count(c)) = col.aggregate(AggregateOp::Count) {
            agg_cnt = black_box(c);
        }
    }
    let agg_cnt_ms = t_cnt.elapsed().as_secs_f64() * 1e3 / iters as f64;

    let t_sum = Instant::now();
    let mut agg_sum = 0u64;
    for _ in 0..iters {
        if let Some(AggregateOutput::Sum(s)) = col.aggregate(AggregateOp::Sum) {
            agg_sum = black_box(s);
        }
    }
    let agg_sum_ms = t_sum.elapsed().as_secs_f64() * 1e3 / iters as f64;

    let t_min = Instant::now();
    let mut agg_min = 0u32;
    for _ in 0..iters {
        if let Some(AggregateOutput::Min(m)) = col.aggregate(AggregateOp::Min) {
            agg_min = black_box(m);
        }
    }
    let agg_min_ms = t_min.elapsed().as_secs_f64() * 1e3 / iters as f64;

    let t_max = Instant::now();
    let mut agg_max = 0u32;
    for _ in 0..iters {
        if let Some(AggregateOutput::Max(m)) = col.aggregate(AggregateOp::Max) {
            agg_max = black_box(m);
        }
    }
    let agg_max_ms = t_max.elapsed().as_secs_f64() * 1e3 / iters as f64;

    println!(
        "[Bench 1b] 4M u32 Aggregates (87.5% valid): Count={agg_cnt_ms:.4} ms ({agg_cnt}) | Sum={agg_sum_ms:.3} ms ({agg_sum}) | Min={agg_min_ms:.3} ms ({agg_min}) | Max={agg_max_ms:.3} ms ({agg_max})"
    );
}

fn bench_rcu_batch_queries() {
    const ROWS: usize = 4_096;
    const OPS_PER_THREAD: usize = 500_000;
    const BATCH: usize = 64;

    let mut db = CdDBDispatcher::<64>::new_memory(
        "bench_rcu",
        CacheConfig { daemon_mode: false },
    );
    let tx = db.register_partition_with_wal("hot", WalMode::Noop).unwrap();
    let entities: Vec<_> = (0..ROWS)
        .map(|i| entity_with_int(i, "score", (i as u32).wrapping_mul(7)))
        .collect();
    tx.send(WriteCommand::BatchInsert(entities)).unwrap();
    tx.flush().unwrap();

    let table = db.partition_table("hot").unwrap();
    let mut map = HashMap::with_capacity(ROWS);
    for i in 0..ROWS {
        map.insert(i, (i as u32).wrapping_mul(7));
    }
    let rw = Arc::new(RwLock::new(map));

    for threads in [1usize, 4, 8] {
        // RwLock baseline
        let bar_rw = Arc::new(Barrier::new(threads));
        let t_rw = Instant::now();
        thread::scope(|s| {
            for tid in 0..threads {
                let m = Arc::clone(&rw);
                let b = Arc::clone(&bar_rw);
                s.spawn(move || {
                    let mut rng = 0x1234_5678_u64 ^ (tid as u64 + 1).wrapping_mul(0x9E37_79B9);
                    b.wait();
                    for _ in 0..OPS_PER_THREAD {
                        rng ^= rng << 13;
                        rng ^= rng >> 7;
                        rng ^= rng << 17;
                        let eid = (rng as usize) & (ROWS - 1);
                        let g = m.read().unwrap();
                        black_box(g.get(&eid).copied());
                    }
                });
            }
        });
        let rw_mqps = (threads * OPS_PER_THREAD) as f64 / t_rw.elapsed().as_secs_f64() / 1e6;

        // cdDB wait-free single-pin batch queries (64 Gets per QSBR pin)
        let bar_cd = Arc::new(Barrier::new(threads));
        let t_cd = Instant::now();
        thread::scope(|s| {
            for tid in 0..threads {
                let tbl = Arc::clone(&table);
                let b = Arc::clone(&bar_cd);
                s.spawn(move || {
                    let mut part = tbl.collector().domain().register().unwrap();
                    let mut rng = 0x1234_5678_u64 ^ (tid as u64 + 1).wrapping_mul(0x9E37_79B9);
                    let mut nodes = Vec::with_capacity(BATCH);
                    b.wait();
                    for _ in 0..(OPS_PER_THREAD / BATCH) {
                        nodes.clear();
                        for _ in 0..BATCH {
                            rng ^= rng << 13;
                            rng ^= rng >> 7;
                            rng ^= rng << 17;
                            let eid = (rng as usize) & (ROWS - 1);
                            nodes.push(QueryNode::Get {
                                entity_id: eid,
                                attr: "score",
                            });
                        }
                        let mut sess = QuerySession::new(&mut part, &tbl);
                        sess.execute_batch(&nodes, |res| {
                            black_box(res);
                        });
                    }
                });
            }
        });
        let cd_mqps = (threads * OPS_PER_THREAD) as f64 / t_cd.elapsed().as_secs_f64() / 1e6;
        println!(
            "[Bench 2] Wait-Free Batch Query ({threads}T, 64/pin): RwLock={rw_mqps:6.2} M QPS | cdDB={cd_mqps:6.2} M QPS ({:.2}x)",
            cd_mqps / rw_mqps
        );
    }
}

fn bench_cold_vs_dualcache_and_wal() {
    let tmp = std::env::temp_dir().join(format!("cddb_v3_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let path_str = tmp.to_string_lossy().into_owned();

    // 1. WAL Sync vs AsyncGroupCommit throughput
    let sync_dir = format!("{path_str}/wal_sync");
    let sync_db = EmbeddedDb::<16>::open(&sync_dir, WalMode::Sync).unwrap();
    let t_sync = Instant::now();
    for id in 0..200usize {
        sync_db
            .insert_entity(entity_with_int(id, "k", id as u32))
            .unwrap();
    }
    let sync_ops = 200.0 / t_sync.elapsed().as_secs_f64();

    let async_dir = format!("{path_str}/wal_async");
    let async_db = EmbeddedDb::<16>::open(
        &async_dir,
        WalMode::AsyncGroupCommit(Duration::from_millis(2)),
    )
    .unwrap();
    let t_async = Instant::now();
    for id in 0..5_000usize {
        async_db
            .insert_entity(entity_with_int(id, "k", id as u32))
            .unwrap();
    }
    async_db.sync().unwrap();
    let async_ops = 5_000.0 / t_async.elapsed().as_secs_f64();

    println!(
        "[Bench 3] Embedded WAL Throughput: Sync={sync_ops:7.0} ops/s | AsyncGroupCommit={async_ops:9.0} ops/s ({:.1}x)",
        async_ops / sync_ops
    );

    // 2. Cold Disk Storage read vs DualCacheFF v3 Hot Tier
    let cold_id = 42usize;
    let _ = async_db.evict_cold(cold_id).unwrap();
    let iters_cold = 2_000usize;
    let t_cold = Instant::now();
    for _ in 0..iters_cold {
        black_box(async_db.storage().read_entity(cold_id));
    }
    let cold_ns = t_cold.elapsed().as_nanos() as f64 / iters_cold as f64;

    let cache_h = async_db.cold_cache().register_thread();
    // Promote via 2nd-hit SIEVE TLS promotion, then measure DualCacheFF L1/T0 hit latency.
    black_box(async_db.get_entity_tiered(cold_id, &cache_h));
    black_box(async_db.get_entity_tiered(cold_id, &cache_h));
    let iters_hot = 200_000usize;
    let t_hot = Instant::now();
    for _ in 0..iters_hot {
        black_box(async_db.get_entity_tiered(cold_id, &cache_h));
    }
    let hot_ns = t_hot.elapsed().as_nanos() as f64 / iters_hot as f64;
    let t_hot_with = Instant::now();
    for _ in 0..iters_hot {
        black_box(async_db.get_entity_tiered_with(cold_id, &cache_h, |e| e.entity_id));
    }
    let hot_with_ns = t_hot_with.elapsed().as_nanos() as f64 / iters_hot as f64;
    println!(
        "[Bench 4] Cold Storage vs DualCacheFF v6 Tiering: Disk={cold_ns:7.1} ns/op | Promoted DualCacheFF={hot_ns:5.1} ns/op (get_with={hot_with_ns:4.1} ns/op, {:.1}x faster)",
        cold_ns / hot_with_ns
    );

    drop(cache_h);
    drop(async_db);
    drop(sync_db);
    let _ = std::fs::remove_dir_all(&tmp);
}

fn bench_daemon_cluster_ablation() {
    const PARTITIONS: usize = 4;
    const WRITES_PER_WRITER: usize = 4_000;
    const READS_PER_READER: usize = 100_000;

    let tmp_base = std::env::temp_dir().join(format!("cddb_daemon_ablation_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_base);

    for (label, daemon_mode) in [
        ("Unified (daemon_mode=false)", false),
        ("Dual-Daemon (daemon_mode=true)", true),
    ] {
        let dir = tmp_base.join(if daemon_mode { "dual" } else { "unified" });
        let dir_str = dir.to_string_lossy().into_owned();
        let mut db = CdDBDispatcher::<64>::new_std(&dir_str, CacheConfig { daemon_mode });
        let mut writers = Vec::with_capacity(PARTITIONS);
        let mut part_names = Vec::with_capacity(PARTITIONS);
        for p in 0..PARTITIONS {
            let pname = format!("p{p}");
            let tx = db
                .register_partition_with_wal(&pname, WalMode::AsyncGroupCommit(Duration::from_millis(2)))
                .unwrap();
            // Seed baseline hot entities + evict some cold into disk for DualCacheFF exercise.
            for k in 0..128 {
                tx.send(WriteCommand::Insert(entity_with_int(k, "val", k as u32)))
                    .unwrap();
            }
            tx.flush().unwrap();
            for k in 0..64 {
                let _ = db.evict_cold(&pname, k);
            }
            writers.push(tx);
            part_names.push(pname);
        }

        let bg_threads = db.background_thread_count();
        let barrier = Arc::new(Barrier::new(PARTITIONS * 2));
        let start = Instant::now();
        let mut flush_lats = Vec::with_capacity(PARTITIONS * 32);

        thread::scope(|s| {
            let mut w_handles = Vec::with_capacity(PARTITIONS);
            for (p, tx) in writers.iter().enumerate() {
                let b = Arc::clone(&barrier);
                w_handles.push(s.spawn(move || {
                    let mut lats = Vec::with_capacity(64);
                    b.wait();
                    for i in 0..WRITES_PER_WRITER {
                        let eid = 200 + (p * WRITES_PER_WRITER) + i;
                        tx.send(WriteCommand::Insert(entity_with_int(eid, "val", i as u32)))
                            .unwrap();
                        if (i & 255) == 255 {
                            let tf = Instant::now();
                            tx.flush().unwrap();
                            lats.push(tf.elapsed().as_micros() as u64);
                        }
                    }
                    tx.flush().unwrap();
                    lats
                }));
            }
            for pname in &part_names {
                let db_ref = &db;
                let b = Arc::clone(&barrier);
                s.spawn(move || {
                    let ch = db_ref.cold_cache().register_thread();
                    let mut rng = 0xCAFE_BABE_1234_5678u64;
                    b.wait();
                    for op in 0..READS_PER_READER {
                        rng ^= rng << 13;
                        rng ^= rng >> 7;
                        rng ^= rng << 17;
                        if (op & 3) == 0 {
                            // Exercise cold-tier DualCacheFF promotion path
                            let cold_eid = (rng as usize) & 63;
                            black_box(db_ref.get_entity_tiered(pname, cold_eid, &ch));
                        } else {
                            // Wait-free in-memory RCU lookup
                            let hot_eid = 64 + ((rng as usize) & 63);
                            db_ref.execute_batch(
                                pname,
                                &[QueryNode::Get {
                                    entity_id: hot_eid,
                                    attr: "val",
                                }],
                                |r| {
                                    black_box(r);
                                },
                            );
                        }
                    }
                });
            }
            for wh in w_handles {
                flush_lats.extend(wh.join().unwrap());
            }
        });

        let elapsed = start.elapsed().as_secs_f64();
        let write_ops_s = (PARTITIONS * WRITES_PER_WRITER) as f64 / elapsed;
        let read_mqps = (PARTITIONS * READS_PER_READER) as f64 / elapsed / 1e6;
        flush_lats.sort_unstable();
        let p50_us = flush_lats.get(flush_lats.len() / 2).copied().unwrap_or(0);
        let p99_us = flush_lats
            .get(((flush_lats.len() as f64 * 0.99) as usize).min(flush_lats.len().saturating_sub(1)))
            .copied()
            .unwrap_or(0);

        let metrics = db.metrics();
        println!(
            "[Bench 5] {label}: bg_threads={bg_threads} | reads={read_mqps:6.2} M QPS | writes={write_ops_s:8.0} ops/s | flush P50={p50_us}us P99={p99_us}us | cache_hits={}",
            metrics.cache_hits
        );
    }

    let _ = std::fs::remove_dir_all(&tmp_base);
}

fn bench_paged_1m_cow() {
    const ROWS: usize = 1_000_000;
    let mut col = ColumnData::<u32>::with_capacity(ROWS);
    for i in 0..ROWS {
        col.push((i as u32).wrapping_mul(3));
    }
    let pages_before: Vec<_> = col.pages().to_vec();
    let total_pages = pages_before.len();

    let t0 = Instant::now();
    let mut cur = col;
    for step in 0..200usize {
        // Clone column snapshot (Arc bump over 245 pages) & CoW-mutate 1 row on page 0.
        let mut next = cur.clone();
        next.set(step, step as u32 + 100);
        cur = next;
    }
    let us_per_update = t0.elapsed().as_secs_f64() * 1e6 / 200.0;
    let shared_pages = pages_before
        .iter()
        .zip(cur.pages().iter())
        .filter(|(a, b)| Arc::ptr_eq(a, b))
        .count();
    println!(
        "[Bench 6] 1M-Row Paged Column CoW Update ({total_pages} pages x 4096): {us_per_update:.2} us/update | shared_untouched_pages={shared_pages}/{total_pages}"
    );
}

fn block_on_waker<F: core::future::Future>(fut: F) -> F::Output {
    use core::task::{Context, Poll, Waker};
    use std::task::Wake;

    struct ThreadWaker(thread::Thread);
    impl Wake for ThreadWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }

    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut pinned = core::pin::pin!(fut);
    loop {
        match pinned.as_mut().poll(&mut cx) {
            Poll::Ready(out) => return out,
            Poll::Pending => thread::park(),
        }
    }
}

fn bench_zero_dep_async_futures() {
    const ITERS: usize = 2_000;
    let tmp = std::env::temp_dir().join(format!("cddb_async_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let dir_str = tmp.to_string_lossy().into_owned();

    let mut db = CdDBDispatcher::<64>::new_std(&dir_str, CacheConfig::default());
    let tx = db
        .register_partition_with_wal("async_p", WalMode::AsyncGroupCommit(Duration::from_millis(2)))
        .unwrap();
    // Warm up worker thread before measuring Waker roundtrip.
    block_on_waker(tx.flush_async()).unwrap();

    let mut lats = Vec::with_capacity(ITERS);
    let t0 = Instant::now();
    for i in 0..ITERS {
        let t_one = Instant::now();
        block_on_waker(tx.commit_async(WriteCommand::Insert(entity_with_int(
            i,
            "seq",
            i as u32,
        ))))
        .unwrap();
        lats.push(t_one.elapsed().as_micros() as u64);
    }
    let elapsed = t0.elapsed().as_secs_f64();
    lats.sort_unstable();
    let p50 = lats[lats.len() / 2];
    let p99 = lats[((lats.len() as f64 * 0.99) as usize).min(lats.len() - 1)];
    let ops_s = ITERS as f64 / elapsed;
    println!(
        "[Bench 7] Zero-Dep Async Future (commit_async via core::task::Waker): {ops_s:7.0} commits/s | P50={p50}us P99={p99}us (0 tokio deps)"
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&tmp);
}

fn bench_time_scale_columnar_projection() {
    const ROWS: usize = 1_500_000;
    let terms = [
        "fracton dipole",
        "surface code",
        "causal wormhole",
        "agent skills",
        "wait-free qsbr",
        "paged cow",
    ];
    let mut event_ts = ColumnData::<u32>::with_capacity(ROWS);
    let mut term_dict = DictColumn::with_capacity(ROWS, terms.len());
    for i in 0..ROWS {
        let day = 20210101u32 + ((i as u32) % 2_000);
        event_ts.push(day);
        term_dict.push(terms[i % terms.len()]);
    }

    let tmp = std::env::temp_dir().join(format!("cddb_cdcs_bench_{}", std::process::id()));
    let _ = std::fs::create_dir_all(&tmp);
    let snap_path = tmp.join("time_radar_slice.cdcs").to_string_lossy().into_owned();
    let fs = StdFs;

    let t_save = Instant::now();
    let mut writer = ColumnarSnapshotWriter::new();
    writer.add_u32_column("event_ts", &event_ts);
    writer.add_dict_column("term", &term_dict);
    writer.write_to(&fs, &snap_path).unwrap();
    let save_ms = t_save.elapsed().as_secs_f64() * 1e3;

    let t_load = Instant::now();
    let loaded_ts = ColumnarSnapshotReader::load_u32_column(&fs, &snap_path, "event_ts").unwrap();
    let loaded_dict = ColumnarSnapshotReader::load_dict_column(&fs, &snap_path, "term").unwrap();
    let load_ms = t_load.elapsed().as_secs_f64() * 1e3;

    let cutoff = 20211101u32;
    let iters = 20usize;
    let t_le = Instant::now();
    let mut le_cnt = 0usize;
    for _ in 0..iters {
        le_cnt = black_box(loaded_ts.count_cmp(CmpOp::Le, cutoff));
    }
    let le_ms = t_le.elapsed().as_secs_f64() * 1e3 / iters as f64;
    let gb_s = ((ROWS * 4) as f64 / 1e9) / (le_ms / 1e3);

    let t_eq = Instant::now();
    let mut eq_cnt = 0usize;
    for _ in 0..iters {
        eq_cnt = black_box(loaded_dict.count_eq("causal wormhole"));
    }
    let eq_ms = t_eq.elapsed().as_secs_f64() * 1e3 / iters as f64;

    println!(
        "[Bench 8] 1.5M-Row Time-Scale Columnar Snapshot & NEON Scan: save={save_ms:.1} ms | proj_load={load_ms:.1} ms | NEON <= cut ({le_cnt} hits)={le_ms:.3} ms ({gb_s:.2} GB/s) | Dict == term ({eq_cnt} hits)={eq_ms:.3} ms"
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

#[cfg(feature = "dualcache-ff")]
fn bench_v4_ttl_and_compressed_warm() {
    let cache = Arc::new(TtlEntityCache::<16>::new(CacheConfig {
        daemon_mode: false,
    }));
    let main_h = cache.register_thread();
    for id in 0..512usize {
        let _ = cache.insert_ttl(0, Arc::new(entity_with_int(id, "tier", id as u32)), 10_000, 100, &main_h);
    }

    const THREADS: usize = 4;
    const READS_PER_THREAD: usize = 250_000;
    let barrier = Arc::new(Barrier::new(THREADS));
    let mut joins = Vec::with_capacity(THREADS);
    let t_ttl = Instant::now();
    for tid in 0..THREADS {
        let c = Arc::clone(&cache);
        let b = Arc::clone(&barrier);
        joins.push(thread::spawn(move || {
            let h = c.register_thread();
            b.wait();
            let mut hits = 0usize;
            for step in 0..READS_PER_THREAD {
                let key = (tid * 31 + step) & 511;
                if c.get_live(0, key, 200, &h).is_some() {
                    hits += 1;
                }
            }
            black_box(hits)
        }));
    }
    let total_hits: usize = joins.into_iter().map(|j| j.join().unwrap()).sum();
    let ttl_elapsed = t_ttl.elapsed().as_secs_f64();
    let ttl_mops = (THREADS * READS_PER_THREAD) as f64 / ttl_elapsed / 1e6;

    let sweep_cache = TtlEntityCache::<8>::new(CacheConfig {
        daemon_mode: false,
    });
    let sh = sweep_cache.register_thread();
    for id in 0..2048usize {
        let _ = sweep_cache.insert_ttl(0, Arc::new(entity_with_int(id, "tmp", id as u32)), 50, 1000, &sh);
    }
    let t_sweep = Instant::now();
    let swept = sweep_cache.sweep_expired(1100, &sh);
    let sweep_us = t_sweep.elapsed().as_secs_f64() * 1e6;

    let mut store = CompressedWarmStore::new();
    const WARM_N: usize = 1_000_000;
    let u32_vals: Vec<u32> = (0..WARM_N).map(|i| 10_000 + ((i as u32) & 127)).collect();
    let t_pack = Instant::now();
    let (raw_u32, comp_u32) = store.store_u32_column(String::from("warm_score"), &u32_vals);
    let pack_ms = t_pack.elapsed().as_secs_f64() * 1e3;
    let u32_ratio = raw_u32 as f64 / comp_u32 as f64;

    const O1_READS: usize = 1_000_000;
    let t_o1 = Instant::now();
    let mut acc = 0u64;
    let mut warm_rh = store.read_handle().unwrap();
    for i in 0..O1_READS {
        let idx = (i.wrapping_mul(1_000_003)) % WARM_N;
        if let Some(v) = warm_rh.get_u32_at("warm_score", idx) {
            acc = acc.wrapping_add(v as u64);
        }
    }
    drop(warm_rh);
    black_box(acc);
    let o1_ns = t_o1.elapsed().as_secs_f64() * 1e9 / O1_READS as f64;

    let shared_store = Arc::new(store);
    let warm_bar = Arc::new(Barrier::new(THREADS));
    let mut warm_joins = Vec::with_capacity(THREADS);
    let t_warm_4t = Instant::now();
    for tid in 0..THREADS {
        let st = Arc::clone(&shared_store);
        let b = Arc::clone(&warm_bar);
        warm_joins.push(thread::spawn(move || {
            let mut rh = st.read_handle().unwrap();
            let mut s = 0u64;
            b.wait();
            for i in 0..READS_PER_THREAD {
                let idx = (tid * 131 + i.wrapping_mul(1_000_003)) % WARM_N;
                if let Some(v) = rh.get_u32_at("warm_score", idx) {
                    s = s.wrapping_add(v as u64);
                }
            }
            black_box(s)
        }));
    }
    for j in warm_joins {
        j.join().unwrap();
    }
    let warm_4t_mops = (THREADS * READS_PER_THREAD) as f64 / t_warm_4t.elapsed().as_secs_f64() / 1e6;

    const F64_N: usize = 262_144;
    let f64_vals: Vec<f64> = (0..F64_N).map(|i| 1000.0 + (i as f64) * 0.125).collect();
    let (raw_f64, comp_f64) = shared_store.publish_f64_column(String::from("warm_telemetry"), &f64_vals);
    let f64_ratio = raw_f64 as f64 / comp_f64 as f64;
    let t_dec = Instant::now();
    let dec_f64 = shared_store.decode_f64_column("warm_telemetry").unwrap();
    black_box(&dec_f64);
    let dec_ms = t_dec.elapsed().as_secs_f64() * 1e3;

    println!(
        "[Bench 9] v5 TTL Cache & RCU Compressed Warm Tier: 4T TTL get_live={ttl_mops:.2} M ops/s ({total_hits} hits) | sweep({swept})={sweep_us:.1} us (idle next_deadline={:?}) | BitPacked u32 1M pack={pack_ms:.2} ms ({u32_ratio:.2}x over u32, O(1) 1T={o1_ns:.1} ns, 4T RCU={warm_4t_mops:.2} M ops/s) | LosslessF64 262k={f64_ratio:.2}x (decode={dec_ms:.2} ms)",
        sweep_cache.next_deadline_tick()
    );
}

fn bench_100k_cow_directory_scaling() {
    const BASE_ROWS: usize = 100_000;
    const OPS: usize = 2_000;
    let table = TableEngine::<16>::new();
    let seed: Vec<_> = (0..BASE_ROWS)
        .map(|i| entity_with_int(i, "score", i as u32))
        .collect();
    table.apply_batch(&[WriteCommand::BatchInsert(seed)]).unwrap();

    let t_upd = Instant::now();
    for step in 0..OPS {
        let eid = (step * 97) % BASE_ROWS;
        table
            .apply_batch(&[WriteCommand::Insert(entity_with_int(
                eid,
                "score",
                step as u32,
            ))])
            .unwrap();
    }
    let upd_us = t_upd.elapsed().as_secs_f64() * 1e6 / OPS as f64;

    let t_ins = Instant::now();
    for step in 0..OPS {
        let eid = BASE_ROWS + step;
        table
            .apply_batch(&[WriteCommand::Insert(entity_with_int(
                eid,
                "score",
                step as u32,
            ))])
            .unwrap();
    }
    let ins_us = t_ins.elapsed().as_secs_f64() * 1e6 / OPS as f64;

    println!(
        "[Bench 10] 100K-Row TableEngine CoW Directory Scaling: in_place_update={upd_us:.2} us/commit | new_row_insert={ins_us:.2} us/commit"
    );
}

fn main() {
    println!("=== cdDB v5 Apple Silicon Benchmark (#![forbid(unsafe_code)]) ===\n");
    bench_neon_columnar();
    bench_rcu_batch_queries();
    bench_cold_vs_dualcache_and_wal();
    bench_daemon_cluster_ablation();
    bench_paged_1m_cow();
    bench_zero_dep_async_futures();
    bench_time_scale_columnar_projection();
    #[cfg(feature = "dualcache-ff")]
    bench_v4_ttl_and_compressed_warm();
    bench_100k_cow_directory_scaling();
}

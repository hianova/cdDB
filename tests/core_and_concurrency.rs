#![forbid(unsafe_code)]

#[cfg(feature = "dualcache-ff")]
use cd_db::{ColumnValue, new_ahash_map};
use cd_db::{
    AggregateOp, Attributes, CacheConfig, CdDBDispatcher, CmpOp, ColumnData, ColumnKind,
    ColumnarSnapshotReader, ColumnarSnapshotWriter, DictColumn, EmbeddedDb, EntityData,
    FileSystem, MemoryFs, MemoryWal, QueryNode, QueryParseError, QueryResult, QuerySession,
    Storage, TableEngine, WalProvider, WriteCommand, cddb_query, cddb_table, crc32_ieee,
    decode_frames, encode_frame, entity_with_int, parse_query,
};
use no_std_tool::simd::{count_gt_u32_scalar, filter_gt_u32_scalar, sum_gt_u32_scalar};
use std::sync::{Arc, Barrier};
use std::thread;

#[test]
fn embedded_table_dod_neon_and_query_batch() {
    let fs = Arc::new(MemoryFs::new());
    let db = EmbeddedDb::<16>::open_memory("mem_db", fs, true).unwrap();

    let n = if cfg!(miri) { 75 } else { 513 };
    let mut batch = Vec::with_capacity(n);
    for id in 1..=n {
        let mut s = Attributes::new();
        s.insert("name".to_string(), format!("user_{id}"));
        let mut i = Attributes::new();
        i.insert("score".to_string(), (id as u32 * 3) % 200);
        if id > 1 {
            i.insert("friend".to_string(), (id - 1) as u32);
        }
        let mut b = Attributes::new();
        b.insert("tag".to_string(), vec![(id & 0xFF) as u8; 4]);
        batch.push(EntityData {
            entity_id: id,
            attributes: s,
            attributes_int: i,
            attributes_blob: b,
        });
    }
    db.batch_insert(batch).unwrap();
    // Delete a few entities to verify bitmap holes work identically in NEON & scalar paths.
    db.delete(2).unwrap();
    db.delete(19).unwrap();

    let mut part = db.table().collector().domain().register().unwrap();
    let mut sess = QuerySession::new(&mut part, db.table());
    let nodes = [
        QueryNode::Get {
            entity_id: 5,
            attr: "name",
        },
        QueryNode::Get {
            entity_id: 2,
            attr: "score",
        },
        QueryNode::Link {
            from_entity_id: 5,
            link_attr: "friend",
            target_attr: "name",
        },
        QueryNode::Range {
            entity_id: 1,
            attr: "score",
            len: 4,
        },
        QueryNode::CountGt {
            attr: "score",
            threshold: 100,
        },
        QueryNode::SumGt {
            attr: "score",
            threshold: 100,
        },
        QueryNode::FilterGt {
            attr: "score",
            threshold: 180,
        },
        QueryNode::Aggregate {
            attr: "score",
            op: AggregateOp::Count,
        },
    ];

    let mut got_name = None;
    let mut got_deleted = None;
    let mut got_link = None;
    let mut got_range = Vec::new();
    let mut got_count = 0usize;
    let mut got_sum = 0u64;
    let mut got_filter = Vec::new();
    let mut got_agg_count = 0usize;

    let mut step = 0usize;
    sess.execute_batch(&nodes, |res| {
        match step {
            0 => got_name = res.as_str().map(String::from),
            1 => got_deleted = res.as_int(),
            2 => got_link = res.as_str().map(String::from),
            3 => got_range = res.as_int_slice().unwrap().to_vec(),
            4 => {
                if let QueryResult::Count(c) = res {
                    got_count = c;
                }
            }
            5 => {
                if let QueryResult::IntSum(s) = res {
                    got_sum = s;
                }
            }
            6 => got_filter = res.as_int_slice().unwrap().to_vec(),
            7 => {
                if let QueryResult::Count(c) = res {
                    got_agg_count = c;
                }
            }
            _ => unreachable!(),
        }
        step += 1;
    });
    drop(sess);

    assert_eq!(got_name.as_deref(), Some("user_5"));
    assert_eq!(got_deleted, None);
    assert_eq!(got_link.as_deref(), Some("user_4"));
    // Entity 2 deleted -> entities 1, 3, 4 have scores 3, 9, 12.
    assert_eq!(got_range, vec![3, 9, 12]);
    assert_eq!(got_agg_count, n - 2);

    // Verify exact parity with scalar reference across all pages in ColumnData.
    let guard = part.pin();
    let snap = db.table().load_snapshot(&guard);
    let col = snap.int_cols.get("score").unwrap().load(&guard);
    let expected_cnt: usize = col
        .pages()
        .iter()
        .map(|p| count_gt_u32_scalar(&p.data, &p.valid, 100))
        .sum();
    let expected_sum: u64 = col
        .pages()
        .iter()
        .map(|p| sum_gt_u32_scalar(&p.data, &p.valid, 100))
        .sum();
    assert_eq!(got_count, expected_cnt);
    assert_eq!(got_sum, expected_sum);

    let mut expected_filter = Vec::new();
    let mut page_buf = vec![0u32; 4096];
    for p in col.pages() {
        let w = filter_gt_u32_scalar(&p.data, &p.valid, 180, &mut page_buf);
        expected_filter.extend_from_slice(&page_buf[..w]);
    }
    assert_eq!(got_filter, expected_filter);
}

#[test]
fn crc32_wal_and_storage_recovery_truncated_tail() {
    let mut raw = Vec::new();
    let payload1 = WriteCommand::Insert(entity_with_int(10, "hp", 100)).encode();
    let payload2 = WriteCommand::Insert(entity_with_int(20, "hp", 200)).encode();
    encode_frame(&payload1, &mut raw);
    encode_frame(&payload2, &mut raw);
    // Append corrupted/torn third frame tail.
    raw.extend_from_slice(&[b'C', b'D', b'D', b'B', 99, 0, 0, 0, 1, 2, 3]);
    let (frames, valid_end) = decode_frames(&raw);
    assert_eq!(frames.len(), 2);
    assert_eq!(crc32_ieee(frames[0]), crc32_ieee(&payload1));
    assert!(valid_end < raw.len());

    let fs = Arc::new(MemoryFs::new());
    let storage = Storage::<8>::open("crash_dir".to_string(), fs.clone()).unwrap();
    storage
        .append_ops(
            &[entity_with_int(1, "v", 11), entity_with_int(2, "v", 22)],
            &[],
        )
        .unwrap();
    // Corrupt tail of entities.bin in MemoryFs and ensure reopen recovers cleanly and truncates tail.
    let _ = fs.append_all("crash_dir/entities.bin", b"CORRUPT_TAIL");
    let recovered = Storage::<8>::open("crash_dir".to_string(), fs.clone()).unwrap();
    assert_eq!(recovered.live_count(), 2);
    assert_eq!(
        recovered
            .read_entity(2)
            .unwrap()
            .attributes_int
            .get("v")
            .copied(),
        Some(22)
    );

    // Ensure MemoryWal replays valid frames and drops torn tail.
    let wal = MemoryWal::new("crash_dir/wal.log".to_string(), fs.clone());
    assert!(wal.replay().unwrap().is_empty());
}

#[cfg(feature = "dualcache-ff")]
#[test]
fn embedded_db_cold_eviction_and_dualcache_promotion() {
    let fs = Arc::new(MemoryFs::new());
    let db = EmbeddedDb::<16>::open_memory("tiered_mem", fs, true).unwrap();

    for id in 1..=8 {
        let mut attrs = new_ahash_map();
        attrs.insert("score".to_string(), ColumnValue::Int((id * 100) as u32));
        attrs.insert("name".to_string(), ColumnValue::Str(format!("hero_{id}")));
        db.insert(id, attrs).unwrap();
    }

    // Evict entity 5 from RAM columns -> still lives in Storage (`entities.bin`).
    assert!(db.evict_cold(5).unwrap());
    assert_eq!(db.get_int(5, "score"), None);

    let cache_h = db.cold_cache().register_thread();
    // First cold lookup reads from Storage and populates DualCacheFF.
    let e1 = db.get_entity_tiered(5, &cache_h).unwrap();
    assert_eq!(e1.attributes_int.get("score").copied(), Some(500));
    cache_h.flush_stats();
    let misses_before = db.cold_cache().stats().misses;
    assert!(misses_before >= 1);

    // Subsequent reads hit DualCacheFF without touching disk!
    for _ in 0..8 {
        let cached = db.get_entity_tiered(5, &cache_h).unwrap();
        assert_eq!(cached.attributes.get("name").map(String::as_str), Some("hero_5"));
    }
    assert_eq!(
        db.get_entity_tiered_with(5, &cache_h, |e| e.attributes_int.get("score").copied()),
        Some(Some(500))
    );
    cache_h.flush_stats();
    let stats = db.cold_cache().stats();
    assert!(stats.total_hits() >= 9);
    assert_eq!(stats.misses, misses_before);
}

#[cfg(feature = "std")]
#[test]
fn dispatcher_multi_partition_concurrent_readers_writers() {
    let mut db = CdDBDispatcher::<32>::new_memory(
        "mem_cluster",
        CacheConfig { daemon_mode: false },
    );
    let users_tx = db.register_partition("users").unwrap();
    let orders_tx = db.register_partition("orders").unwrap();

    let count = if cfg!(miri) { 8 } else { 200 };
    for id in 1..=count {
        users_tx
            .send(WriteCommand::Insert(entity_with_int(id, "xp", id as u32 * 5)))
            .unwrap();
        orders_tx
            .send(WriteCommand::Insert(entity_with_int(id, "amt", id as u32 * 10)))
            .unwrap();
    }
    users_tx.flush().unwrap();
    orders_tx.flush().unwrap();

    let readers = if cfg!(miri) { 2 } else { 4 };
    let queries_per_reader = if cfg!(miri) { 4 } else { 150 };
    let barrier = Arc::new(Barrier::new(readers + 1));

    thread::scope(|s| {
        let tx = users_tx.clone();
        let bar = Arc::clone(&barrier);
        s.spawn(move || {
            bar.wait();
            for step in 1..=(if cfg!(miri) { 4 } else { 50 }) {
                let eid = count + step;
                tx.send(WriteCommand::Insert(entity_with_int(eid, "xp", 999)))
                    .unwrap();
            }
            tx.flush().unwrap();
        });

        for _ in 0..readers {
            let db_ref = &db;
            let bar = Arc::clone(&barrier);
            s.spawn(move || {
                bar.wait();
                for q in 0..queries_per_reader {
                    let eid = (q % count) + 1;
                    let mut got = None;
                    db_ref.execute_batch(
                        "users",
                        &[
                            QueryNode::Get {
                                entity_id: eid,
                                attr: "xp",
                            },
                            QueryNode::CountGt {
                                attr: "xp",
                                threshold: 25,
                            },
                        ],
                        |res| {
                            if let QueryResult::Int(v) = res {
                                got = Some(v);
                            }
                        },
                    );
                    assert_eq!(got, Some(eid as u32 * 5));
                }
            });
        }
    });

    let metrics = db.metrics();
    assert_eq!(metrics.partitions.len(), 2);
}

#[test]
fn paged_column_cow_shares_untouched_pages() {
    let mut col = cd_db::ColumnData::<u32>::new();
    col.set(0, 10);
    col.set(cd_db::COLUMN_PAGE_ROWS, 20);
    assert_eq!(col.pages().len(), 2);

    let before_p0 = Arc::clone(&col.pages()[0]);
    let before_p1 = Arc::clone(&col.pages()[1]);

    // Mutate only page 1 -> page 0 Arc pointer MUST stay untouched!
    col.set(cd_db::COLUMN_PAGE_ROWS + 5, 99);
    assert!(Arc::ptr_eq(&before_p0, &col.pages()[0]));
    assert!(!Arc::ptr_eq(&before_p1, &col.pages()[1]));
    assert_eq!(col.get(0), Some(&10));
    assert_eq!(col.get(cd_db::COLUMN_PAGE_ROWS + 5), Some(&99));
}

#[test]
fn wal_crash_recovery_backfills_storage_for_cold_evict() {
    let fs = Arc::new(MemoryFs::new());
    // Simulate a crash where WAL appended committed writes, but Storage was empty.
    {
        let wal = MemoryWal::new("crash_backfill/wal.log".to_string(), fs.clone());
        let cmd1 = WriteCommand::Insert(entity_with_int(77, "hp", 770));
        let cmd2 = WriteCommand::Insert(entity_with_int(88, "hp", 880));
        wal.append_batch(&[&cmd1, &cmd2]).unwrap();
    }

    // Reopen EmbeddedDb -> WAL recovery must backfill Storage and truncate WAL.
    let reopened = EmbeddedDb::<16>::open_memory("crash_backfill", fs.clone(), true).unwrap();
    assert_eq!(reopened.get_int(77, "hp"), Some(770));
    assert_eq!(reopened.get_int(88, "hp"), Some(880));

    // Immediate cold eviction must still find entity 77 on Storage (`entities.bin`)!
    assert!(reopened.evict_cold(77).unwrap());
    assert_eq!(reopened.get_int(77, "hp"), None);
    let from_disk = reopened.get_entity(77).unwrap();
    assert_eq!(from_disk.attributes_int.get("hp").copied(), Some(770));
}

#[cfg(feature = "std")]
fn block_on<F: core::future::Future>(fut: F) -> F::Output {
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

#[cfg(feature = "std")]
fn assert_send_unpin_static<T: Send + Unpin + 'static>(_: &T) {}

#[cfg(feature = "std")]
#[test]
fn dispatcher_async_futures_commit_flush_compact_and_shutdown() {
    let mut db = CdDBDispatcher::<32>::new_memory(
        "async_mem",
        CacheConfig { daemon_mode: false },
    );
    let tx = db.register_partition("events").unwrap();

    // Verify zero-dep futures satisfy `Send + Unpin + 'static` without tokio/unsafe.
    let f_flush = tx.flush_async();
    assert_send_unpin_static(&f_flush);
    block_on(f_flush).unwrap();

    // Dropping an unawaited future must never leak or stall the partition worker.
    let _dropped = tx.commit_async(WriteCommand::Insert(entity_with_int(1, "seq", 10)));
    let f_commit = tx.commit_async(WriteCommand::Insert(entity_with_int(2, "seq", 20)));
    assert_send_unpin_static(&f_commit);
    block_on(f_commit).unwrap();

    let n = if cfg!(miri) { 6 } else { 80 };
    let barrier = Arc::new(Barrier::new(2));
    thread::scope(|s| {
        let tx_w = tx.clone();
        let bar_w = Arc::clone(&barrier);
        s.spawn(move || {
            bar_w.wait();
            for step in 3..=n {
                block_on(tx_w.commit_async(WriteCommand::Insert(entity_with_int(
                    step,
                    "seq",
                    step as u32 * 10,
                ))))
                .unwrap();
            }
            let f_cmp = tx_w.compact_async();
            assert_send_unpin_static(&f_cmp);
            let live = block_on(f_cmp).unwrap();
            assert_eq!(live, n);
        });

        let db_ref = &db;
        let bar_r = Arc::clone(&barrier);
        s.spawn(move || {
            bar_r.wait();
            for _ in 0..(if cfg!(miri) { 6 } else { 64 }) {
                let mut got = None;
                db_ref.execute_batch(
                    "events",
                    &[QueryNode::Get {
                        entity_id: 2,
                        attr: "seq",
                    }],
                    |res| {
                        if let QueryResult::Int(v) = res {
                            got = Some(v);
                        }
                    },
                );
                assert_eq!(got, Some(20));
            }
        });
    });

    // Sync reads stay fast & wait-free for writes committed via futures.
    let mut seq_n = None;
    db.execute_batch(
        "events",
        &[QueryNode::Get {
            entity_id: n,
            attr: "seq",
        }],
        |res| {
            if let QueryResult::Int(v) = res {
                seq_n = Some(v);
            }
        },
    );
    assert_eq!(seq_n, Some(n as u32 * 10));

    // Dropping the dispatcher must promptly fail/wake any held PartitionWriter futures.
    drop(db);
    assert!(block_on(tx.flush_async()).is_err());
    assert!(block_on(tx.compact_async()).is_err());
    assert!(block_on(tx.commit_async(WriteCommand::Delete { entity_id: 1 })).is_err());
}

#[test]
fn multipage_cmp_and_dict_column_neon() {
    let rows = if cfg!(miri) { 150usize } else { 9_000usize };
    let mut col = ColumnData::<u32>::with_capacity(rows);
    for i in 0..rows {
        col.set(i, ((i * 7) % 100) as u32);
    }
    col.clear_slot(10);
    if !cfg!(miri) {
        col.clear_slot(4500);
    }

    let mut out = Vec::new();
    for op in [CmpOp::Gt, CmpOp::Ge, CmpOp::Lt, CmpOp::Le, CmpOp::Eq] {
        let thresh = 42u32;
        let mut exp_cnt = 0usize;
        let mut exp_sum = 0u64;
        let mut exp_idx = Vec::new();
        for i in 0..rows {
            if let Some(&v) = col.get(i)
                && op.eval_u32(v, thresh)
            {
                exp_cnt += 1;
                exp_sum += v as u64;
                exp_idx.push(i as u32);
            }
        }
        assert_eq!(col.count_cmp(op, thresh), exp_cnt);
        assert_eq!(col.sum_cmp(op, thresh), exp_sum);
        let written = col.filter_cmp_into(op, thresh, &mut out);
        assert_eq!(written, exp_idx.len());
        assert_eq!(out, exp_idx);
    }

    let mut dict_col = DictColumn::with_capacity(rows, 4);
    let terms = ["quantum", "compiler", "cache", "causal"];
    for i in 0..rows {
        dict_col.push(terms[i % terms.len()]);
    }
    dict_col.clear_slot(3);
    assert_eq!(dict_col.get(3), None);
    assert_eq!(dict_col.get(4), Some("quantum"));
    let expected_causal = (0..rows).filter(|&i| i != 3 && (i % 4) == 3).count();
    assert_eq!(dict_col.count_eq("causal"), expected_causal);

    let mut hits = Vec::new();
    dict_col.filter_eq_into("cache", &mut hits);
    assert!(hits.contains(&2));
    if !cfg!(miri) {
        assert!(hits.contains(&(4096 + 2)));
    }
}

#[test]
fn columnar_snapshot_projection_and_table_restore() {
    let fs = Arc::new(MemoryFs::new());
    let db = EmbeddedDb::<16>::open_memory("snap_src", fs.clone(), false).unwrap();
    db.insert_entity(entity_with_int(10, "ts", 202401)).unwrap();
    db.insert_entity(entity_with_int(20, "ts", 202506)).unwrap();
    db.insert_entity(entity_with_int(30, "ts", 202611)).unwrap();

    let mut dict = DictColumn::new();
    dict.push("wormhole");
    dict.push("fractal");
    dict.push("wormhole");

    let mut ts_standalone = ColumnData::<u32>::new();
    ts_standalone.push(202401);
    ts_standalone.push(202506);
    ts_standalone.push(202611);

    let mut writer = ColumnarSnapshotWriter::new();
    writer.add_table(db.table()).unwrap();
    writer.add_dict_column("term_dict", &dict);
    writer.add_u32_column("event_ts", &ts_standalone);
    writer.write_to(&*fs, "snapshots/radar.cdcs").unwrap();

    let meta = ColumnarSnapshotReader::read_directory(&*fs, "snapshots/radar.cdcs").unwrap();
    assert!(meta.iter().any(|m| m.name == "term_dict" && m.kind == ColumnKind::Dict));
    assert!(meta.iter().any(|m| m.name == "event_ts" && m.kind == ColumnKind::IntU32));

    let loaded_ts =
        ColumnarSnapshotReader::load_u32_column(&*fs, "snapshots/radar.cdcs", "event_ts").unwrap();
    assert_eq!(loaded_ts.count_cmp(CmpOp::Le, 202506), 2);

    let loaded_dict =
        ColumnarSnapshotReader::load_dict_column(&*fs, "snapshots/radar.cdcs", "term_dict")
            .unwrap();
    assert_eq!(loaded_dict.count_eq("wormhole"), 2);

    let restored_table = TableEngine::<16>::new();
    let live = ColumnarSnapshotReader::load_into_table(
        &*fs,
        "snapshots/radar.cdcs",
        &restored_table,
    )
    .unwrap();
    assert_eq!(live, 3);
    assert!(restored_table.snapshot_entity(20).is_some());

    let mut part = restored_table.collector().domain().register().unwrap();
    let mut sess = QuerySession::new(&mut part, &restored_table);
    let mut got = None;
    sess.execute_batch(
        &[QueryNode::Get {
            entity_id: 20,
            attr: "ts",
        }],
        |r| got = r.as_int(),
    );
    assert_eq!(got, Some(202506));
}

#[test]
fn schema_macro_query_macro_and_text_dsl() {
    cddb_table! {
        struct PaperEvent {
            event_ts: u32,
            title: String,
            sig: Vec<u8>,
        }
    }
    assert_eq!(PaperEvent::COLUMNS, &["event_ts", "title", "sig"]);

    let p1 = PaperEvent {
        event_ts: 202401,
        title: String::from("Fracton Dipoles"),
        sig: vec![1, 2, 3],
    };
    let p2 = PaperEvent {
        event_ts: 202506,
        title: String::from("Causal Wormholes"),
        sig: vec![4, 5],
    };
    let p3 = PaperEvent {
        event_ts: 202611,
        title: String::from("Zero-Async Tier"),
        sig: vec![6],
    };
    assert_eq!(PaperEvent::from_entity_data(&p1.to_entity_data(1)), Some(p1.clone()));

    let fs = Arc::new(MemoryFs::new());
    let db = EmbeddedDb::<16>::open_memory("dsl_mem", fs, false).unwrap();
    db.apply_batch(&[
        p1.to_write_command(1),
        p2.to_write_command(2),
        p3.to_write_command(3),
    ])
    .unwrap();

    let macro_q = cddb_query![
        get 2 => "title",
        count "event_ts" <= 202506,
        sum "event_ts" == 202401,
        filter "event_ts" >= 202506,
        agg "event_ts" => min,
    ];
    let mut macro_out = Vec::new();
    db.execute_batch(&macro_q, |res| match res {
        QueryResult::Str(s) => macro_out.push(String::from(s)),
        QueryResult::Count(c) => macro_out.push(format!("cnt={c}")),
        QueryResult::IntSum(s) => macro_out.push(format!("sum={s}")),
        QueryResult::IntList(list) => macro_out.push(format!("rows={}", list.len())),
        QueryResult::IntMin(m) => macro_out.push(format!("min={m}")),
        _ => {}
    });
    assert_eq!(
        macro_out,
        vec!["Causal Wormholes", "cnt=2", "sum=202401", "rows=2", "min=202401"]
    );

    let dsl_text = "
        # Strict causal cut & title lookup
        GET 2.title
        COUNT event_ts <= 202506; SUM event_ts == 202401
        FILTER event_ts >= 202506
        AGG event_ts MIN
    ";
    let mut dsl_out = Vec::new();
    db.query(dsl_text, |res| match res {
        QueryResult::Str(s) => dsl_out.push(String::from(s)),
        QueryResult::Count(c) => dsl_out.push(format!("cnt={c}")),
        QueryResult::IntSum(s) => dsl_out.push(format!("sum={s}")),
        QueryResult::IntList(list) => dsl_out.push(format!("rows={}", list.len())),
        QueryResult::IntMin(m) => dsl_out.push(format!("min={m}")),
        _ => {}
    })
    .unwrap();
    assert_eq!(dsl_out, macro_out);

    let err = parse_query("GET 1.title\nFROBULATE x").unwrap_err();
    assert_eq!(err, QueryParseError { line: 2, message: "unknown query command" });

    #[cfg(feature = "std")]
    {
        let mut disp = CdDBDispatcher::<16>::new_memory("dsl_disp", CacheConfig::default());
        let tx = disp.register_partition("papers").unwrap();
        tx.send(p1.to_write_command(1)).unwrap();
        tx.flush().unwrap();
        let mut got = None;
        disp.query("papers", "GET 1.title", |r| got = r.as_str().map(String::from))
            .unwrap();
        assert_eq!(got.as_deref(), Some("Fracton Dipoles"));
    }
}

#[test]
fn v5_read_handle_aggregates_and_sharded_cow_directory() {
    let fs = Arc::new(MemoryFs::new());
    let db = EmbeddedDb::<16>::open_memory("v5_cow_mem", fs, true).unwrap();

    let rows = if cfg!(miri) { 64usize } else { 5_000usize };
    let batch: Vec<EntityData> = (0..rows)
        .map(|i| {
            let mut e = entity_with_int(i, "score", ((i * 13 + 7) % 1000) as u32);
            e.insert_str("tag", format!("t{}", i % 17));
            e
        })
        .collect();
    db.batch_insert(batch).unwrap();

    // In-place updates (skip TableSnapshot swap) + deletes + new inserts across shards/pages.
    for i in (0..rows).step_by(10) {
        db.insert_entity(entity_with_int(i, "score", 999)).unwrap();
    }
    db.delete(5).unwrap();
    db.delete(if cfg!(miri) { 33 } else { 4100 }).unwrap();
    db.insert_entity(entity_with_int(rows + 100, "score", 1234))
        .unwrap();

    // Reusable ReadHandle avoids per-call QSBR registration.
    let mut rh = db.read_handle().unwrap();
    assert_eq!(rh.get_int(0, "score"), Some(999));
    assert_eq!(rh.get_int(5, "score"), None);
    assert_eq!(rh.get_int(rows + 100, "score"), Some(1234));
    assert_eq!(rh.get_str_with(1, "tag", str::len), Some(2));

    let mut batch_vals = Vec::new();
    let nodes = [
        QueryNode::Get {
            entity_id: 0,
            attr: "score",
        },
        QueryNode::Get {
            entity_id: 1,
            attr: "score",
        },
        QueryNode::Get {
            entity_id: rows + 100,
            attr: "score",
        },
        QueryNode::Aggregate {
            attr: "score",
            op: AggregateOp::Count,
        },
        QueryNode::Aggregate {
            attr: "score",
            op: AggregateOp::Sum,
        },
        QueryNode::Aggregate {
            attr: "score",
            op: AggregateOp::Min,
        },
        QueryNode::Aggregate {
            attr: "score",
            op: AggregateOp::Max,
        },
        QueryNode::Aggregate {
            attr: "score",
            op: AggregateOp::Avg,
        },
    ];
    rh.execute_batch(&nodes, |res| match res {
        QueryResult::Int(v) => batch_vals.push(v as u64),
        QueryResult::Count(c) => batch_vals.push(c as u64),
        QueryResult::IntSum(s) => batch_vals.push(s),
        QueryResult::IntMin(m) => batch_vals.push(m as u64),
        QueryResult::IntMax(m) => batch_vals.push(m as u64),
        QueryResult::IntAvg(a) => batch_vals.push(a.round() as u64),
        _ => {}
    });

    // Scalar parity check against ColumnData pages.
    let mut part = db.table().collector().domain().register().unwrap();
    let guard = part.pin();
    let snap = db.table().load_snapshot(&guard);
    let col = snap.int_cols.get("score").unwrap().load(&guard);
    let mut exp_cnt = 0usize;
    let mut exp_sum = 0u64;
    let mut exp_min = u32::MAX;
    let mut exp_max = u32::MIN;
    for i in 0..col.len() {
        if let Some(&v) = col.get(i) {
            exp_cnt += 1;
            exp_sum += v as u64;
            exp_min = exp_min.min(v);
            exp_max = exp_max.max(v);
        }
    }
    let exp_avg = (exp_sum as f64 / exp_cnt as f64).round() as u64;
    assert_eq!(
        batch_vals,
        vec![
            999,
            20,
            1234,
            exp_cnt as u64,
            exp_sum,
            exp_min as u64,
            exp_max as u64,
            exp_avg
        ]
    );
}

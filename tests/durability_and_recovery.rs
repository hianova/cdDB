#![forbid(unsafe_code)]
#![cfg(feature = "std")]

use cd_db::{
    CacheConfig, CdDBDispatcher, CmpOp, ColumnData, ColumnarSnapshotReader,
    ColumnarSnapshotWriter, DictColumn, EmbeddedDb, QueryNode, StdFs, TableEngine, WalMode,
    WriteCommand, entity_with_int,
};
use core::time::Duration;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static DIR_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let id = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "cddb_v3_{prefix}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn str_path(&self) -> String {
        self.path.to_string_lossy().into_owned()
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[test]
fn std_embedded_db_wal_sync_reopen_and_compact() {
    let dir = TempDirGuard::new("embedded");
    let path = dir.str_path();

    {
        let db = EmbeddedDb::<256, 16>::open(&path, WalMode::Sync).unwrap();
        for id in 1..=20 {
            db.insert_entity(entity_with_int(id, "bal", (id * 10) as u32))
                .unwrap();
        }
        // Update entity 10 and delete entity 3.
        db.insert_entity(entity_with_int(10, "bal", 7777)).unwrap();
        db.delete(3).unwrap();
        assert_eq!(db.get_int(10, "bal"), Some(7777));
        assert_eq!(db.get_int(3, "bal"), None);
    }

    // Reopen before compaction -> WAL + entities.bin recover exact state.
    {
        let reopened = EmbeddedDb::<256, 16>::open(&path, WalMode::Sync).unwrap();
        assert_eq!(reopened.get_int(10, "bal"), Some(7777));
        assert_eq!(reopened.get_int(3, "bal"), None);
        assert_eq!(reopened.get_int(20, "bal"), Some(200));

        let live = reopened.compact().unwrap();
        assert_eq!(live, 19);
    }

    // Reopen after compaction + WAL truncation -> zero data loss, zero deleted resurrection.
    {
        let compacted = EmbeddedDb::<256, 16>::open(&path, WalMode::Sync).unwrap();
        assert_eq!(compacted.table().live_entities(), 19);
        assert_eq!(compacted.get_int(10, "bal"), Some(7777));
        assert_eq!(compacted.get_int(3, "bal"), None);
    }
}

#[test]
fn std_wal_async_group_commit_and_shutdown() {
    let dir = TempDirGuard::new("async_wal");
    let path = dir.str_path();

    {
        let db =
            EmbeddedDb::<256, 16>::open(&path, WalMode::AsyncGroupCommit(Duration::from_millis(5)))
                .unwrap();
        for id in 1..=50 {
            db.insert_entity(entity_with_int(id, "hits", id as u32))
                .unwrap();
        }
        db.sync().unwrap();
    }

    let recovered = EmbeddedDb::<256, 16>::open(&path, WalMode::Sync).unwrap();
    assert_eq!(recovered.table().live_entities(), 50);
    assert_eq!(recovered.get_int(42, "hits"), Some(42));
}

#[test]
fn std_dispatcher_async_commit_compact_and_reopen() {
    use core::task::{Context, Poll, Waker};
    use std::sync::Arc;
    use std::task::Wake;

    fn block_on<F: core::future::Future>(fut: F) -> F::Output {
        struct ThreadWaker(std::thread::Thread);
        impl Wake for ThreadWaker {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut pinned = core::pin::pin!(fut);
        loop {
            match pinned.as_mut().poll(&mut cx) {
                Poll::Ready(out) => return out,
                Poll::Pending => std::thread::park(),
            }
        }
    }

    let dir = TempDirGuard::new("async_dispatch");
    let path = dir.str_path();

    {
        let mut db = CdDBDispatcher::<256, 16>::new_std(&path, CacheConfig::default());
        let tx = db
            .register_partition_with_wal("orders", WalMode::AsyncGroupCommit(Duration::from_millis(5)))
            .unwrap();
        for id in 1..=25usize {
            block_on(tx.commit_async(WriteCommand::Insert(entity_with_int(
                id,
                "amt",
                id as u32 * 100,
            ))))
            .unwrap();
        }
        block_on(tx.commit_async(WriteCommand::Delete { entity_id: 5 })).unwrap();
        let live = block_on(tx.compact_async()).unwrap();
        assert_eq!(live, 24);
    }

    let mut reopened = CdDBDispatcher::<256, 16>::new_std(&path, CacheConfig::default());
    let _tx = reopened.register_partition("orders").unwrap();
    let mut amt_5 = Some(0);
    let mut amt_25 = None;
    reopened.execute_batch(
        "orders",
        &[
            QueryNode::Get {
                entity_id: 5,
                attr: "amt",
            },
            QueryNode::Get {
                entity_id: 25,
                attr: "amt",
            },
        ],
        |res| match res {
            cd_db::QueryResult::None => amt_5 = None,
            cd_db::QueryResult::Int(v) => amt_25 = Some(v),
            _ => {}
        },
    );
    assert_eq!(amt_5, None);
    assert_eq!(amt_25, Some(2500));
}

#[test]
fn std_columnar_snapshot_projection_restore_and_crc_check() {
    let dir = TempDirGuard::new("cdcs_snap");
    let snap_path = format!("{}/radar.cdcs", dir.str_path());
    let fs = StdFs;

    let db = EmbeddedDb::<256, 16>::open(&format!("{}/db", dir.str_path()), WalMode::Sync).unwrap();
    for id in 1..=10usize {
        db.insert_entity(entity_with_int(id, "event_ts", 202000 + id as u32))
            .unwrap();
    }

    let mut dict = DictColumn::new();
    for id in 1..=10usize {
        dict.push(if id % 2 == 0 { "topology" } else { "compiler" });
    }
    let mut col_ts = ColumnData::<u32>::new();
    for id in 1..=10usize {
        col_ts.push(202000 + id as u32);
    }

    let mut writer = ColumnarSnapshotWriter::new();
    writer.add_table(db.table()).unwrap();
    writer.add_u32_column("cut_ts", &col_ts);
    writer.add_dict_column("term", &dict);
    writer.write_to(&fs, &snap_path).unwrap();

    // Selective byte-range loads without scanning unrelated columns.
    let loaded_ts = ColumnarSnapshotReader::load_u32_column(&fs, &snap_path, "cut_ts").unwrap();
    assert_eq!(loaded_ts.count_cmp(CmpOp::Le, 202005), 5);
    let loaded_dict = ColumnarSnapshotReader::load_dict_column(&fs, &snap_path, "term").unwrap();
    assert_eq!(loaded_dict.count_eq("topology"), 5);

    let restored = TableEngine::<256, 16>::new();
    assert_eq!(
        ColumnarSnapshotReader::load_into_table(&fs, &snap_path, &restored).unwrap(),
        10
    );

    // Corrupt header magic -> reader rejects with explicit error.
    let mut raw = std::fs::read(&snap_path).unwrap();
    raw[0] = b'X';
    std::fs::write(&snap_path, &raw).unwrap();
    assert!(ColumnarSnapshotReader::read_directory(&fs, &snap_path).is_err());
}

#![forbid(unsafe_code)]
#![cfg(feature = "std")]

use cd_db::{EmbeddedDb, SimpleKvStore, WalMode, entity_with_int};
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
fn std_simple_kv_store_roundtrip() {
    let dir = TempDirGuard::new("kv");
    let path = dir.str_path();

    {
        let kv = SimpleKvStore::open(&path).unwrap();
        kv.put(1, b"alpha".to_vec()).unwrap();
        kv.put(2, b"beta".to_vec()).unwrap();
        kv.delete(1).unwrap();
        assert_eq!(kv.get(1), None);
        assert_eq!(kv.get(2).as_deref(), Some(b"beta".as_slice()));
    }

    let reopened = SimpleKvStore::open(&path).unwrap();
    assert_eq!(reopened.get(1), None);
    assert_eq!(reopened.get(2).as_deref(), Some(b"beta".as_slice()));
}

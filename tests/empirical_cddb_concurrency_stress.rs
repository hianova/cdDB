use cd_db as cdDB;
use cdDB::core::commands::{ColumnValue, WriteCommand};
use cdDB::io::wal::{StdWal, WalMode};
use cdDB::io::platform::StdFileSystem;
use cdDB::{CdDBDispatcher, Query};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

#[test]
fn test_cddb_wal_and_storage_high_contention_stress() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_path_buf().to_string_lossy().into_owned();

    let mut db = CdDBDispatcher::<512>::new_std(Some(path.clone()), cdDB::CacheConfig::default());
    let fs = Arc::new(StdFileSystem);
    let wal_path = temp_dir.path().join("wal.log").to_string_lossy().into_owned();
    let wal_provider = Arc::new(StdWal::new(wal_path, fs, WalMode::Async100ms));

    let writer = db.register_partition_with_wal_provider("stress_partition".to_string(), wal_provider);
    let route = db.get_route("stress_partition").unwrap();

    let num_threads = 16;
    let ops_per_thread = 5000;
    let mut handles = Vec::new();

    for t_id in 0..num_threads {
        let writer_clone = writer.clone();
        let route_ref = route.clone();

        handles.push(thread::spawn(move || {
            let query = Query::new(&route_ref);

            for i in 0..ops_per_thread {
                let entity_id = (i % 200) + (t_id * 200);
                let val_int = (entity_id * 10 + i + 1) as u32;

                let mut attrs = cdDB::core::AHashMap::default();
                attrs.insert("val".to_string(), ColumnValue::Int(val_int));
                let cmd = WriteCommand::insert(entity_id, attrs);

                // Concurrent write (inserts into storage & WAL)
                let _ = writer_clone.send(cmd);

                // Concurrent read
                if let Some(v) = query.get_int(entity_id, "val") {
                    assert!(v > 0);
                }
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    drop(writer);

    let query = Query::new(&route);
    let start = std::time::Instant::now();
    let mut sample_res = None;
    while start.elapsed() < Duration::from_secs(5) {
        sample_res = query.get_int(10, "val");
        if sample_res.is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }

    assert!(sample_res.is_some(), "Expected inserted data to be present after concurrent stress");
    println!("[EMPIRICAL STRESS TEST] cdDB WAL & storage high contention finished successfully. Sample val: {:?}", sample_res);
}

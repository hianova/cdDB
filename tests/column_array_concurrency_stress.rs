extern crate cd_db as cdDB;
use cdDB::core::column::ColumnArray;
use cdDB::core::qsbr::{QsbrManager, WorkerState};
use cdDB::core::rcu::{load_clone, swap_ptr};
use cdDB::core::atomic::AtomicPtr;
use std::sync::Arc;
use std::thread;
use std::time::Instant;

#[test]
fn test_column_array_16_writer_spin_backoff_stress() {
    println!("[STRESS TEST] Starting 16 parallel writer threads on ColumnArray::acquire_lock()...");
    
    let workers_ptr = Arc::new(AtomicPtr::new(core::ptr::null_mut()));
    let qsbr = Arc::new(std::sync::Mutex::new(QsbrManager::new(workers_ptr)));
    let col = Arc::new(ColumnArray::<u64, 1024>::new());

    let num_writers = 16;
    let ops_per_writer = 5000;
    let start_time = Instant::now();

    let mut handles = Vec::new();

    for writer_id in 0..num_writers {
        let col_clone = col.clone();
        let qsbr_clone = qsbr.clone();

        handles.push(thread::spawn(move || {
            let _worker = WorkerState::new();
            let mut local_succ = 0;

            for i in 0..ops_per_writer {
                let val = (writer_id as u64) * 1000000 + (i as u64);
                
                // Acquire lock using atomic spin-backoff
                col_clone.acquire_lock();

                // Mutate ColumnData via RCU clone & swap
                let mut next_data = load_clone(&col_clone.data);
                next_data.push(val);
                let old_ptr = swap_ptr(&col_clone.data, next_data);

                // Release lock
                col_clone.release_lock();

                if !old_ptr.is_null() {
                    let mut mgr = qsbr_clone.lock().unwrap();
                    mgr.defer_free(old_ptr);
                }

                local_succ += 1;
            }

            local_succ
        }));
    }

    let mut total_ops = 0;
    for h in handles {
        total_ops += h.join().expect("Writer thread panicked!");
    }

    let elapsed = start_time.elapsed();
    let worker = WorkerState::new();
    let final_len = col.data_len(&worker);

    println!("[STRESS TEST VERDICT] 16 Writer Threads completed cleanly!");
    println!("  - Elapsed time: {:?}", elapsed);
    println!("  - Total successful lock operations: {}", total_ops);
    println!("  - Final ColumnArray length: {}", final_len);

    assert_eq!(total_ops, num_writers * ops_per_writer);
    assert_eq!(final_len, num_writers * ops_per_writer);
}

#[test]
fn test_column_array_32_writer_16_reader_contention_stress() {
    println!("[STRESS TEST] Starting 32 parallel writers + 16 concurrent readers on ColumnArray...");

    let workers_ptr = Arc::new(AtomicPtr::new(core::ptr::null_mut()));
    let qsbr = Arc::new(std::sync::Mutex::new(QsbrManager::new(workers_ptr)));
    let col = Arc::new(ColumnArray::<u64, 1024>::new());

    let num_writers = 32;
    let num_readers = 16;
    let ops_per_writer = 2000;
    let reads_per_reader = 5000;

    let start_time = Instant::now();
    let mut handles = Vec::new();

    // Spawn 32 writer threads
    for writer_id in 0..num_writers {
        let col_clone = col.clone();
        let qsbr_clone = qsbr.clone();

        handles.push(thread::spawn(move || {
            for i in 0..ops_per_writer {
                let val = ((writer_id + 1) as u64) * 100000 + (i as u64);
                
                col_clone.acquire_lock();
                let mut next_data = load_clone(&col_clone.data);
                next_data.push(val);
                let old_ptr = swap_ptr(&col_clone.data, next_data);
                col_clone.release_lock();

                if !old_ptr.is_null() {
                    let mut mgr = qsbr_clone.lock().unwrap();
                    mgr.defer_free(old_ptr);
                }
            }
        }));
    }

    // Spawn 16 reader threads
    for _reader_id in 0..num_readers {
        let col_clone = col.clone();

        handles.push(thread::spawn(move || {
            let worker = WorkerState::new();
            let mut _read_count = 0;

            for _ in 0..reads_per_reader {
                let len = col_clone.data_len(&worker);
                if len > 0 {
                    let idx = len - 1;
                    if let Some(val) = col_clone.get_element(idx, &worker) {
                        assert!(val > 0);
                        _read_count += 1;
                    }
                }
                thread::yield_now();
            }
        }));
    }

    for h in handles {
        h.join().expect("Stress test thread panicked!");
    }

    let elapsed = start_time.elapsed();
    let worker = WorkerState::new();
    let final_len = col.data_len(&worker);

    println!("[STRESS TEST VERDICT] 32 Writers + 16 Readers finished!");
    println!("  - Elapsed time: {:?}", elapsed);
    println!("  - Final ColumnArray length: {}", final_len);

    assert_eq!(final_len, num_writers * ops_per_writer);
}

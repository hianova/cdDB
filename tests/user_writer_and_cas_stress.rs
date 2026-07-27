extern crate cd_db as cdDB;
use cdDB::core::column::ColumnArray;
use cdDB::core::qsbr::{QsbrManager, WorkerState};
use cdDB::core::rcu::{load_clone, swap_ptr};
use cdDB::core::atomic::AtomicPtr;
use cdDB::engine::dispatcher::UserWriter;
use cdDB::core::commands::WriteCommand;
use no_std_tool::collections::BoundedQueue;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn test_user_writer_drop_full_queue_stress() {
    println!("[STRESS TEST] UserWriterInner::drop under full queue scenario (50 threads)...");
    let q = BoundedQueue::<cdDB::PartitionCommand, 262144>::new_arc();
    let writer = UserWriter::new(q.clone());

    // Fill queue to capacity
    let mut filled_count = 0;
    while writer
        .try_send(WriteCommand::Delete { entity_id: filled_count + 1 })
        .is_ok()
    {
        filled_count += 1;
    }
    println!("  - Filled queue with {} items before try_send failed", filled_count);

    let start_time = Instant::now();
    let num_threads = 50;
    let mut handles = Vec::new();

    for t_id in 0..num_threads {
        let w_clone = writer.clone();
        handles.push(thread::spawn(move || {
            // Drop writer clone under full queue conditions
            drop(w_clone);
            t_id
        }));
    }

    let q_clone = q.clone();
    let is_done = std::sync::Arc::new(core::sync::atomic::AtomicBool::new(false));
    let is_done_clone = is_done.clone();
    let consumer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        while !is_done_clone.load(core::sync::atomic::Ordering::Relaxed) {
            while q_clone.pop().is_some() {}
            thread::yield_now();
        }
    });

    drop(writer); // Drop main writer too

    for h in handles {
        h.join().expect("UserWriter drop thread panicked");
    }
    
    is_done.store(true, core::sync::atomic::Ordering::Relaxed);
    consumer.join().unwrap();

    let elapsed = start_time.elapsed();
    println!("[VERDICT] All 50 UserWriter::drop threads completed cleanly in {:?}", elapsed);
    assert!(elapsed < Duration::from_secs(5), "UserWriter::drop took too long!");
}

#[test]
fn test_user_writer_drop_multithreaded_contention_stress() {
    println!("[STRESS TEST] UserWriter contention & continuous drop/send stress...");
    let q = BoundedQueue::<cdDB::PartitionCommand, 262144>::new_arc();
    let writer = UserWriter::new(q.clone());
    let stop_flag = Arc::new(AtomicBool::new(false));
    let total_drops = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::new();

    // 1. Drain thread
    let q_drain = q.clone();
    let stop_drain = stop_flag.clone();
    handles.push(thread::spawn(move || {
        let mut count = 0;
        while !stop_drain.load(Ordering::Relaxed) {
            if q_drain.pop().is_some() {
                count += 1;
            } else {
                thread::yield_now();
            }
        }
        let _ = count;
    }));

    // 2. Active senders & droppers (20 threads)
    for _ in 0..20 {
        let w = writer.clone();
        let stop = stop_flag.clone();
        let drops = total_drops.clone();
        handles.push(thread::spawn(move || {
            let mut ops = 0;
            while !stop.load(Ordering::Relaxed) && ops < 10000 {
                let temp_w = w.clone();
                let _ = temp_w.try_send(WriteCommand::Delete { entity_id: ops });
                drop(temp_w); // Drop under contention
                drops.fetch_add(1, Ordering::Relaxed);
                ops += 1;
            }
        }));
    }

    // Run for 500ms or until threads finish
    thread::sleep(Duration::from_millis(500));
    stop_flag.store(true, Ordering::Relaxed);

    for h in handles {
        let _ = h.join();
    }

    println!("[VERDICT] Completed {} UserWriter clone & drop ops under high contention", total_drops.load(Ordering::Relaxed));
}

#[test]
fn test_cd_db_column_array_cas_lock_64_threads_stress() {
    println!("[STRESS TEST] 64 threads hammering ColumnArray::acquire_lock() spin-backoff CAS...");
    let col = Arc::new(ColumnArray::<u64, 1024>::new());
    let workers_ptr = Arc::new(AtomicPtr::new(core::ptr::null_mut()));
    let qsbr = Arc::new(std::sync::Mutex::new(QsbrManager::new(workers_ptr)));

    let num_writers = 64;
    let ops_per_writer = 1000;
    let start_time = Instant::now();
    let mut handles = Vec::new();

    for writer_id in 0..num_writers {
        let col_clone = col.clone();
        let qsbr_clone = qsbr.clone();

        handles.push(thread::spawn(move || {
            let mut local_succ = 0;
            for i in 0..ops_per_writer {
                let val = (writer_id as u64) * 100000 + (i as u64);
                
                col_clone.acquire_lock();
                let mut next_data = load_clone(&col_clone.data);
                next_data.push(val);
                let old_ptr = swap_ptr(&col_clone.data, next_data);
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

    println!("[VERDICT] 64 Writers completed {} total ops in {:?}", total_ops, elapsed);
    assert_eq!(total_ops, num_writers * ops_per_writer);
    assert_eq!(final_len, num_writers * ops_per_writer);
}

#[test]
fn test_arc_swap_option_multithreaded_stress() {
    println!("[STRESS TEST] 32 threads hammering ArcSwapOption multithreaded swap & load...");
    let opt = Arc::new(arc_swap::ArcSwapOption::empty());
    let num_threads = 32;
    let ops_per_thread = 5000;
    let start_time = Instant::now();
    let mut handles = Vec::new();

    for t_id in 0..num_threads {
        let opt_clone = opt.clone();
        handles.push(thread::spawn(move || {
            for i in 0..ops_per_thread {
                if (t_id + i) % 2 == 0 {
                    let val = Arc::new(format!("val-{}-{}", t_id, i));
                    opt_clone.store(Some(val));
                } else {
                    let loaded = opt_clone.load();
                    let _ = loaded.as_ref();
                }
                if i % 100 == 0 {
                    let _ = opt_clone.swap(None);
                }
            }
        }));
    }

    for h in handles {
        h.join().expect("ArcSwapOption thread panicked!");
    }

    let elapsed = start_time.elapsed();
    println!("[VERDICT] 32 threads finished ArcSwapOption stress in {:?}", elapsed);
}

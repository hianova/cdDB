#![cfg(feature = "dualcache-ff")]
#![forbid(unsafe_code)]

extern crate alloc;

use alloc::sync::Arc;
use alloc::vec::Vec;
use cd_db::{CompressedWarmStore, EmbeddedDb, MemoryFs, entity_with_int};
#[cfg(feature = "std")]
use cd_db::{CacheConfig, TtlEntityCache};

#[test]
fn embedded_db_ttl_expiry_and_idle_next_deadline() {
    let fs = Arc::new(MemoryFs::new());
    let db = EmbeddedDb::<16>::open_memory("/v4_ttl", fs, true).unwrap();
    assert_eq!(db.ttl_cache().next_deadline_tick(), None);
    assert_eq!(db.ttl_cache().active_timers(), 0);

    let handle = db.ttl_cache().register_thread();
    assert!(
        db.insert_entity_with_ttl(entity_with_int(101, "score", 42), 50, 100, &handle)
            .unwrap()
    );
    assert!(
        db.insert_entity_with_ttl(entity_with_int(102, "score", 84), 200, 100, &handle)
            .unwrap()
    );

    assert_eq!(db.ttl_cache().next_deadline_tick(), Some(150));
    assert!(db.ttl_cache().active_timers() >= 2);

    // Before deadline 150: both entities hit live in TTL cache.
    assert_eq!(
        db.get_entity_ttl(101, 149, &handle)
            .unwrap()
            .attributes_int
            .get("score")
            .copied(),
        Some(42)
    );
    // Lazy expiry at exact deadline 150: entity 101 returns None immediately.
    assert!(db.get_entity_ttl(101, 150, &handle).is_none());
    assert_eq!(
        db.get_entity_ttl(102, 150, &handle)
            .unwrap()
            .attributes_int
            .get("score")
            .copied(),
        Some(84)
    );

    // Sweep expires 101 and advances next_deadline_tick to 300.
    let evicted = db.sweep_expired_entities(150, &handle);
    assert!(evicted >= 1);
    assert_eq!(db.ttl_cache().next_deadline_tick(), Some(300));

    // Durable DB retains entity 101 even after hot TTL cache eviction.
    assert_eq!(db.get_int(101, "score"), Some(42));

    // Sweeping past 300 drains all active timers cleanly -> None (0 wakeups).
    let _ = db.sweep_expired_entities(400, &handle);
    assert_eq!(db.ttl_cache().next_deadline_tick(), None);
    assert_eq!(db.ttl_cache().active_timers(), 0);
}

#[test]
fn embedded_db_compress_u32_column_to_warm_and_o1_lookup() {
    let n: usize = if cfg!(miri) { 128 } else { 4096 };
    let fs = Arc::new(MemoryFs::new());
    let db = EmbeddedDb::<16>::open_memory("/v4_warm", fs, false).unwrap();

    for i in 0..n {
        let score = 10_000 + ((i as u32) % 128);
        db.insert_entity(entity_with_int(i, "score", score)).unwrap();
    }

    let (raw_u32_bytes, comp_bytes) = db.compress_u32_column_to_warm("score").unwrap();
    assert_eq!(raw_u32_bytes, n * core::mem::size_of::<u32>());
    // 7 bits per element compresses >3x even compared to raw 32-bit integers.
    assert!(
        comp_bytes * 3 < raw_u32_bytes,
        "expected >3x compression over u32: raw={} comp={}",
        raw_u32_bytes,
        comp_bytes
    );

    for i in 0..n {
        let expected = 10_000 + ((i as u32) % 128);
        assert_eq!(db.get_warm_u32_at("score", i), Some(expected));
    }
    assert_eq!(db.get_warm_u32_at("score", n), None);

    let stats = db.warm_store_stats();
    assert_eq!(stats.pages, 1);
    assert!(stats.compressed_bytes > 0);
    assert!(stats.compression_ratio() > 1.0);
}

#[test]
fn compressed_warm_store_bit_exact_f64_roundtrip() {
    let mut store = CompressedWarmStore::new();
    let mut vals: Vec<f64> = Vec::with_capacity(512);
    vals.push(0.0);
    vals.push(-0.0);
    vals.push(f64::from_bits(1)); // min positive subnormal
    vals.push(f64::from_bits(0x0000_0000_0000_002a));
    vals.push(f64::INFINITY);
    vals.push(f64::NEG_INFINITY);
    vals.push(f64::from_bits(0x7ff8_0000_0000_0001)); // custom quiet NaN 1
    vals.push(f64::from_bits(0x7ff8_0000_0000_1337)); // custom quiet NaN 2
    let extra = if cfg!(miri) { 32 } else { 504 };
    for i in 0..extra {
        vals.push(1000.0 + (i as f64) * 0.25);
    }

    let (raw_bytes, comp_bytes) = store.store_f64_column(String::from("telemetry"), &vals);
    assert_eq!(raw_bytes, vals.len() * 8);
    assert!(comp_bytes > 0);

    let decoded = store.decode_f64_column("telemetry").unwrap();
    assert_eq!(decoded.len(), vals.len());
    for (idx, (got, exp)) in decoded.iter().zip(vals.iter()).enumerate() {
        assert_eq!(
            got.to_bits(),
            exp.to_bits(),
            "f64 bit mismatch at index {}: got={:#018x}, exp={:#018x}",
            idx,
            got.to_bits(),
            exp.to_bits()
        );
    }
}

#[cfg(feature = "std")]
#[test]
fn ttl_entity_cache_4_thread_concurrency() {
    let cache = Arc::new(TtlEntityCache::<16>::new(CacheConfig {
        daemon_mode: false,
    }));
    let main_h = cache.register_thread();
    let threads = if cfg!(miri) { 2 } else { 4 };
    let items = if cfg!(miri) { 24 } else { 200 };
    let steps = if cfg!(miri) { 40 } else { 500 };

    for id in 0..items {
        let ttl = if id % 2 == 0 { 50 } else { 500 };
        assert!(cache.insert_ttl(0, Arc::new(entity_with_int(id, "tier", id as u32)), ttl, 100, &main_h));
    }

    let mut handles = Vec::new();
    for tid in 0..threads {
        let c = Arc::clone(&cache);
        handles.push(std::thread::spawn(move || {
            let h = c.register_thread();
            for step in 0..steps {
                let id = (tid * 37 + step) % items;
                if let Some(ent) = c.get_live(0, id, 120, &h) {
                    assert_eq!(ent.attributes_int.get("tier").copied(), Some(id as u32));
                }
            }
        }));
    }
    for j in handles {
        j.join().unwrap();
    }

    // Expire even keys at tick 150, keep odd keys (deadline 600).
    let evicted = cache.sweep_expired(150, &main_h);
    assert!(evicted > 0);
    for id in 0..items {
        let got = cache.get_live(0, id, 150, &main_h);
        if id % 2 == 0 {
            assert!(got.is_none(), "expected even id {} to be expired", id);
        } else {
            assert!(got.is_some(), "expected odd id {} to remain live", id);
        }
    }
    let _ = cache.sweep_expired(700, &main_h);
    assert_eq!(cache.next_deadline_tick(), None);
}

#[cfg(feature = "std")]
#[test]
fn v5_compressed_warm_store_rcu_concurrent_reads() {
    let n = if cfg!(miri) { 64usize } else { 4096usize };
    let vals: Vec<u32> = (0..n).map(|i| 5_000 + ((i as u32) & 63)).collect();
    let store = Arc::new(CompressedWarmStore::new());
    let (raw_b, comp_b) = store.publish_u32_column(String::from("warm_col"), &vals);
    assert!(raw_b > comp_b);

    let threads = if cfg!(miri) { 2 } else { 4 };
    let reads = if cfg!(miri) { 32 } else { 2_000 };
    std::thread::scope(|s| {
        for tid in 0..threads {
            let st = Arc::clone(&store);
            s.spawn(move || {
                let mut rh = st.read_handle().unwrap();
                for step in 0..reads {
                    let idx = (tid * 17 + step) % n;
                    let expected = 5_000 + ((idx as u32) & 63);
                    assert_eq!(rh.get_u32_at("warm_col", idx), Some(expected));
                }
            });
        }
    });

    assert_eq!(store.stats().pages, 1);
    assert!(store.remove_concurrent("warm_col"));
    assert_eq!(store.len(), 0);
}

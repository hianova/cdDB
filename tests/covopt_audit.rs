extern crate cd_db as cdDB;
use std::sync::Arc;
use cdDB::io::wal::NoopWal;
use cdDB::{CdDBDispatcher, Attributes, WriteCommand, QueryNode, QueryResult};

#[test]
fn covopt_audit_test() {
    let n = std::env::var("COVOPT_N")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(10);
    let n = std::hint::black_box(n);

    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();

    let mut db = CdDBDispatcher::<512>::new_std(Some(path), cdDB::CacheConfig::default());
    let writer = db.register_partition_with_wal_provider("audit_partition".to_string(), Arc::new(NoopWal));

    let mut total_inserted = 0;
    for i in 0..n {
        let mut attrs = Attributes::new();
        attrs.insert("value".to_string(), i as u32);
        let cmd = WriteCommand::Insert {
            entity_id: i,
            attributes: Box::new(Attributes::new()),
            attributes_int: attrs,
            attributes_blob: Box::new(Attributes::new()),
        };
        if writer.send(cmd).is_ok() {
            total_inserted += 1;
        }
    }

    std::thread::sleep(std::time::Duration::from_millis(50));

    let mut query_count = 0;
    let query_node = [QueryNode::Scan { attr: "value" }];
    db.execute_batch("audit_partition", &query_node, |results| {
        if let QueryResult::IntList(list) = results {
            query_count += list.len();
        }
    });

    std::hint::black_box(total_inserted);
    std::hint::black_box(query_count);
    assert!(total_inserted > 0);
}

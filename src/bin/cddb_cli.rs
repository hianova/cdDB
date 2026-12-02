#![forbid(unsafe_code)]

use std::env;
use std::fs;
use std::process;

#[cfg(feature = "dualcache-ff")]
use cd_db::CompressedWarmStore;
use cd_db::{
    AggregateOp, AggregateOutput, CmpOp, ColumnData, ColumnarSnapshotReader,
    ColumnarSnapshotWriter, DictColumn, EntityData, StdFs, TableEngine, WriteCommand, crc32_ieee,
    decode_frames, encode_frame, parse_query,
};

const HELP_TEXT: &str = "\
cddb_cli (cdDB v5.0.0) — Hardware-affinity DOD columnar + WAL + CDCS storage CLI

Usage:
  cddb_cli --help | -h
  cddb_cli selftest
  cddb_cli crc32 <hex_bytes>
  cddb_cli wal-encode <out_path> <count> [seed]
  cddb_cli wal-decode <path>
  cddb_cli snapshot-write <out_path> <rows> [seed]
  cddb_cli snapshot-verify <path> [int_col_name]
  cddb_cli column-query <rows> <thresh> [seed]
";

fn print_help() {
    print!("{HELP_TEXT}");
}

#[inline]
fn next_rng(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn decode_hex(s: &str) -> Result<Vec<u8>, String> {
    if !s.len().is_multiple_of(2) {
        return Err(String::from("hex string length must be even"));
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = (pair[0] as char)
            .to_digit(16)
            .ok_or_else(|| String::from("invalid hex digit"))?;
        let lo = (pair[1] as char)
            .to_digit(16)
            .ok_or_else(|| String::from("invalid hex digit"))?;
        out.push(((hi << 4) | lo) as u8);
    }
    Ok(out)
}

fn build_synthetic_entities(rows: usize, seed: u64) -> Vec<EntityData> {
    let mut rng = if seed == 0 { 0x9E37_79B9_7F4A_7C15 } else { seed };
    let tags = ["alpha", "beta", "gamma", "delta"];
    let mut entities = Vec::with_capacity(rows);
    for i in 0..rows {
        let r = next_rng(&mut rng);
        let score = (r % 10_000) as u32;
        let mut e = EntityData::new_empty(i);
        e.insert_int("score", score);
        e.insert_str("tag", String::from(tags[(r as usize) & 3]));
        e.insert_blob("payload", score.to_le_bytes().to_vec());
        entities.push(e);
    }
    entities
}

fn cmd_crc32(args: &[String]) -> Result<(), String> {
    let hex_arg = args.first().ok_or("usage: cddb_cli crc32 <hex_bytes>")?;
    let raw = decode_hex(hex_arg)?;
    let crc = crc32_ieee(&raw);
    println!("crc32=0x{crc:08x} len={}", raw.len());
    Ok(())
}

fn cmd_wal_encode(args: &[String]) -> Result<(), String> {
    if args.len() < 2 {
        return Err(String::from("usage: cddb_cli wal-encode <out_path> <count> [seed]"));
    }
    let out_path = &args[0];
    let count: usize = args[1]
        .parse()
        .map_err(|_| String::from("invalid count integer"))?;
    let seed: u64 = args
        .get(2)
        .map(|s| s.parse::<u64>())
        .transpose()
        .map_err(|_| String::from("invalid seed integer"))?
        .unwrap_or(0x9E37_79B9_7F4A_7C15);

    let entities = build_synthetic_entities(count, seed);
    let mut raw = Vec::with_capacity(count * 64);
    let mut scratch = Vec::with_capacity(64);
    for (idx, ent) in entities.into_iter().enumerate() {
        let cmd = if idx > 0 && idx % 11 == 0 {
            WriteCommand::Delete { entity_id: idx - 1 }
        } else {
            WriteCommand::Insert(ent)
        };
        scratch.clear();
        cmd.encode_into(&mut scratch);
        encode_frame(&scratch, &mut raw);
    }
    fs::write(out_path, &raw).map_err(|e| format!("write {out_path}: {e}"))?;
    println!("encoded={count} bytes={}", raw.len());
    Ok(())
}

fn cmd_wal_decode(args: &[String]) -> Result<(), String> {
    let path = args.first().ok_or("usage: cddb_cli wal-decode <path>")?;
    let raw = fs::read(path).map_err(|e| format!("read {path}: {e}"))?;
    let (frames, valid_end) = decode_frames(&raw);
    let mut valid_cmds = 0usize;
    for payload in &frames {
        if WriteCommand::decode(payload).is_some() {
            valid_cmds += 1;
        }
    }
    println!(
        "frames={} valid_cmds={} valid_end={} total={}",
        frames.len(),
        valid_cmds,
        valid_end,
        raw.len()
    );
    Ok(())
}

fn cmd_snapshot_write(args: &[String]) -> Result<(), String> {
    if args.len() < 2 {
        return Err(String::from(
            "usage: cddb_cli snapshot-write <out_path> <rows> [seed]",
        ));
    }
    let out_path = &args[0];
    let rows: usize = args[1]
        .parse()
        .map_err(|_| String::from("invalid rows integer"))?;
    let seed: u64 = args
        .get(2)
        .map(|s| s.parse::<u64>())
        .transpose()
        .map_err(|_| String::from("invalid seed integer"))?
        .unwrap_or(0x9E37_79B9_7F4A_7C15);

    let entities = build_synthetic_entities(rows, seed);
    let table = TableEngine::<8>::new();
    if !entities.is_empty() {
        table
            .apply_batch(&[WriteCommand::BatchInsert(entities)])
            .map_err(String::from)?;
    }
    let mut deletes = Vec::new();
    if rows >= 14 {
        for i in (0..rows).step_by(7) {
            deletes.push(WriteCommand::Delete { entity_id: i });
        }
        table.apply_batch(&deletes).map_err(String::from)?;
    }
    let live = table.live_entities();
    let mut writer = ColumnarSnapshotWriter::new();
    writer.add_table(&table)?;
    writer.write_to(&StdFs, out_path)?;
    println!("written live={live} path={out_path}");
    Ok(())
}

fn cmd_snapshot_verify(args: &[String]) -> Result<(), String> {
    let path = args
        .first()
        .ok_or("usage: cddb_cli snapshot-verify <path> [int_col_name]")?;
    let col_name = args.get(1).map(String::as_str).unwrap_or("score");

    let metas = ColumnarSnapshotReader::read_directory(&StdFs, path)?;
    let table = TableEngine::<8>::new();
    let live = ColumnarSnapshotReader::load_into_table(&StdFs, path, &table)?;
    let col = ColumnarSnapshotReader::load_u32_column(&StdFs, path, col_name)?;

    let count = match col.aggregate(AggregateOp::Count) {
        Some(AggregateOutput::Count(c)) => c,
        _ => 0,
    };
    let sum = match col.aggregate(AggregateOp::Sum) {
        Some(AggregateOutput::Sum(s)) => s,
        _ => 0,
    };
    let min = match col.aggregate(AggregateOp::Min) {
        Some(AggregateOutput::Min(m)) => m,
        _ => 0,
    };
    let max = match col.aggregate(AggregateOp::Max) {
        Some(AggregateOutput::Max(m)) => m,
        _ => 0,
    };
    let avg = match col.aggregate(AggregateOp::Avg) {
        Some(AggregateOutput::Avg(a)) => a,
        _ => 0.0,
    };

    println!(
        "ok live={live} cols={} count={count} sum={sum} min={min} max={max} avg={avg:.6}",
        metas.len()
    );
    Ok(())
}

fn cmd_column_query(args: &[String]) -> Result<(), String> {
    if args.len() < 2 {
        return Err(String::from(
            "usage: cddb_cli column-query <rows> <thresh> [seed]",
        ));
    }
    let rows: usize = args[0]
        .parse()
        .map_err(|_| String::from("invalid rows integer"))?;
    let thresh: u32 = args[1]
        .parse()
        .map_err(|_| String::from("invalid thresh integer"))?;
    let seed: u64 = args
        .get(2)
        .map(|s| s.parse::<u64>())
        .transpose()
        .map_err(|_| String::from("invalid seed integer"))?
        .unwrap_or(0x9E37_79B9_7F4A_7C15);

    let mut rng = if seed == 0 { 0x9E37_79B9_7F4A_7C15 } else { seed };
    let tags = ["alpha", "beta", "gamma", "delta"];
    let mut col = ColumnData::<u32>::with_capacity(rows);
    let mut dict = DictColumn::with_capacity(rows, 4);
    let mut dense_u32 = Vec::with_capacity(rows);

    for i in 0..rows {
        let r = next_rng(&mut rng);
        let v = (r % 10_000) as u32;
        let tag = tags[(r as usize) & 3];
        if i % 8 == 0 {
            col.set(i, v);
            col.clear_slot(i);
            dict.set(i, tag);
            dict.clear_slot(i);
        } else {
            col.set(i, v);
            dict.set(i, tag);
            dense_u32.push(v);
        }
    }

    let count_gt = col.count_cmp(CmpOp::Gt, thresh);
    let sum_gt = col.sum_cmp(CmpOp::Gt, thresh);
    let count_alpha = dict.count_eq("alpha");
    let count_valid = match col.aggregate(AggregateOp::Count) {
        Some(AggregateOutput::Count(c)) => c,
        _ => 0,
    };
    let sum_valid = match col.aggregate(AggregateOp::Sum) {
        Some(AggregateOutput::Sum(s)) => s,
        _ => 0,
    };
    let min_valid = match col.aggregate(AggregateOp::Min) {
        Some(AggregateOutput::Min(m)) => m,
        _ => 0,
    };
    let max_valid = match col.aggregate(AggregateOp::Max) {
        Some(AggregateOutput::Max(m)) => m,
        _ => 0,
    };

    let query_str = format!("COUNT score > {thresh}; SUM score > {thresh}");
    let dsl_nodes = parse_query(&query_str)
        .map_err(|e| format!("parse_query failed: {e:?}"))?;
    let dsl_len = dsl_nodes.len();

    #[cfg(feature = "dualcache-ff")]
    let warm_ok = {
        let warm = CompressedWarmStore::<8>::new_with_threads();
        let _ = warm.publish_u32_column(String::from("dense"), &dense_u32);
        warm.decode_u32_column("dense").as_deref() == Some(dense_u32.as_slice())
    };
    #[cfg(not(feature = "dualcache-ff"))]
    let warm_ok = true;

    println!(
        "valid={count_valid} sum={sum_valid} min={min_valid} max={max_valid} count_gt={count_gt} sum_gt={sum_gt} alpha={count_alpha} dsl_nodes={dsl_len} warm_ok={warm_ok}",
    );
    Ok(())
}

fn cmd_selftest() -> Result<(), String> {
    if crc32_ieee(b"123456789") != 0xCBF4_3926 {
        return Err(String::from("crc32 standard vector mismatch"));
    }
    let entities = build_synthetic_entities(64, 0xCAFE_BABE_0000_0001);
    let mut raw = Vec::new();
    let mut scratch = Vec::new();
    for e in &entities {
        scratch.clear();
        WriteCommand::Insert(e.clone()).encode_into(&mut scratch);
        encode_frame(&scratch, &mut raw);
    }
    let (frames, valid_end) = decode_frames(&raw);
    if frames.len() != entities.len() || valid_end != raw.len() {
        return Err(String::from("selftest WAL roundtrip mismatch"));
    }
    println!("selftest ok crc32=0x{:08x} frames={}", crc32_ieee(b"123456789"), frames.len());
    Ok(())
}

fn run() -> Result<(), String> {
    let args: Vec<String> = env::args().skip(1).collect();
    let Some(cmd) = args.first() else {
        print_help();
        return Ok(());
    };
    match cmd.as_str() {
        "--help" | "-h" | "help" => {
            print_help();
            Ok(())
        }
        "selftest" => cmd_selftest(),
        "crc32" => cmd_crc32(&args[1..]),
        "wal-encode" => cmd_wal_encode(&args[1..]),
        "wal-decode" => cmd_wal_decode(&args[1..]),
        "snapshot-write" => cmd_snapshot_write(&args[1..]),
        "snapshot-verify" => cmd_snapshot_verify(&args[1..]),
        "column-query" => cmd_column_query(&args[1..]),
        other => Err(format!("unknown subcommand: {other}")),
    }
}

fn main() {
    if let Err(err) = run() {
        eprintln!("error: {err}");
        process::exit(1);
    }
}

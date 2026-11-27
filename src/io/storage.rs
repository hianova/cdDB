//! Safe CRC32-framed append-only entity storage (`entities.bin`) with zero unsafe code.

use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use no_std_tool::sync::SpinMutex;
use no_std_tool::{QsbrCollector, QsbrGuard, RcuCell};

use crate::core::codec::{FRAME_HEADER_LEN, FRAME_MAGIC, crc32_ieee, encode_frame, read_u64};
use crate::core::commands::{AHashMap, EntityData, WriteCommand, new_ahash_map};
use crate::io::platform::FileSystem;

/// Splits a batch of [`WriteCommand`]s into flat entity upserts and entity deletions for storage.
pub fn collect_storage_ops(cmds: &[WriteCommand]) -> (Vec<EntityData>, Vec<usize>) {
    let mut upserts = Vec::new();
    let mut deletes = Vec::new();
    for cmd in cmds {
        match cmd {
            WriteCommand::Insert(e) => upserts.push(e.clone()),
            WriteCommand::BatchInsert(list) => upserts.extend(list.iter().cloned()),
            WriteCommand::Delete { entity_id } => deletes.push(*entity_id),
        }
    }
    (upserts, deletes)
}

const RECORD_ENTITY: u8 = 0;
const RECORD_TOMBSTONE: u8 = 1;

fn encode_entity_record(entity: &EntityData, out: &mut Vec<u8>) {
    let mut payload = Vec::with_capacity(64);
    payload.push(RECORD_ENTITY);
    entity.encode_into(&mut payload);
    encode_frame(&payload, out);
}

fn encode_tombstone_record(entity_id: usize, out: &mut Vec<u8>) {
    let mut payload = Vec::with_capacity(9);
    payload.push(RECORD_TOMBSTONE);
    payload.extend_from_slice(&(entity_id as u64).to_le_bytes());
    encode_frame(&payload, out);
}

#[derive(Copy, Clone, Debug)]
struct DiskEntry {
    offset: u64,
    frame_len: usize,
}

/// Safe append-only CRC32-verified persistence engine for `entities.bin` + wait-free RCU index.
pub struct Storage<const MAX_THREADS: usize = 64> {
    dir_path: String,
    data_path: String,
    fs: Arc<dyn FileSystem>,
    collector: Arc<QsbrCollector<MAX_THREADS>>,
    disk_index: RcuCell<AHashMap<usize, DiskEntry>, MAX_THREADS>,
    write_state: SpinMutex<AHashMap<usize, DiskEntry>>,
}

impl<const MAX_THREADS: usize> Storage<MAX_THREADS> {
    /// Opens `<dir_path>/entities.bin` via `fs`, validates every CRC32 frame, trims torn tails,
    /// and populates the wait-free RCU disk index.
    pub fn open(dir_path: String, fs: Arc<dyn FileSystem>) -> Result<Self, String> {
        fs.create_dir_all(&dir_path)?;
        let data_path = format!("{}/entities.bin", dir_path.trim_end_matches('/'));
        let mut initial_index = new_ahash_map();

        if fs.exists(&data_path) {
            let raw = fs.read_all(&data_path)?;
            let mut pos = 0usize;
            while pos + FRAME_HEADER_LEN <= raw.len() {
                if raw[pos..pos + 4] != FRAME_MAGIC {
                    break;
                }
                let payload_len =
                    u32::from_le_bytes([raw[pos + 4], raw[pos + 5], raw[pos + 6], raw[pos + 7]])
                        as usize;
                let expected_crc = u32::from_le_bytes([
                    raw[pos + 8],
                    raw[pos + 9],
                    raw[pos + 10],
                    raw[pos + 11],
                ]);
                let payload_start = pos + FRAME_HEADER_LEN;
                let Some(payload_end) = payload_start.checked_add(payload_len) else {
                    break;
                };
                if payload_end > raw.len() {
                    break;
                }
                let payload = &raw[payload_start..payload_end];
                if crc32_ieee(payload) != expected_crc {
                    break;
                }
                let frame_len = FRAME_HEADER_LEN + payload_len;
                match payload.first().copied() {
                    Some(RECORD_ENTITY) => {
                        let mut p = 1usize;
                        if let Some(entity) = EntityData::decode_from(payload, &mut p)
                            && p == payload.len()
                        {
                            initial_index.insert(
                                entity.entity_id,
                                DiskEntry {
                                    offset: pos as u64,
                                    frame_len,
                                },
                            );
                        }
                    }
                    Some(RECORD_TOMBSTONE) => {
                        let mut p = 1usize;
                        if let Some(eid) = read_u64(payload, &mut p)
                            && p == payload.len()
                        {
                            initial_index.remove(&(eid as usize));
                        }
                    }
                    _ => {}
                }
                pos = payload_end;
            }
            if pos < raw.len() {
                fs.truncate(&data_path, pos as u64)?;
            }
        }

        let index_clone = initial_index.clone();
        Ok(Self {
            dir_path,
            data_path,
            fs,
            collector: Arc::new(QsbrCollector::new()),
            disk_index: RcuCell::new(initial_index),
            write_state: SpinMutex::new(index_clone),
        })
    }

    pub fn data_path(&self) -> &str {
        &self.data_path
    }

    pub fn collector(&self) -> &Arc<QsbrCollector<MAX_THREADS>> {
        &self.collector
    }

    /// Replays all currently live (non-deleted) entities stored in `entities.bin`.
    pub fn load_all_live(&self) -> Result<Vec<EntityData>, String> {
        let mut part = self
            .collector
            .domain()
            .register()
            .ok_or_else(|| String::from("Storage QSBR slots exhausted"))?;
        let guard = part.pin();
        let idx = self.disk_index.load(&guard);
        let mut out = Vec::with_capacity(idx.len());
        for &entry in idx.values() {
            if let Some(entity) = self.read_entry(entry) {
                out.push(entity);
            }
        }
        Ok(out)
    }

    /// Appends a batch of entity upserts and tombstone deletions atomically to `entities.bin`.
    pub fn append_ops(&self, upserts: &[EntityData], deletes: &[usize]) -> Result<(), String> {
        if upserts.is_empty() && deletes.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::with_capacity(upserts.len() * 64 + deletes.len() * 24);
        enum OpPlan {
            Upsert {
                entity_id: usize,
                rel_offset: u64,
                frame_len: usize,
            },
            Delete {
                entity_id: usize,
            },
        }
        let mut plans = Vec::with_capacity(upserts.len() + deletes.len());

        for entity in upserts {
            let rel_offset = buf.len() as u64;
            encode_entity_record(entity, &mut buf);
            plans.push(OpPlan::Upsert {
                entity_id: entity.entity_id,
                rel_offset,
                frame_len: buf.len() - rel_offset as usize,
            });
        }
        for &eid in deletes {
            encode_tombstone_record(eid, &mut buf);
            plans.push(OpPlan::Delete { entity_id: eid });
        }

        let mut index = self
            .write_state
            .lock()
            .map_err(|_| String::from("Storage write_state lock poisoned"))?;
        let base_offset = self.fs.append_all(&self.data_path, &buf)?;
        for plan in plans {
            match plan {
                OpPlan::Upsert {
                    entity_id,
                    rel_offset,
                    frame_len,
                } => {
                    index.insert(
                        entity_id,
                        DiskEntry {
                            offset: base_offset + rel_offset,
                            frame_len,
                        },
                    );
                }
                OpPlan::Delete { entity_id } => {
                    index.remove(&entity_id);
                }
            }
        }
        self.disk_index.swap(index.clone(), &self.collector);
        drop(index);
        let _ = self.collector.collect();
        Ok(())
    }

    fn read_entry(&self, entry: DiskEntry) -> Option<EntityData> {
        let frame = self
            .fs
            .read_range(&self.data_path, entry.offset, entry.frame_len)
            .ok()?;
        if frame.len() < FRAME_HEADER_LEN || frame[0..4] != FRAME_MAGIC {
            return None;
        }
        let payload_len =
            u32::from_le_bytes([frame[4], frame[5], frame[6], frame[7]]) as usize;
        let expected_crc = u32::from_le_bytes([frame[8], frame[9], frame[10], frame[11]]);
        if FRAME_HEADER_LEN + payload_len != frame.len() {
            return None;
        }
        let payload = &frame[FRAME_HEADER_LEN..];
        if crc32_ieee(payload) != expected_crc || payload.first().copied() != Some(RECORD_ENTITY) {
            return None;
        }
        let mut p = 1usize;
        EntityData::decode_from(payload, &mut p).filter(|_| p == payload.len())
    }

    /// Reads one entity by ID under a caller's active QSBR guard, verifying CRC32.
    pub fn read_entity_guarded(
        &self,
        entity_id: usize,
        guard: &QsbrGuard<'_, MAX_THREADS>,
    ) -> Option<EntityData> {
        let entry = *self.disk_index.load(guard).get(&entity_id)?;
        self.read_entry(entry)
    }

    /// Convenience read registering a temporary QSBR guard for one-off cold lookups.
    pub fn read_entity(&self, entity_id: usize) -> Option<EntityData> {
        let mut part = self.collector.domain().register()?;
        let guard = part.pin();
        self.read_entity_guarded(entity_id, &guard)
    }

    /// Compacts `entities.bin` into a minimal snapshot of live entities using safe atomic rename.
    pub fn compact(&self) -> Result<usize, String> {
        let mut index = self
            .write_state
            .lock()
            .map_err(|_| String::from("Storage write_state lock poisoned"))?;
        let mut compacted_buf = Vec::new();
        let mut next_index = new_ahash_map();

        for (&eid, &entry) in index.iter() {
            if let Some(entity) = self.read_entry(entry) {
                let offset = compacted_buf.len() as u64;
                encode_entity_record(&entity, &mut compacted_buf);
                next_index.insert(
                    eid,
                    DiskEntry {
                        offset,
                        frame_len: compacted_buf.len() - offset as usize,
                    },
                );
            }
        }

        let tmp_path = format!("{}/entities.bin.tmp", self.dir_path.trim_end_matches('/'));
        self.fs.write_all(&tmp_path, &compacted_buf)?;
        self.fs.rename(&tmp_path, &self.data_path)?;

        let count = next_index.len();
        *index = next_index.clone();
        self.disk_index.swap(next_index, &self.collector);
        drop(index);
        let _ = self.collector.collect();
        Ok(count)
    }

    pub fn live_count(&self) -> usize {
        self.write_state.lock().map(|g| g.len()).unwrap_or(0)
    }
}

/// Replays committed records from `storage` followed by uncompacted frames in `wal` into `table`.
pub fn recover_into_table<const B: usize, const M: usize>(
    storage: &Storage<M>,
    wal: &dyn crate::io::wal::WalProvider,
    table: &crate::core::column::TableEngine<B, M>,
) -> Result<(), String> {
    let persisted = storage.load_all_live()?;
    if !persisted.is_empty() {
        table
            .apply_batch(&[WriteCommand::BatchInsert(persisted)])
            .map_err(String::from)?;
    }
    let wal_cmds = wal.replay()?;
    if !wal_cmds.is_empty() {
        table.apply_batch(&wal_cmds).map_err(String::from)?;
    }
    Ok(())
}

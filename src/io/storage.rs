//! Safe CRC32-framed append-only entity storage (`entities.bin`) with persistent `BufWriter`,
//! lock-free `pread` reads under `std`, and zero unsafe code.

use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use no_std_tool::sync::SpinMutex;
use no_std_tool::{QsbrCollector, QsbrGuard, RcuCell};

use crate::core::codec::{FRAME_HEADER_LEN, FRAME_MAGIC, crc32_ieee, encode_frame, read_u64};
use crate::core::commands::{AHashMap, EntityData, WriteCommand, new_ahash_map};
use crate::io::platform::FileSystem;

/// Splits a batch of [`WriteCommand`]s into borrowed entity upserts and entity deletions for storage (zero deep clone).
pub fn collect_storage_op_refs(cmds: &[WriteCommand]) -> (Vec<&EntityData>, Vec<usize>) {
    let mut upserts = Vec::with_capacity(cmds.len());
    let mut deletes = Vec::new();
    for cmd in cmds {
        match cmd {
            WriteCommand::Insert(e) => upserts.push(e),
            WriteCommand::BatchInsert(list) => upserts.extend(list.iter()),
            WriteCommand::Delete { entity_id } => deletes.push(*entity_id),
        }
    }
    (upserts, deletes)
}

/// Splits a batch of [`WriteCommand`]s into owned entity upserts and entity deletions for storage.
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

fn encode_entity_record_with_scratch(
    entity: &EntityData,
    scratch: &mut Vec<u8>,
    out: &mut Vec<u8>,
) {
    scratch.clear();
    scratch.push(RECORD_ENTITY);
    entity.encode_into(scratch);
    encode_frame(scratch, out);
}

fn encode_tombstone_record(entity_id: usize, out: &mut Vec<u8>) {
    let mut payload = [0u8; 9];
    payload[0] = RECORD_TOMBSTONE;
    payload[1..9].copy_from_slice(&(entity_id as u64).to_le_bytes());
    encode_frame(&payload, out);
}

#[derive(Copy, Clone, Debug)]
struct DiskEntry {
    offset: u64,
    frame_len: usize,
}

const DISK_SHARDS: usize = if cfg!(miri) { 16 } else { 256 };

#[inline(always)]
const fn disk_shard_idx(entity_id: usize) -> usize {
    let mut x = entity_id as u64;
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    (x as usize) & (DISK_SHARDS - 1)
}

#[derive(Clone)]
struct ShardedDiskIndex {
    shards: [Arc<AHashMap<usize, DiskEntry>>; DISK_SHARDS],
    len: usize,
}

impl ShardedDiskIndex {
    fn new() -> Self {
        Self {
            shards: core::array::from_fn(|_| Arc::new(new_ahash_map())),
            len: 0,
        }
    }

    #[inline(always)]
    fn len(&self) -> usize {
        self.len
    }

    #[inline(always)]
    fn get(&self, entity_id: &usize) -> Option<&DiskEntry> {
        self.shards[disk_shard_idx(*entity_id)].get(entity_id)
    }

    #[inline]
    fn insert(&mut self, entity_id: usize, entry: DiskEntry) {
        let shard = &mut self.shards[disk_shard_idx(entity_id)];
        if Arc::make_mut(shard).insert(entity_id, entry).is_none() {
            self.len += 1;
        }
    }

    #[inline]
    fn remove(&mut self, entity_id: &usize) {
        let idx = disk_shard_idx(*entity_id);
        if !self.shards[idx].contains_key(entity_id) {
            return;
        }
        if Arc::make_mut(&mut self.shards[idx])
            .remove(entity_id)
            .is_some()
        {
            self.len -= 1;
        }
    }

    fn iter(&self) -> impl Iterator<Item = (&usize, &DiskEntry)> {
        self.shards.iter().flat_map(|s| s.iter())
    }

    fn values(&self) -> impl Iterator<Item = &DiskEntry> {
        self.shards.iter().flat_map(|s| s.values())
    }
}

#[cfg(feature = "std")]
mod std_io_impl {
    use alloc::format;
    use alloc::string::String;
    use alloc::vec::Vec;
    use std::fs::{File, OpenOptions};
    use std::io::{BufWriter, Write};
    use std::sync::Mutex;

    pub(crate) struct StdStorageIo {
        writer: Mutex<BufWriter<File>>,
        #[cfg(unix)]
        reader: File,
        #[cfg(not(unix))]
        reader: Mutex<File>,
    }

    impl StdStorageIo {
        pub fn open(path: &str) -> Result<Self, String> {
            let writer_file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(|e| format!("StdStorageIo open write({path}): {e}"))?;
            let reader_file =
                File::open(path).map_err(|e| format!("StdStorageIo open read({path}): {e}"))?;
            Ok(Self {
                writer: Mutex::new(BufWriter::with_capacity(64 * 1024, writer_file)),
                #[cfg(unix)]
                reader: reader_file,
                #[cfg(not(unix))]
                reader: Mutex::new(reader_file),
            })
        }

        pub fn append_bytes(&self, data: &[u8]) -> Result<(), String> {
            let mut w = self
                .writer
                .lock()
                .map_err(|_| String::from("StdStorageIo writer lock poisoned"))?;
            w.write_all(data)
                .map_err(|e| format!("StdStorageIo write: {e}"))?;
            w.flush()
                .map_err(|e| format!("StdStorageIo flush: {e}"))
        }

        pub fn sync(&self) -> Result<(), String> {
            let mut w = self
                .writer
                .lock()
                .map_err(|_| String::from("StdStorageIo writer lock poisoned"))?;
            w.flush()
                .map_err(|e| format!("StdStorageIo flush: {e}"))?;
            w.get_ref()
                .sync_data()
                .map_err(|e| format!("StdStorageIo sync_data: {e}"))
        }

        #[inline]
        pub fn read_exact_at(&self, offset: u64, len: usize) -> Option<Vec<u8>> {
            let mut buf = alloc::vec![0u8; len];
            #[cfg(unix)]
            {
                use std::os::unix::fs::FileExt;
                self.reader.read_exact_at(&mut buf, offset).ok()?;
            }
            #[cfg(not(unix))]
            {
                use std::io::{Read, Seek, SeekFrom};
                let mut r = self.reader.lock().ok()?;
                r.seek(SeekFrom::Start(offset)).ok()?;
                r.read_exact(&mut buf).ok()?;
            }
            Some(buf)
        }
    }
}

#[cfg(feature = "std")]
use std_io_impl::StdStorageIo;

struct WriteState {
    index: ShardedDiskIndex,
    next_offset: u64,
    #[cfg(feature = "std")]
    io: Option<Arc<StdStorageIo>>,
}

/// Safe append-only CRC32-verified persistence engine for `entities.bin` + wait-free RCU index.
pub struct Storage<const MAX_THREADS: usize = 64> {
    dir_path: String,
    data_path: String,
    fs: Arc<dyn FileSystem>,
    collector: Arc<QsbrCollector<MAX_THREADS>>,
    disk_index: RcuCell<ShardedDiskIndex, MAX_THREADS>,
    #[cfg(feature = "std")]
    std_io: RcuCell<Option<Arc<StdStorageIo>>, MAX_THREADS>,
    write_state: SpinMutex<WriteState>,
}

impl<const MAX_THREADS: usize> Storage<MAX_THREADS> {
    /// Opens `<dir_path>/entities.bin` via `fs`, validates every CRC32 frame, trims torn tails,
    /// opens persistent handles when running on `StdFs`, and populates the wait-free RCU disk index.
    pub fn open(dir_path: String, fs: Arc<dyn FileSystem>) -> Result<Self, String> {
        fs.create_dir_all(&dir_path)?;
        let data_path = format!("{}/entities.bin", dir_path.trim_end_matches('/'));
        let mut initial_index = ShardedDiskIndex::new();
        let mut valid_len = 0u64;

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
            valid_len = pos as u64;
        }

        #[cfg(feature = "std")]
        let io_opt = if fs.is_std() {
            Some(Arc::new(StdStorageIo::open(&data_path)?))
        } else {
            None
        };

        let index_clone = initial_index.clone();
        Ok(Self {
            dir_path,
            data_path,
            fs,
            collector: Arc::new(QsbrCollector::new()),
            disk_index: RcuCell::new(initial_index),
            #[cfg(feature = "std")]
            std_io: RcuCell::new(io_opt.clone()),
            write_state: SpinMutex::new(WriteState {
                index: index_clone,
                next_offset: valid_len,
                #[cfg(feature = "std")]
                io: io_opt,
            }),
        })
    }

    pub fn data_path(&self) -> &str {
        &self.data_path
    }

    pub fn collector(&self) -> &Arc<QsbrCollector<MAX_THREADS>> {
        &self.collector
    }

    fn decode_frame_bytes(frame: &[u8]) -> Option<EntityData> {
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

    fn read_entry_with_guard(
        &self,
        entry: DiskEntry,
        guard: &QsbrGuard<'_, MAX_THREADS>,
    ) -> Option<EntityData> {
        #[cfg(feature = "std")]
        if let Some(io) = self.std_io.load(guard).as_ref() {
            let frame = io.read_exact_at(entry.offset, entry.frame_len)?;
            return Self::decode_frame_bytes(&frame);
        }
        #[cfg(not(feature = "std"))]
        let _ = guard;
        let frame = self
            .fs
            .read_range(&self.data_path, entry.offset, entry.frame_len)
            .ok()?;
        Self::decode_frame_bytes(&frame)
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
            if let Some(entity) = self.read_entry_with_guard(entry, &guard) {
                out.push(entity);
            }
        }
        Ok(out)
    }

    /// Appends a batch of borrowed entity upserts and tombstone deletions atomically to `entities.bin` (zero entity clone).
    pub fn append_op_refs(&self, upserts: &[&EntityData], deletes: &[usize]) -> Result<(), String> {
        if upserts.is_empty() && deletes.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::with_capacity(upserts.len() * 64 + deletes.len() * 24);
        let mut scratch = Vec::with_capacity(64);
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
            encode_entity_record_with_scratch(entity, &mut scratch, &mut buf);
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

        let mut state = self
            .write_state
            .lock()
            .map_err(|_| String::from("Storage write_state lock poisoned"))?;
        #[cfg(feature = "std")]
        let base_offset = if let Some(ref io) = state.io {
            io.append_bytes(&buf)?;
            state.next_offset
        } else {
            self.fs.append_all(&self.data_path, &buf)?
        };
        #[cfg(not(feature = "std"))]
        let base_offset = self.fs.append_all(&self.data_path, &buf)?;

        state.next_offset = base_offset + buf.len() as u64;
        for plan in plans {
            match plan {
                OpPlan::Upsert {
                    entity_id,
                    rel_offset,
                    frame_len,
                } => {
                    state.index.insert(
                        entity_id,
                        DiskEntry {
                            offset: base_offset + rel_offset,
                            frame_len,
                        },
                    );
                }
                OpPlan::Delete { entity_id } => {
                    state.index.remove(&entity_id);
                }
            }
        }
        self.disk_index.swap(state.index.clone(), &self.collector);
        drop(state);
        let _ = self.collector.collect();
        Ok(())
    }

    /// Appends a batch of entity upserts and tombstone deletions atomically to `entities.bin`.
    pub fn append_ops(&self, upserts: &[EntityData], deletes: &[usize]) -> Result<(), String> {
        let refs: Vec<&EntityData> = upserts.iter().collect();
        self.append_op_refs(&refs, deletes)
    }

    /// Reads one entity by ID under a caller's active QSBR guard (lock-free `pread` on `std`).
    #[inline]
    pub fn read_entity_guarded(
        &self,
        entity_id: usize,
        guard: &QsbrGuard<'_, MAX_THREADS>,
    ) -> Option<EntityData> {
        let entry = *self.disk_index.load(guard).get(&entity_id)?;
        self.read_entry_with_guard(entry, guard)
    }

    /// Convenience read registering a temporary QSBR guard for one-off cold lookups.
    #[inline]
    pub fn read_entity(&self, entity_id: usize) -> Option<EntityData> {
        let mut part = self.collector.domain().register()?;
        let guard = part.pin();
        self.read_entity_guarded(entity_id, &guard)
    }

    /// Compacts `entities.bin` into a minimal snapshot of live entities using safe atomic rename
    /// and atomically swaps persistent read/write file descriptors via RCU.
    pub fn compact(&self) -> Result<usize, String> {
        let mut state = self
            .write_state
            .lock()
            .map_err(|_| String::from("Storage write_state lock poisoned"))?;
        let mut compacted_buf = Vec::new();
        let mut scratch = Vec::with_capacity(64);
        let mut next_index = ShardedDiskIndex::new();

        let entries: Vec<(usize, DiskEntry)> =
            state.index.iter().map(|(&k, &v)| (k, v)).collect();
        for (eid, entry) in entries {
            #[cfg(feature = "std")]
            let frame_opt = if let Some(ref io) = state.io {
                io.read_exact_at(entry.offset, entry.frame_len)
            } else {
                self.fs
                    .read_range(&self.data_path, entry.offset, entry.frame_len)
                    .ok()
            };
            #[cfg(not(feature = "std"))]
            let frame_opt = self
                .fs
                .read_range(&self.data_path, entry.offset, entry.frame_len)
                .ok();

            if let Some(frame) = frame_opt
                && let Some(entity) = Self::decode_frame_bytes(&frame)
            {
                let offset = compacted_buf.len() as u64;
                encode_entity_record_with_scratch(&entity, &mut scratch, &mut compacted_buf);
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
        state.index = next_index.clone();
        state.next_offset = compacted_buf.len() as u64;

        #[cfg(feature = "std")]
        if self.fs.is_std() {
            let fresh_io = Arc::new(StdStorageIo::open(&self.data_path)?);
            state.io = Some(Arc::clone(&fresh_io));
            self.std_io.swap(Some(fresh_io), &self.collector);
        }

        self.disk_index.swap(next_index, &self.collector);
        drop(state);
        let _ = self.collector.collect();
        Ok(count)
    }

    /// Flushes and syncs persistent buffered storage writes to disk (`std` only).
    pub fn sync(&self) -> Result<(), String> {
        #[cfg(feature = "std")]
        {
            let state = self
                .write_state
                .lock()
                .map_err(|_| String::from("Storage write_state lock poisoned"))?;
            if let Some(ref io) = state.io {
                io.sync()?;
            }
        }
        Ok(())
    }

    pub fn live_count(&self) -> usize {
        self.write_state.lock().map(|g| g.index.len()).unwrap_or(0)
    }
}

/// Replays committed records from `storage` followed by uncompacted frames in `wal` into `table`,
/// backfilling any recovered WAL commands back into `storage` so `evict_cold()` stays consistent.
pub fn recover_into_table<const M: usize>(
    storage: &Storage<M>,
    wal: &dyn crate::io::wal::WalProvider,
    table: &crate::core::column::TableEngine<M>,
) -> Result<(), String> {
    let persisted = storage.load_all_live()?;
    if !persisted.is_empty() {
        table
            .apply_batch(&[WriteCommand::BatchInsert(persisted)])
            .map_err(String::from)?;
    }
    let wal_cmds = wal.replay()?;
    if !wal_cmds.is_empty() {
        let (upserts, deletes) = collect_storage_op_refs(&wal_cmds);
        storage.append_op_refs(&upserts, &deletes)?;
        storage.sync()?;
        wal.truncate()?;
        table.apply_batch(&wal_cmds).map_err(String::from)?;
    }
    Ok(())
}

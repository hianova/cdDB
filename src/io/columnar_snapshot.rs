//! Pure columnar snapshot format (`CDCS`) with CRC32-verified directory and
//! byte-range selective column projection via [`FileSystem::read_range`].

use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use no_std_tool::QsbrCollector;

use crate::core::codec::{crc32_ieee, read_bytes, read_u32, read_u64};
use crate::core::column::{
    ColumnArray, ColumnData, ColumnPage, PagedRowToEntity, ShardedEntityIndex, TableEngine,
    TableSnapshot,
};
use crate::core::commands::{AHashMap, EntityData, new_ahash_map_with_capacity};
use crate::core::dict::DictColumn;
use crate::io::platform::FileSystem;

const SNAPSHOT_MAGIC: [u8; 4] = *b"CDCS";
const SNAPSHOT_VERSION: u32 = 1;
const HEADER_LEN: usize = 20; // [magic:4][version:4][dir_offset:8][dir_len:4]
const ROW_DIR_NAME: &str = "__row_dir__";

/// Column storage tag recorded inside a `CDCS` snapshot directory.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ColumnKind {
    RowDir = 0,
    IntU32 = 1,
    Str = 2,
    Blob = 3,
    Dict = 4,
}

impl ColumnKind {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::RowDir),
            1 => Some(Self::IntU32),
            2 => Some(Self::Str),
            3 => Some(Self::Blob),
            4 => Some(Self::Dict),
            _ => None,
        }
    }
}

/// Public metadata describing one persisted column inside a `CDCS` snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnMeta {
    pub name: String,
    pub kind: ColumnKind,
    pub offset: u64,
    pub byte_len: u32,
}

#[derive(Clone, Debug)]
struct DirEntry {
    meta: ColumnMeta,
    crc32: u32,
}

fn encode_paged_bytes_column<T: Default + Clone>(
    col: &ColumnData<T>,
    out: &mut Vec<u8>,
    as_bytes: fn(&T) -> &[u8],
) {
    out.extend_from_slice(&(col.len() as u64).to_le_bytes());
    let pages = col.pages();
    out.extend_from_slice(&(pages.len() as u32).to_le_bytes());
    for page in pages {
        out.extend_from_slice(&(page.data.len() as u32).to_le_bytes());
        out.extend_from_slice(&(page.valid.len() as u32).to_le_bytes());
        for &w in &page.valid {
            out.extend_from_slice(&w.to_le_bytes());
        }
        for (idx, val) in page.data.iter().enumerate() {
            if page.is_valid(idx) {
                let bytes = as_bytes(val);
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(bytes);
            }
        }
    }
}

fn decode_paged_bytes_column<T: Default + Clone>(
    buf: &[u8],
    pos: &mut usize,
    from_bytes: fn(&[u8]) -> Option<T>,
) -> Option<ColumnData<T>> {
    let len = read_u64(buf, pos)? as usize;
    let num_pages = read_u32(buf, pos)? as usize;
    if num_pages > buf.len().saturating_sub(*pos) {
        return None;
    }
    let mut pages = Vec::with_capacity(num_pages);
    for _ in 0..num_pages {
        let data_len = read_u32(buf, pos)? as usize;
        let valid_len = read_u32(buf, pos)? as usize;
        if valid_len.saturating_mul(8) > buf.len().saturating_sub(*pos) {
            return None;
        }
        let mut valid = Vec::with_capacity(valid_len);
        for _ in 0..valid_len {
            valid.push(read_u64(buf, pos)?);
        }
        if data_len > buf.len().saturating_sub(*pos).saturating_add(data_len) {
            return None;
        }
        let mut data = Vec::with_capacity(data_len);
        for idx in 0..data_len {
            let block = idx >> 6;
            let bit = idx & 63;
            let is_valid = block < valid.len() && ((valid[block] >> bit) & 1) != 0;
            if is_valid {
                let raw = read_bytes(buf, pos)?;
                data.push(from_bytes(raw)?);
            } else {
                data.push(T::default());
            }
        }
        pages.push(Arc::new(ColumnPage { data, valid }));
    }
    Some(ColumnData::from_pages(pages, len))
}

fn encode_row_dir<const M: usize>(snap: &TableSnapshot<M>, out: &mut Vec<u8>) {
    out.extend_from_slice(&(snap.entity_to_row.len() as u64).to_le_bytes());
    for (&eid, &row) in snap.entity_to_row.iter() {
        out.extend_from_slice(&(eid as u64).to_le_bytes());
        out.extend_from_slice(&(row as u64).to_le_bytes());
    }
    out.extend_from_slice(&(snap.row_to_entity.len() as u64).to_le_bytes());
    for slot in snap.row_to_entity.iter() {
        let encoded = slot.map_or(u64::MAX, |eid| eid as u64);
        out.extend_from_slice(&encoded.to_le_bytes());
    }
    out.extend_from_slice(&(snap.free_rows.len() as u64).to_le_bytes());
    for &r in snap.free_rows.iter() {
        out.extend_from_slice(&(r as u64).to_le_bytes());
    }
}

struct RowDirData {
    entity_to_row: ShardedEntityIndex,
    row_to_entity: PagedRowToEntity,
    free_rows: Arc<Vec<usize>>,
}

fn decode_row_dir(buf: &[u8]) -> Option<RowDirData> {
    let mut pos = 0usize;
    let map_len = read_u64(buf, &mut pos)? as usize;
    if map_len.saturating_mul(16) > buf.len().saturating_sub(pos) {
        return None;
    }
    let mut entity_to_row = ShardedEntityIndex::new();
    for _ in 0..map_len {
        let eid = read_u64(buf, &mut pos)? as usize;
        let row = read_u64(buf, &mut pos)? as usize;
        entity_to_row.insert(eid, row);
    }

    let r2e_len = read_u64(buf, &mut pos)? as usize;
    if r2e_len.saturating_mul(8) > buf.len().saturating_sub(pos) {
        return None;
    }
    let mut row_to_entity = PagedRowToEntity::new();
    for _ in 0..r2e_len {
        let raw = read_u64(buf, &mut pos)?;
        row_to_entity.push(if raw == u64::MAX {
            None
        } else {
            Some(raw as usize)
        });
    }

    let free_len = read_u64(buf, &mut pos)? as usize;
    if free_len.saturating_mul(8) > buf.len().saturating_sub(pos) {
        return None;
    }
    let mut free_rows = Vec::with_capacity(free_len);
    for _ in 0..free_len {
        free_rows.push(read_u64(buf, &mut pos)? as usize);
    }
    if pos != buf.len() {
        return None;
    }
    Some(RowDirData {
        entity_to_row,
        row_to_entity,
        free_rows: Arc::new(free_rows),
    })
}

fn wrap_columns<T: Default + Clone + Send + Sync + 'static, const M: usize>(
    cols: AHashMap<String, ColumnData<T>>,
    collector: &QsbrCollector<M>,
) -> AHashMap<String, Arc<ColumnArray<T, M>>> {
    let mut out = new_ahash_map_with_capacity(cols.len());
    for (name, data) in cols {
        let arr = Arc::new(ColumnArray::new());
        arr.swap(data, collector);
        out.insert(name, arr);
    }
    out
}

/// Builder writing typed DOD columns, dictionary columns, and full [`TableEngine`] snapshots
/// into an atomic CRC32-verified `CDCS` image.
pub struct ColumnarSnapshotWriter {
    image: Vec<u8>,
    entries: Vec<DirEntry>,
}

impl Default for ColumnarSnapshotWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl ColumnarSnapshotWriter {
    pub fn new() -> Self {
        let mut image = Vec::with_capacity(256);
        image.resize(HEADER_LEN, 0);
        Self {
            image,
            entries: Vec::new(),
        }
    }

    fn append_section(&mut self, name: &str, kind: ColumnKind, encode: impl FnOnce(&mut Vec<u8>)) {
        let offset = self.image.len() as u64;
        encode(&mut self.image);
        let section = &self.image[offset as usize..];
        let byte_len = section.len() as u32;
        let crc32 = crc32_ieee(section);
        self.entries.push(DirEntry {
            meta: ColumnMeta {
                name: String::from(name),
                kind,
                offset,
                byte_len,
            },
            crc32,
        });
    }

    pub fn add_u32_column(&mut self, name: &str, col: &ColumnData<u32>) {
        self.append_section(name, ColumnKind::IntU32, |out| col.encode_u32_into(out));
    }

    pub fn add_str_column(&mut self, name: &str, col: &ColumnData<String>) {
        self.append_section(name, ColumnKind::Str, |out| {
            encode_paged_bytes_column(col, out, |s| s.as_bytes());
        });
    }

    pub fn add_blob_column(&mut self, name: &str, col: &ColumnData<Vec<u8>>) {
        self.append_section(name, ColumnKind::Blob, |out| {
            encode_paged_bytes_column(col, out, |b| b.as_slice());
        });
    }

    pub fn add_dict_column(&mut self, name: &str, col: &DictColumn) {
        self.append_section(name, ColumnKind::Dict, |out| col.encode_into(out));
    }

    /// Captures all resident rows and typed columns of `table` under a single QSBR pin.
    pub fn add_table<const M: usize>(&mut self, table: &TableEngine<M>) -> Result<(), String> {
        let mut part = table
            .collector()
            .domain()
            .register()
            .ok_or_else(|| String::from("QSBR slots exhausted"))?;
        let guard = part.pin();
        let snap = table.load_snapshot(&guard);
        self.append_section(ROW_DIR_NAME, ColumnKind::RowDir, |out| {
            encode_row_dir(snap, out);
        });
        for (name, arr) in &snap.int_cols {
            self.add_u32_column(name, arr.load(&guard));
        }
        for (name, arr) in &snap.str_cols {
            self.add_str_column(name, arr.load(&guard));
        }
        for (name, arr) in &snap.blob_cols {
            self.add_blob_column(name, arr.load(&guard));
        }
        Ok(())
    }

    /// Atomically writes `<path>.tmp` and renames to `path` via `fs`.
    pub fn write_to(&self, fs: &dyn FileSystem, path: &str) -> Result<(), String> {
        if let Some((parent, _)) = path.rsplit_once('/')
            && !parent.is_empty()
        {
            let _ = fs.create_dir_all(parent);
        }
        let mut dir_payload = Vec::with_capacity(self.entries.len() * 32 + 4);
        dir_payload.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for entry in &self.entries {
            let nb = entry.meta.name.as_bytes();
            dir_payload.extend_from_slice(&(nb.len() as u32).to_le_bytes());
            dir_payload.extend_from_slice(nb);
            dir_payload.push(entry.meta.kind as u8);
            dir_payload.extend_from_slice(&entry.meta.offset.to_le_bytes());
            dir_payload.extend_from_slice(&entry.meta.byte_len.to_le_bytes());
            dir_payload.extend_from_slice(&entry.crc32.to_le_bytes());
        }

        let dir_offset = self.image.len() as u64;
        let dir_crc = crc32_ieee(&dir_payload);
        let dir_len = (4 + dir_payload.len()) as u32;

        let mut out = Vec::with_capacity(self.image.len() + 4 + dir_payload.len());
        out.extend_from_slice(&self.image);
        out[0..4].copy_from_slice(&SNAPSHOT_MAGIC);
        out[4..8].copy_from_slice(&SNAPSHOT_VERSION.to_le_bytes());
        out[8..16].copy_from_slice(&dir_offset.to_le_bytes());
        out[16..20].copy_from_slice(&dir_len.to_le_bytes());
        out.extend_from_slice(&dir_crc.to_le_bytes());
        out.extend_from_slice(&dir_payload);

        let tmp = format!("{path}.tmp");
        fs.write_all(&tmp, &out)?;
        fs.rename(&tmp, path)
    }
}

/// Reader supporting O(directory) metadata inspection and byte-range selective column loads.
pub struct ColumnarSnapshotReader;

impl ColumnarSnapshotReader {
    fn parse_header_bytes(hdr: &[u8]) -> Result<(u64, u32), String> {
        if hdr.len() < HEADER_LEN || hdr[0..4] != SNAPSHOT_MAGIC {
            return Err(String::from("Invalid CDCS snapshot header"));
        }
        let ver = u32::from_le_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
        if ver != SNAPSHOT_VERSION {
            return Err(format!("Unsupported CDCS version: {ver}"));
        }
        let dir_offset = u64::from_le_bytes([
            hdr[8], hdr[9], hdr[10], hdr[11], hdr[12], hdr[13], hdr[14], hdr[15],
        ]);
        let dir_len = u32::from_le_bytes([hdr[16], hdr[17], hdr[18], hdr[19]]);
        if dir_len < 4 {
            return Err(String::from("Corrupted CDCS directory length"));
        }
        Ok((dir_offset, dir_len))
    }

    fn decode_dir_bytes(dir_bytes: &[u8]) -> Result<Vec<DirEntry>, String> {
        if dir_bytes.len() < 4 {
            return Err(String::from("Truncated CDCS directory"));
        }
        let expected_crc =
            u32::from_le_bytes([dir_bytes[0], dir_bytes[1], dir_bytes[2], dir_bytes[3]]);
        let payload = &dir_bytes[4..];
        if crc32_ieee(payload) != expected_crc {
            return Err(String::from("CDCS directory CRC32 mismatch"));
        }
        let mut pos = 0usize;
        let count = read_u32(payload, &mut pos)
            .ok_or_else(|| String::from("Truncated CDCS directory count"))?
            as usize;
        if count > payload.len().saturating_sub(pos) {
            return Err(String::from("Corrupted CDCS directory count"));
        }
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let nb = read_bytes(payload, &mut pos)
                .ok_or_else(|| String::from("Truncated CDCS column name"))?;
            let name = String::from(
                core::str::from_utf8(nb)
                    .map_err(|_| String::from("Invalid UTF-8 column name"))?,
            );
            let kind_raw = *payload
                .get(pos)
                .ok_or_else(|| String::from("Truncated CDCS column kind"))?;
            pos += 1;
            let kind = ColumnKind::from_u8(kind_raw)
                .ok_or_else(|| format!("Unknown CDCS column kind: {kind_raw}"))?;
            let offset = read_u64(payload, &mut pos)
                .ok_or_else(|| String::from("Truncated CDCS column offset"))?;
            let byte_len = read_u32(payload, &mut pos)
                .ok_or_else(|| String::from("Truncated CDCS column length"))?;
            let crc32 = read_u32(payload, &mut pos)
                .ok_or_else(|| String::from("Truncated CDCS column crc"))?;
            entries.push(DirEntry {
                meta: ColumnMeta {
                    name,
                    kind,
                    offset,
                    byte_len,
                },
                crc32,
            });
        }
        if pos != payload.len() {
            return Err(String::from("Trailing bytes in CDCS directory"));
        }
        Ok(entries)
    }

    fn read_entries_range(fs: &dyn FileSystem, path: &str) -> Result<Vec<DirEntry>, String> {
        let hdr = fs.read_range(path, 0, HEADER_LEN)?;
        let (dir_offset, dir_len) = Self::parse_header_bytes(&hdr)?;
        let dir_bytes = fs.read_range(path, dir_offset, dir_len as usize)?;
        Self::decode_dir_bytes(&dir_bytes)
    }

    fn load_section_verified(
        fs: &dyn FileSystem,
        path: &str,
        name: &str,
        kind: ColumnKind,
    ) -> Result<Vec<u8>, String> {
        let entries = Self::read_entries_range(fs, path)?;
        let entry = entries
            .into_iter()
            .find(|e| e.meta.name == name && e.meta.kind == kind)
            .ok_or_else(|| format!("Column '{name}' ({kind:?}) not found in {path}"))?;
        let raw = fs.read_range(path, entry.meta.offset, entry.meta.byte_len as usize)?;
        if crc32_ieee(&raw) != entry.crc32 {
            return Err(format!("CRC32 mismatch reading column '{name}'"));
        }
        Ok(raw)
    }

    /// Reads ONLY the 20-byte header and footer directory via [`FileSystem::read_range`].
    pub fn read_directory(fs: &dyn FileSystem, path: &str) -> Result<Vec<ColumnMeta>, String> {
        Ok(Self::read_entries_range(fs, path)?
            .into_iter()
            .map(|e| e.meta)
            .collect())
    }

    /// Selectively loads one `ColumnData<u32>` column via byte-range read without decoding other columns.
    pub fn load_u32_column(
        fs: &dyn FileSystem,
        path: &str,
        name: &str,
    ) -> Result<ColumnData<u32>, String> {
        let raw = Self::load_section_verified(fs, path, name, ColumnKind::IntU32)?;
        let mut pos = 0usize;
        let col = ColumnData::decode_u32_from(&raw, &mut pos)
            .ok_or_else(|| format!("Corrupted IntU32 column '{name}'"))?;
        if pos != raw.len() {
            return Err(format!("Trailing bytes in IntU32 column '{name}'"));
        }
        Ok(col)
    }

    /// Selectively loads one [`DictColumn`] via byte-range read without decoding other columns.
    pub fn load_dict_column(
        fs: &dyn FileSystem,
        path: &str,
        name: &str,
    ) -> Result<DictColumn, String> {
        let raw = Self::load_section_verified(fs, path, name, ColumnKind::Dict)?;
        let mut pos = 0usize;
        let col = DictColumn::decode_from(&raw, &mut pos)
            .ok_or_else(|| format!("Corrupted Dict column '{name}'"))?;
        if pos != raw.len() {
            return Err(format!("Trailing bytes in Dict column '{name}'"));
        }
        Ok(col)
    }

    /// Restores an entire `CDCS` snapshot directly into [`TableEngine`] at column-page granularity.
    pub fn load_into_table<const M: usize>(
        fs: &dyn FileSystem,
        path: &str,
        table: &TableEngine<M>,
    ) -> Result<usize, String> {
        let file = fs.read_all(path)?;
        let (dir_offset, dir_len) = Self::parse_header_bytes(&file)?;
        let dir_start = dir_offset as usize;
        let dir_end = dir_start
            .checked_add(dir_len as usize)
            .ok_or_else(|| String::from("CDCS directory offset overflow"))?;
        let dir_slice = file
            .get(dir_start..dir_end)
            .ok_or_else(|| String::from("Truncated CDCS directory slice"))?;
        let entries = Self::decode_dir_bytes(dir_slice)?;

        let mut row_dir: Option<RowDirData> = None;
        let mut int_cols = new_ahash_map_with_capacity(entries.len());
        let mut str_cols = new_ahash_map_with_capacity(entries.len());
        let mut blob_cols = new_ahash_map_with_capacity(entries.len());

        for entry in entries {
            let start = entry.meta.offset as usize;
            let end = start
                .checked_add(entry.meta.byte_len as usize)
                .ok_or_else(|| String::from("CDCS section overflow"))?;
            let section = file
                .get(start..end)
                .ok_or_else(|| String::from("Truncated CDCS column section"))?;
            if crc32_ieee(section) != entry.crc32 {
                return Err(format!("CRC32 mismatch in section '{}'", entry.meta.name));
            }
            match entry.meta.kind {
                ColumnKind::RowDir => {
                    row_dir = Some(
                        decode_row_dir(section)
                            .ok_or_else(|| String::from("Corrupted CDCS row directory"))?,
                    );
                }
                ColumnKind::IntU32 => {
                    let mut pos = 0usize;
                    let col = ColumnData::decode_u32_from(section, &mut pos)
                        .ok_or_else(|| format!("Corrupted IntU32 '{}'", entry.meta.name))?;
                    int_cols.insert(entry.meta.name, col);
                }
                ColumnKind::Str => {
                    let mut pos = 0usize;
                    let col = decode_paged_bytes_column(section, &mut pos, |b| {
                        core::str::from_utf8(b).ok().map(String::from)
                    })
                    .ok_or_else(|| format!("Corrupted Str '{}'", entry.meta.name))?;
                    str_cols.insert(entry.meta.name, col);
                }
                ColumnKind::Blob => {
                    let mut pos = 0usize;
                    let col =
                        decode_paged_bytes_column(section, &mut pos, |b| Some(b.to_vec()))
                            .ok_or_else(|| format!("Corrupted Blob '{}'", entry.meta.name))?;
                    blob_cols.insert(entry.meta.name, col);
                }
                ColumnKind::Dict => {
                    // Standalone Dict columns are expanded into Str columns if restored into TableEngine.
                    let mut pos = 0usize;
                    let dict_col = DictColumn::decode_from(section, &mut pos)
                        .ok_or_else(|| format!("Corrupted Dict '{}'", entry.meta.name))?;
                    let mut str_col = ColumnData::with_capacity(dict_col.len());
                    for row in 0..dict_col.len() {
                        if let Some(s) = dict_col.get(row) {
                            str_col.set(row, String::from(s));
                        }
                    }
                    str_cols.insert(entry.meta.name, str_col);
                }
            }
        }

        let dir = row_dir.ok_or_else(|| String::from("Missing CDCS row directory"))?;
        let live = dir.entity_to_row.len();
        let collector = table.collector();
        let next = TableSnapshot {
            entity_to_row: dir.entity_to_row,
            row_to_entity: dir.row_to_entity,
            free_rows: dir.free_rows,
            int_cols: wrap_columns(int_cols, collector),
            str_cols: wrap_columns(str_cols, collector),
            blob_cols: wrap_columns(blob_cols, collector),
        };
        table.replace_snapshot(next).map_err(String::from)?;
        Ok(live)
    }
}

/// Convenience helper extracting an [`EntityData`] directly via a [`ColumnarSnapshotWriter`].
pub fn write_entities_snapshot(
    fs: &dyn FileSystem,
    path: &str,
    entities: &[EntityData],
) -> Result<(), String> {
    let table = TableEngine::<8>::new();
    table
        .apply_batch(&[crate::core::commands::WriteCommand::BatchInsert(
            entities.to_vec(),
        )])
        .map_err(String::from)?;
    let mut writer = ColumnarSnapshotWriter::new();
    writer.add_table(&table)?;
    writer.write_to(fs, path)
}

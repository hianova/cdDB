//! Typed attribute maps, entity records, and bounds-checked WAL/storage commands.

use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;

use crate::core::async_signal::CompletionSignal;
use crate::core::codec::{read_bytes, read_u32, read_u64};

/// Fast `ahash`-backed hash map usable identically in `#![no_std]` and `std`.
pub type AHashMap<K, V> = hashbrown::HashMap<K, V, ahash::RandomState>;

const HASH_K0: u64 = 0x243F_6A88_85A3_08D3;
const HASH_K1: u64 = 0x1319_8A2E_0370_7344;
const HASH_K2: u64 = 0xA409_3822_299F_31D0;
const HASH_K3: u64 = 0x082E_FA98_EC4E_6C89;

/// Creates an [`AHashMap`] using deterministic hash seeds so `wasm32` / `no_std` targets need no OS RNG.
#[inline]
pub fn new_ahash_map<K, V>() -> AHashMap<K, V> {
    AHashMap::with_hasher(ahash::RandomState::with_seeds(
        HASH_K0, HASH_K1, HASH_K2, HASH_K3,
    ))
}

/// Creates an [`AHashMap`] with pre-allocated capacity using deterministic hash seeds.
#[inline]
pub fn new_ahash_map_with_capacity<K, V>(cap: usize) -> AHashMap<K, V> {
    AHashMap::with_capacity_and_hasher(
        cap,
        ahash::RandomState::with_seeds(HASH_K0, HASH_K1, HASH_K2, HASH_K3),
    )
}

/// Dynamically typed column value variant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnValue {
    Int(u32),
    Str(String),
    Blob(Vec<u8>),
}

/// Typed attribute map for one column family (`u32`, `String`, or `Vec<u8>`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attributes<V>(pub AHashMap<String, V>);

impl<V> Default for Attributes<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V> Attributes<V> {
    pub fn new() -> Self {
        Self(new_ahash_map())
    }

    pub fn insert(&mut self, key: String, value: V) {
        self.0.insert(key, value);
    }

    pub fn get(&self, key: &str) -> Option<&V> {
        self.0.get(key)
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &V)> {
        self.0.iter()
    }

    pub fn into_inner(self) -> AHashMap<String, V> {
        self.0
    }

    pub fn encode_to(&self, buf: &mut Vec<u8>, val_encoder: fn(&V, &mut Vec<u8>)) {
        buf.extend_from_slice(&(self.0.len() as u32).to_le_bytes());
        for (k, v) in &self.0 {
            let kb = k.as_bytes();
            buf.extend_from_slice(&(kb.len() as u32).to_le_bytes());
            buf.extend_from_slice(kb);
            val_encoder(v, buf);
        }
    }

    pub fn decode_from(
        buf: &[u8],
        pos: &mut usize,
        val_decoder: fn(&[u8], &mut usize) -> Option<V>,
    ) -> Option<Self> {
        let count = read_u32(buf, pos)? as usize;
        // Guard against malformed huge counts causing OOM before bounds check.
        let remaining = buf.len().saturating_sub(*pos);
        if count > remaining {
            return None;
        }
        let mut map = new_ahash_map_with_capacity(count);
        for _ in 0..count {
            let k_bytes = read_bytes(buf, pos)?;
            let key = core::str::from_utf8(k_bytes).ok()?;
            let val = val_decoder(buf, pos)?;
            map.insert(String::from(key), val);
        }
        Some(Self(map))
    }
}

/// Complete persisted record of a single entity across all three column families.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntityData {
    pub entity_id: usize,
    pub attributes: Attributes<String>,
    pub attributes_int: Attributes<u32>,
    pub attributes_blob: Attributes<Vec<u8>>,
}

impl EntityData {
    /// Creates an empty [`EntityData`] record with the given `entity_id`.
    pub fn new_empty(entity_id: usize) -> Self {
        Self {
            entity_id,
            attributes: Attributes::new(),
            attributes_int: Attributes::new(),
            attributes_blob: Attributes::new(),
        }
    }

    /// Inserts an integer (`u32`) attribute.
    pub fn insert_int(&mut self, key: &str, val: u32) {
        self.attributes_int.insert(String::from(key), val);
    }

    /// Inserts a string attribute.
    pub fn insert_str(&mut self, key: &str, val: String) {
        self.attributes.insert(String::from(key), val);
    }

    /// Inserts a binary blob attribute.
    pub fn insert_blob(&mut self, key: &str, val: Vec<u8>) {
        self.attributes_blob.insert(String::from(key), val);
    }

    pub fn encode_into(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&(self.entity_id as u64).to_le_bytes());
        self.attributes.encode_to(buf, |s, out| {
            let b = s.as_bytes();
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        });
        self.attributes_int.encode_to(buf, |v, out| {
            out.extend_from_slice(&v.to_le_bytes());
        });
        self.attributes_blob.encode_to(buf, |b, out| {
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        });
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(64);
        self.encode_into(&mut buf);
        buf
    }

    pub fn decode_from(buf: &[u8], pos: &mut usize) -> Option<Self> {
        let entity_id = read_u64(buf, pos)? as usize;
        let attributes = Attributes::<String>::decode_from(buf, pos, |b, p| {
            let bytes = read_bytes(b, p)?;
            core::str::from_utf8(bytes).ok().map(String::from)
        })?;
        let attributes_int = Attributes::<u32>::decode_from(buf, pos, read_u32)?;
        let attributes_blob = Attributes::<Vec<u8>>::decode_from(buf, pos, |b, p| {
            read_bytes(b, p).map(|s| s.to_vec())
        })?;
        Some(Self {
            entity_id,
            attributes,
            attributes_int,
            attributes_blob,
        })
    }

    pub fn decode(buf: &[u8]) -> Option<Self> {
        let mut pos = 0;
        let entity = Self::decode_from(buf, &mut pos)?;
        if pos == buf.len() { Some(entity) } else { None }
    }
}

const CMD_INSERT: u8 = 0;
const CMD_BATCH_INSERT: u8 = 1;
const CMD_DELETE: u8 = 2;

/// Write operation applied atomically to columns, WAL, and entity storage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteCommand {
    Insert(EntityData),
    BatchInsert(Vec<EntityData>),
    Delete { entity_id: usize },
}

impl WriteCommand {
    /// Builds a [`WriteCommand::Insert`] from heterogeneous column values.
    pub fn insert_typed(entity_id: usize, attrs: AHashMap<String, ColumnValue>) -> Self {
        let mut str_attrs = Attributes::new();
        let mut int_attrs = Attributes::new();
        let mut blob_attrs = Attributes::new();
        for (k, v) in attrs {
            match v {
                ColumnValue::Str(s) => str_attrs.insert(k, s),
                ColumnValue::Int(i) => int_attrs.insert(k, i),
                ColumnValue::Blob(b) => blob_attrs.insert(k, b),
            }
        }
        Self::Insert(EntityData {
            entity_id,
            attributes: str_attrs,
            attributes_int: int_attrs,
            attributes_blob: blob_attrs,
        })
    }

    pub fn encode_into(&self, buf: &mut Vec<u8>) {
        match self {
            Self::Insert(entity) => {
                buf.push(CMD_INSERT);
                entity.encode_into(buf);
            }
            Self::BatchInsert(items) => {
                buf.push(CMD_BATCH_INSERT);
                buf.extend_from_slice(&(items.len() as u32).to_le_bytes());
                for e in items {
                    e.encode_into(buf);
                }
            }
            Self::Delete { entity_id } => {
                buf.push(CMD_DELETE);
                buf.extend_from_slice(&(*entity_id as u64).to_le_bytes());
            }
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(64);
        self.encode_into(&mut buf);
        buf
    }

    pub fn decode(buf: &[u8]) -> Option<Self> {
        let tag = *buf.first()?;
        let mut pos = 1usize;
        let cmd = match tag {
            CMD_INSERT => Self::Insert(EntityData::decode_from(buf, &mut pos)?),
            CMD_BATCH_INSERT => {
                let count = read_u32(buf, &mut pos)? as usize;
                let remaining = buf.len().saturating_sub(pos);
                if count > remaining {
                    return None;
                }
                let mut items = Vec::with_capacity(count);
                for _ in 0..count {
                    items.push(EntityData::decode_from(buf, &mut pos)?);
                }
                Self::BatchInsert(items)
            }
            CMD_DELETE => Self::Delete {
                entity_id: read_u64(buf, &mut pos)? as usize,
            },
            _ => return None,
        };
        if pos == buf.len() { Some(cmd) } else { None }
    }
}

/// Control messages sent to a partition's background writer loop.
#[derive(Clone, Debug)]
pub enum PartitionCommand {
    Write(WriteCommand),
    Compact(Option<Arc<CompletionSignal<Result<usize, String>>>>),
    Flush(Option<Arc<CompletionSignal<Result<(), &'static str>>>>),
    Shutdown,
}

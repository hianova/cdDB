//! Dictionary-encoded string column (`StringDict` + paged `ColumnData<u32>`).
//!
//! Stores unique strings once in a contiguous table while storing dense `u32` codes in
//! paged DOD columns so equality predicates (`count_eq` / `filter_eq_into`) run at full
//! ARM64 NEON speed without touching string heap allocations.

use alloc::string::String;
use alloc::vec::Vec;
use no_std_tool::simd::CmpOp;

use crate::core::codec::{read_bytes, read_u32};
use crate::core::column::ColumnData;
use crate::core::commands::{AHashMap, new_ahash_map, new_ahash_map_with_capacity};

/// Bi-directional string interning table mapping unique strings to dense `u32` IDs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StringDict {
    values: Vec<String>,
    lookup: AHashMap<String, u32>,
}

impl Default for StringDict {
    fn default() -> Self {
        Self::new()
    }
}

impl StringDict {
    pub fn new() -> Self {
        Self {
            values: Vec::new(),
            lookup: new_ahash_map(),
        }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            values: Vec::with_capacity(cap),
            lookup: new_ahash_map_with_capacity(cap),
        }
    }

    /// Interns `s`, returning its dense `u32` dictionary ID.
    #[inline]
    pub fn intern(&mut self, s: &str) -> u32 {
        if let Some(&id) = self.lookup.get(s) {
            return id;
        }
        let id = self.values.len() as u32;
        let owned = String::from(s);
        self.values.push(owned.clone());
        self.lookup.insert(owned, id);
        id
    }

    #[inline]
    pub fn get_id(&self, s: &str) -> Option<u32> {
        self.lookup.get(s).copied()
    }

    #[inline]
    pub fn resolve(&self, id: u32) -> Option<&str> {
        self.values.get(id as usize).map(String::as_str)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    #[inline]
    pub fn values(&self) -> &[String] {
        &self.values
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.values.len() as u32).to_le_bytes());
        for s in &self.values {
            let b = s.as_bytes();
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        }
    }

    pub fn decode_from(buf: &[u8], pos: &mut usize) -> Option<Self> {
        let count = read_u32(buf, pos)? as usize;
        if count > buf.len().saturating_sub(*pos) {
            return None;
        }
        let mut dict = Self::with_capacity(count);
        for id in 0..count {
            let bytes = read_bytes(buf, pos)?;
            let s = String::from(core::str::from_utf8(bytes).ok()?);
            dict.lookup.insert(s.clone(), id as u32);
            dict.values.push(s);
        }
        Some(dict)
    }
}

/// Paged string column stored as dictionary-encoded `u32` codes with NEON equality scan.
#[derive(Clone, Debug)]
pub struct DictColumn {
    dict: StringDict,
    codes: ColumnData<u32>,
}

impl Default for DictColumn {
    fn default() -> Self {
        Self::new()
    }
}

impl DictColumn {
    pub fn new() -> Self {
        Self {
            dict: StringDict::new(),
            codes: ColumnData::new(),
        }
    }

    pub fn with_capacity(rows: usize, distinct_hint: usize) -> Self {
        Self {
            dict: StringDict::with_capacity(distinct_hint),
            codes: ColumnData::with_capacity(rows),
        }
    }

    #[inline]
    pub fn from_parts(dict: StringDict, codes: ColumnData<u32>) -> Self {
        Self { dict, codes }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.codes.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.codes.is_empty()
    }

    #[inline]
    pub fn dict(&self) -> &StringDict {
        &self.dict
    }

    #[inline]
    pub fn codes(&self) -> &ColumnData<u32> {
        &self.codes
    }

    #[inline]
    pub fn set(&mut self, row: usize, val: &str) -> u32 {
        let id = self.dict.intern(val);
        self.codes.set(row, id);
        id
    }

    #[inline]
    pub fn push(&mut self, val: &str) -> u32 {
        let id = self.dict.intern(val);
        self.codes.push(id);
        id
    }

    #[inline]
    pub fn clear_slot(&mut self, row: usize) {
        self.codes.clear_slot(row);
    }

    #[inline]
    pub fn get(&self, row: usize) -> Option<&str> {
        self.codes
            .get(row)
            .and_then(|&id| self.dict.resolve(id))
    }

    #[inline]
    pub fn get_code(&self, row: usize) -> Option<u32> {
        self.codes.get(row).copied()
    }

    /// Counts rows equal to `val` using ARM64 NEON `CmpOp::Eq` over compressed `u32` codes.
    #[inline]
    pub fn count_eq(&self, val: &str) -> usize {
        match self.dict.get_id(val) {
            Some(id) => self.codes.count_cmp(CmpOp::Eq, id),
            None => 0,
        }
    }

    /// Extracts matching global row indices where `col[row] == val` via ARM64 NEON.
    #[inline]
    pub fn filter_eq_into(&self, val: &str, out: &mut Vec<u32>) -> usize {
        match self.dict.get_id(val) {
            Some(id) => self.codes.filter_cmp_into(CmpOp::Eq, id, out),
            None => {
                out.clear();
                0
            }
        }
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) {
        self.dict.encode_into(out);
        self.codes.encode_u32_into(out);
    }

    pub fn decode_from(buf: &[u8], pos: &mut usize) -> Option<Self> {
        let dict = StringDict::decode_from(buf, pos)?;
        let codes = ColumnData::decode_u32_from(buf, pos)?;
        Some(Self { dict, codes })
    }
}

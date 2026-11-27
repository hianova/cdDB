//! High-level KV facade backed synchronously by [`EmbeddedDb`] + WAL + `DualCacheFF`.

use alloc::string::{String, ToString};
use alloc::vec::Vec;

use crate::core::commands::{Attributes, EntityData};
use crate::engine::embedded::EmbeddedDb;
use crate::io::wal::WalMode;

/// Minimal persistent Key-Value store over `cdDB` (SQLite-style synchronous durability).
pub struct SimpleKvStore {
    db: EmbeddedDb<1024, 64>,
}

impl SimpleKvStore {
    /// Opens or recovers a KV database at `path` using [`WalMode::Sync`].
    pub fn open(path: &str) -> Result<Self, String> {
        Self::open_with_wal(path, WalMode::Sync)
    }

    pub fn open_with_wal(path: &str, wal_mode: WalMode) -> Result<Self, String> {
        Ok(Self {
            db: EmbeddedDb::open(path, wal_mode)?,
        })
    }

    pub fn put(&self, key: usize, value: Vec<u8>) -> Result<(), String> {
        let mut attributes_blob = Attributes::new();
        attributes_blob.insert("data".to_string(), value);
        self.db.insert_entity(EntityData {
            entity_id: key,
            attributes: Attributes::new(),
            attributes_int: Attributes::new(),
            attributes_blob,
        })
    }

    pub fn get(&self, key: usize) -> Option<Vec<u8>> {
        self.db.get_blob(key, "data")
    }

    pub fn delete(&self, key: usize) -> Result<(), String> {
        self.db.delete(key)
    }

    pub fn flush(&self) -> Result<(), String> {
        self.db.sync()
    }

    pub fn compact(&self) -> Result<usize, String> {
        self.db.compact()
    }
}

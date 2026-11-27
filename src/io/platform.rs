//! Platform filesystem abstraction unifying `#![no_std]` [`MemoryFs`] and `std` [`StdFs`].

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use no_std_tool::sync::SpinMutex;

use crate::core::commands::{AHashMap, new_ahash_map};

/// Abstract filesystem operations safe across `no_std`, WASM, Miri, and `std` hosts.
pub trait FileSystem: Send + Sync {
    fn create_dir_all(&self, path: &str) -> Result<(), String>;
    fn read_all(&self, path: &str) -> Result<Vec<u8>, String>;
    fn read_range(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>, String>;
    fn write_all(&self, path: &str, data: &[u8]) -> Result<(), String>;
    /// Appends `data` to `path` and returns the starting byte offset of the appended chunk.
    fn append_all(&self, path: &str, data: &[u8]) -> Result<u64, String>;
    fn truncate(&self, path: &str, new_len: u64) -> Result<(), String>;
    fn rename(&self, from: &str, to: &str) -> Result<(), String>;
    fn remove_file(&self, path: &str) -> Result<(), String>;
    fn exists(&self, path: &str) -> bool;

    /// Returns `true` when backed by real OS filesystem APIs (`StdFs`).
    fn is_std(&self) -> bool {
        false
    }
}

/// Deterministic in-memory filesystem for `#![no_std]`, WASM, and Miri concurrency tests.
pub struct MemoryFs {
    files: SpinMutex<AHashMap<String, Vec<u8>>>,
}

impl Default for MemoryFs {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryFs {
    pub fn new() -> Self {
        Self {
            files: SpinMutex::new(new_ahash_map()),
        }
    }
}

impl FileSystem for MemoryFs {
    fn create_dir_all(&self, _path: &str) -> Result<(), String> {
        Ok(())
    }

    fn read_all(&self, path: &str) -> Result<Vec<u8>, String> {
        let guard = self
            .files
            .lock()
            .map_err(|_| String::from("MemoryFs lock poisoned"))?;
        guard
            .get(path)
            .cloned()
            .ok_or_else(|| format!("file not found: {path}"))
    }

    fn read_range(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>, String> {
        let guard = self
            .files
            .lock()
            .map_err(|_| String::from("MemoryFs lock poisoned"))?;
        let data = guard
            .get(path)
            .ok_or_else(|| format!("file not found: {path}"))?;
        let start = offset as usize;
        let end = start.saturating_add(len);
        if end > data.len() {
            return Err(format!("read_range out of bounds in {path}"));
        }
        Ok(data[start..end].to_vec())
    }

    fn write_all(&self, path: &str, data: &[u8]) -> Result<(), String> {
        let mut guard = self
            .files
            .lock()
            .map_err(|_| String::from("MemoryFs lock poisoned"))?;
        guard.insert(String::from(path), data.to_vec());
        Ok(())
    }

    fn append_all(&self, path: &str, data: &[u8]) -> Result<u64, String> {
        let mut guard = self
            .files
            .lock()
            .map_err(|_| String::from("MemoryFs lock poisoned"))?;
        let entry = guard.entry(String::from(path)).or_default();
        let offset = entry.len() as u64;
        entry.extend_from_slice(data);
        Ok(offset)
    }

    fn truncate(&self, path: &str, new_len: u64) -> Result<(), String> {
        let mut guard = self
            .files
            .lock()
            .map_err(|_| String::from("MemoryFs lock poisoned"))?;
        if let Some(buf) = guard.get_mut(path) {
            buf.truncate(new_len as usize);
        }
        Ok(())
    }

    fn rename(&self, from: &str, to: &str) -> Result<(), String> {
        let mut guard = self
            .files
            .lock()
            .map_err(|_| String::from("MemoryFs lock poisoned"))?;
        let data = guard
            .remove(from)
            .ok_or_else(|| format!("rename source not found: {from}"))?;
        guard.insert(String::from(to), data);
        Ok(())
    }

    fn remove_file(&self, path: &str) -> Result<(), String> {
        let mut guard = self
            .files
            .lock()
            .map_err(|_| String::from("MemoryFs lock poisoned"))?;
        let _ = guard.remove(path);
        Ok(())
    }

    fn exists(&self, path: &str) -> bool {
        self.files
            .lock()
            .map(|g| g.contains_key(path))
            .unwrap_or(false)
    }
}

/// Safe OS filesystem implementation using `std::fs`.
#[cfg(feature = "std")]
#[derive(Copy, Clone, Debug, Default)]
pub struct StdFs;

#[cfg(feature = "std")]
impl FileSystem for StdFs {
    fn create_dir_all(&self, path: &str) -> Result<(), String> {
        std::fs::create_dir_all(path).map_err(|e| format!("create_dir_all({path}): {e}"))
    }

    fn read_all(&self, path: &str) -> Result<Vec<u8>, String> {
        std::fs::read(path).map_err(|e| format!("read_all({path}): {e}"))
    }

    fn read_range(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>, String> {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = std::fs::File::open(path).map_err(|e| format!("open({path}): {e}"))?;
        file.seek(SeekFrom::Start(offset))
            .map_err(|e| format!("seek({path}): {e}"))?;
        let mut buf = alloc::vec![0u8; len];
        file.read_exact(&mut buf)
            .map_err(|e| format!("read_exact({path}): {e}"))?;
        Ok(buf)
    }

    fn write_all(&self, path: &str, data: &[u8]) -> Result<(), String> {
        use std::io::Write;
        let mut f = std::fs::File::create(path).map_err(|e| format!("create({path}): {e}"))?;
        f.write_all(data)
            .map_err(|e| format!("write_all({path}): {e}"))?;
        f.sync_data()
            .map_err(|e| format!("sync_data({path}): {e}"))
    }

    fn append_all(&self, path: &str, data: &[u8]) -> Result<u64, String> {
        use std::io::{Seek, SeekFrom, Write};
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|e| format!("append open({path}): {e}"))?;
        let offset = f
            .seek(SeekFrom::End(0))
            .map_err(|e| format!("seek({path}): {e}"))?;
        f.write_all(data)
            .map_err(|e| format!("append write({path}): {e}"))?;
        f.flush().map_err(|e| format!("flush({path}): {e}"))?;
        Ok(offset)
    }

    fn truncate(&self, path: &str, new_len: u64) -> Result<(), String> {
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .map_err(|e| format!("truncate open({path}): {e}"))?;
        f.set_len(new_len)
            .map_err(|e| format!("set_len({path}): {e}"))
    }

    fn rename(&self, from: &str, to: &str) -> Result<(), String> {
        std::fs::rename(from, to).map_err(|e| format!("rename({from} -> {to}): {e}"))
    }

    fn remove_file(&self, path: &str) -> Result<(), String> {
        if std::path::Path::new(path).exists() {
            std::fs::remove_file(path).map_err(|e| format!("remove_file({path}): {e}"))
        } else {
            Ok(())
        }
    }

    fn exists(&self, path: &str) -> bool {
        std::path::Path::new(path).exists()
    }

    fn is_std(&self) -> bool {
        true
    }
}

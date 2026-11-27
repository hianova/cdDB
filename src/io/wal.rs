//! Safe CRC32-framed Write-Ahead Log (`NoopWal`, `MemoryWal`, `StdWal`).

use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::time::Duration;

use crate::core::codec::{decode_frames, encode_frame};
use crate::core::commands::WriteCommand;
use crate::io::platform::FileSystem;

/// Durability vs throughput trade-off policy.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DurabilityMode {
    Relaxed(Duration),
    Strict,
}

/// Group-commit flush tuning for async WAL writers.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct FlushConfig {
    pub batch_size_bytes: usize,
    pub ttl_micros: u64,
    pub expert_mode: bool,
}

/// Safe builder enforcing minimum physical SSD flush windows unless explicitly unlocked.
#[derive(Copy, Clone, Debug)]
pub struct FlushConfigBuilder {
    batch_size_bytes: usize,
    ttl_micros: u64,
    expert_mode: bool,
}

impl Default for FlushConfigBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl FlushConfigBuilder {
    pub fn new() -> Self {
        Self {
            batch_size_bytes: 65_536,
            ttl_micros: 10_000,
            expert_mode: false,
        }
    }

    pub fn with_batch_size(mut self, size: usize) -> Self {
        self.batch_size_bytes = size.max(1);
        self
    }

    pub fn with_ttl_micros(mut self, micros: u64) -> Self {
        self.ttl_micros = micros;
        self
    }

    pub fn unlock_expert_danger_zone(mut self) -> Self {
        self.expert_mode = true;
        self
    }

    pub fn build(self) -> FlushConfig {
        if self.ttl_micros < 1000 && !self.expert_mode {
            panic!(
                "FlushConfig TTL {}us is below 1000us SSD write-amplification guard; call unlock_expert_danger_zone() to override",
                self.ttl_micros
            );
        }
        FlushConfig {
            batch_size_bytes: self.batch_size_bytes,
            ttl_micros: self.ttl_micros,
            expert_mode: self.expert_mode,
        }
    }
}

/// Write-Ahead Log execution mode.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub enum WalMode {
    Noop,
    #[default]
    Sync,
    AsyncGroupCommit(Duration),
    Custom {
        durability: DurabilityMode,
        flush: FlushConfig,
    },
}

/// Common WAL interface implemented identically across `no_std` and `std` providers.
pub trait WalProvider: Send + Sync {
    fn append_batch(&self, cmds: &[&WriteCommand]) -> Result<(), String>;
    fn sync(&self) -> Result<(), String>;
    fn replay(&self) -> Result<Vec<WriteCommand>, String>;
    fn truncate(&self) -> Result<(), String>;

    fn append(&self, cmd: &WriteCommand) -> Result<(), String> {
        self.append_batch(&[cmd])
    }
}

/// Volatile no-op WAL for pure in-memory partitions or read-only replicas.
#[derive(Copy, Clone, Debug, Default)]
pub struct NoopWal;

impl WalProvider for NoopWal {
    fn append_batch(&self, _cmds: &[&WriteCommand]) -> Result<(), String> {
        Ok(())
    }

    fn sync(&self) -> Result<(), String> {
        Ok(())
    }

    fn replay(&self) -> Result<Vec<WriteCommand>, String> {
        Ok(Vec::new())
    }

    fn truncate(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Shared CRC32 replay helper trimming any corrupted/torn trailing bytes gracefully.
pub fn replay_wal_from_fs(fs: &dyn FileSystem, path: &str) -> Result<Vec<WriteCommand>, String> {
    if !fs.exists(path) {
        return Ok(Vec::new());
    }
    let raw = fs.read_all(path)?;
    let (frames, valid_end) = decode_frames(&raw);
    let mut cmds = Vec::with_capacity(frames.len());
    for payload in frames {
        if let Some(cmd) = WriteCommand::decode(payload) {
            cmds.push(cmd);
        }
    }
    if valid_end < raw.len() {
        fs.truncate(path, valid_end as u64)?;
    }
    Ok(cmds)
}

/// `#![no_std]` CRC32-framed WAL backed by any [`FileSystem`] (`MemoryFs` on bare metal/WASM/Miri).
pub struct MemoryWal {
    path: String,
    fs: Arc<dyn FileSystem>,
}

impl MemoryWal {
    pub fn new(path: String, fs: Arc<dyn FileSystem>) -> Self {
        Self { path, fs }
    }
}

impl WalProvider for MemoryWal {
    fn append_batch(&self, cmds: &[&WriteCommand]) -> Result<(), String> {
        if cmds.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::with_capacity(cmds.len() * 64);
        for cmd in cmds {
            encode_frame(&cmd.encode(), &mut buf);
        }
        let _ = self.fs.append_all(&self.path, &buf)?;
        Ok(())
    }

    fn sync(&self) -> Result<(), String> {
        Ok(())
    }

    fn replay(&self) -> Result<Vec<WriteCommand>, String> {
        replay_wal_from_fs(&*self.fs, &self.path)
    }

    fn truncate(&self) -> Result<(), String> {
        self.fs.write_all(&self.path, &[])
    }
}

#[cfg(feature = "std")]
mod std_wal_impl {
    use super::*;
    use std::fs::{File, OpenOptions};
    use std::io::{BufWriter, Write};
    use std::sync::mpsc::{self, RecvTimeoutError, Sender};
    use std::sync::Mutex;
    use std::thread::JoinHandle;

    enum WalMsg {
        Batch(Vec<u8>),
        Flush(Arc<(Mutex<bool>, std::sync::Condvar)>),
        Shutdown,
    }

    /// Standard-library CRC32-framed WAL supporting immediate `Sync` and RAII `AsyncGroupCommit`.
    pub struct StdWal {
        path: String,
        fs: Arc<dyn FileSystem>,
        writer: Arc<Mutex<BufWriter<File>>>,
        strict_sync: bool,
        async_tx: Option<Sender<WalMsg>>,
        flusher: Option<JoinHandle<()>>,
    }

    impl StdWal {
        pub fn new(path: String, fs: Arc<dyn FileSystem>, mode: WalMode) -> Result<Self, String> {
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .map_err(|e| alloc::format!("StdWal open({path}): {e}"))?;
            let writer = Arc::new(Mutex::new(BufWriter::with_capacity(64 * 1024, file)));

            let async_interval = match mode {
                WalMode::AsyncGroupCommit(d) => Some(d),
                WalMode::Custom {
                    durability: DurabilityMode::Relaxed(_),
                    flush,
                } => Some(Duration::from_micros(flush.ttl_micros)),
                WalMode::Sync
                | WalMode::Noop
                | WalMode::Custom {
                    durability: DurabilityMode::Strict,
                    ..
                } => None,
            };

            let (async_tx, flusher) = if let Some(interval) = async_interval {
                let (tx, rx) = mpsc::channel::<WalMsg>();
                let w = Arc::clone(&writer);
                let jh = std::thread::spawn(move || {
                    let mut staged = Vec::<u8>::with_capacity(64 * 1024);
                    let mut flush_signal: Option<Arc<(Mutex<bool>, std::sync::Condvar)>> = None;
                    let mut running = true;

                    while running {
                        if staged.is_empty() && flush_signal.is_none() {
                            match rx.recv() {
                                Ok(WalMsg::Batch(bytes)) => staged.extend_from_slice(&bytes),
                                Ok(WalMsg::Flush(sig)) => flush_signal = Some(sig),
                                Ok(WalMsg::Shutdown) | Err(_) => running = false,
                            }
                        }

                        // Coalesce burst arrivals up to interval or 64 KB.
                        while running && staged.len() < 64 * 1024 && flush_signal.is_none() {
                            match rx.recv_timeout(interval) {
                                Ok(WalMsg::Batch(bytes)) => staged.extend_from_slice(&bytes),
                                Ok(WalMsg::Flush(sig)) => flush_signal = Some(sig),
                                Ok(WalMsg::Shutdown) => running = false,
                                Err(RecvTimeoutError::Timeout) => break,
                                Err(RecvTimeoutError::Disconnected) => running = false,
                            }
                        }

                        // Drain remaining non-blocking messages immediately before flushing.
                        while let Ok(msg) = rx.try_recv() {
                            match msg {
                                WalMsg::Batch(bytes) => staged.extend_from_slice(&bytes),
                                WalMsg::Flush(sig) => {
                                    if let Some(prev) = flush_signal.replace(sig) {
                                        Self::notify_done(&prev);
                                    }
                                }
                                WalMsg::Shutdown => running = false,
                            }
                        }

                        if !staged.is_empty()
                            && let Ok(mut guard) = w.lock()
                        {
                            let _ = guard.write_all(&staged);
                            let _ = guard.flush();
                            let _ = guard.get_ref().sync_data();
                            staged.clear();
                        } else if flush_signal.is_some()
                            && let Ok(mut guard) = w.lock()
                        {
                            let _ = guard.flush();
                            let _ = guard.get_ref().sync_data();
                        }

                        if let Some(sig) = flush_signal.take() {
                            Self::notify_done(&sig);
                        }
                    }
                });
                (Some(tx), Some(jh))
            } else {
                (None, None)
            };

            Ok(Self {
                path,
                fs,
                writer,
                strict_sync: !matches!(mode, WalMode::Noop),
                async_tx,
                flusher,
            })
        }

        fn notify_done(sig: &Arc<(Mutex<bool>, std::sync::Condvar)>) {
            if let Ok(mut done) = sig.0.lock() {
                *done = true;
                sig.1.notify_all();
            }
        }
    }

    impl WalProvider for StdWal {
        fn append_batch(&self, cmds: &[&WriteCommand]) -> Result<(), String> {
            if cmds.is_empty() {
                return Ok(());
            }
            let mut buf = Vec::with_capacity(cmds.len() * 64);
            for cmd in cmds {
                encode_frame(&cmd.encode(), &mut buf);
            }
            if let Some(ref tx) = self.async_tx {
                tx.send(WalMsg::Batch(buf))
                    .map_err(|_| String::from("StdWal background channel closed"))
            } else {
                let mut guard = self
                    .writer
                    .lock()
                    .map_err(|_| String::from("StdWal writer poisoned"))?;
                guard
                    .write_all(&buf)
                    .map_err(|e| alloc::format!("StdWal write: {e}"))?;
                guard
                    .flush()
                    .map_err(|e| alloc::format!("StdWal flush: {e}"))?;
                if self.strict_sync {
                    guard
                        .get_ref()
                        .sync_data()
                        .map_err(|e| alloc::format!("StdWal sync_data: {e}"))?;
                }
                Ok(())
            }
        }

        fn sync(&self) -> Result<(), String> {
            if let Some(ref tx) = self.async_tx {
                let sig = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
                tx.send(WalMsg::Flush(Arc::clone(&sig)))
                    .map_err(|_| String::from("StdWal flush channel closed"))?;
                let mut done = sig
                    .0
                    .lock()
                    .map_err(|_| String::from("StdWal flush lock poisoned"))?;
                while !*done {
                    done = sig
                        .1
                        .wait(done)
                        .map_err(|_| String::from("StdWal flush condvar poisoned"))?;
                }
                Ok(())
            } else {
                let mut guard = self
                    .writer
                    .lock()
                    .map_err(|_| String::from("StdWal writer poisoned"))?;
                guard
                    .flush()
                    .map_err(|e| alloc::format!("StdWal flush: {e}"))?;
                if self.strict_sync {
                    guard
                        .get_ref()
                        .sync_data()
                        .map_err(|e| alloc::format!("StdWal sync_data: {e}"))?;
                }
                Ok(())
            }
        }

        fn replay(&self) -> Result<Vec<WriteCommand>, String> {
            self.sync()?;
            replay_wal_from_fs(&*self.fs, &self.path)
        }

        fn truncate(&self) -> Result<(), String> {
            self.sync()?;
            let mut guard = self
                .writer
                .lock()
                .map_err(|_| String::from("StdWal writer poisoned"))?;
            guard
                .flush()
                .map_err(|e| alloc::format!("StdWal truncate flush: {e}"))?;
            let fresh = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&self.path)
                .map_err(|e| alloc::format!("StdWal truncate open: {e}"))?;
            let fresh_append = OpenOptions::new()
                .append(true)
                .open(&self.path)
                .map_err(|e| alloc::format!("StdWal reopen append: {e}"))?;
            drop(fresh);
            *guard = BufWriter::with_capacity(64 * 1024, fresh_append);
            Ok(())
        }
    }

    impl Drop for StdWal {
        fn drop(&mut self) {
            if let Some(tx) = self.async_tx.take() {
                let _ = tx.send(WalMsg::Shutdown);
            }
            if let Some(jh) = self.flusher.take() {
                let _ = jh.join();
            }
        }
    }
}

#[cfg(feature = "std")]
pub use std_wal_impl::StdWal;

//! [PATCH: ram-streaming] Torrent storage held entirely in memory.
//!
//! Meant for streaming: pieces live in RAM from the moment the first block
//! arrives until the torrent evicts them
//! (`ManagedTorrent::evict_unneeded_stream_pieces`), so nothing is written
//! to disk and hash checks and stream reads never wait on storage I/O.
//!
//! Memory is bounded by the torrent, not here: a stream held in RAM only
//! downloads its window (`ManagedTorrent::set_stream_window` with
//! `natural_order = false`) and evicts watched pieces, so what this holds is
//! that window plus the pieces in flight. The byte counter is shared so the
//! owner can report or cap total use across torrents.

use std::{
    collections::HashMap,
    path::Path,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

use anyhow::Context;
use librqbit_core::lengths::{Lengths, ValidPieceIndex};
use parking_lot::RwLock;

use crate::{
    ManagedTorrentShared, TorrentMetadata,
    storage::{StorageFactory, StorageFactoryExt, TorrentStorage},
    type_aliases::FileInfos,
};

/// Creates a [`RamStorage`] per torrent. Every storage it creates adds to the
/// same total counter, and to a counter of its own torrent's.
#[derive(Clone, Default)]
pub struct RamStorageFactory {
    used: Arc<AtomicU64>,
    per_torrent: Arc<parking_lot::Mutex<HashMap<usize, Weak<AtomicU64>>>>,
}

impl RamStorageFactory {
    pub fn new(used: Arc<AtomicU64>) -> Self {
        Self {
            used,
            per_torrent: Default::default(),
        }
    }

    /// Bytes currently allocated by every storage from this factory,
    /// including torrents that were removed but are still being dropped.
    pub fn used_bytes(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }

    /// Bytes held by torrent [id]'s storage. Memory pressure for one stream
    /// should be judged on this: a removed torrent's storage can linger while
    /// something still holds it, and must not make a live stream evict.
    pub fn used_bytes_of(&self, id: usize) -> u64 {
        let mut g = self.per_torrent.lock();
        match g.get(&id).and_then(|w| w.upgrade()) {
            Some(c) => c.load(Ordering::Relaxed),
            None => {
                g.remove(&id);
                0
            }
        }
    }
}

impl StorageFactory for RamStorageFactory {
    type Storage = RamStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<RamStorage> {
        let mine = Arc::new(AtomicU64::new(0));
        let mut g = self.per_torrent.lock();
        g.retain(|_, w| w.strong_count() > 0);
        g.insert(shared.id, Arc::downgrade(&mine));
        Ok(RamStorage {
            lengths: *metadata.lengths(),
            file_infos: metadata.file_infos.clone(),
            pieces: RwLock::new(HashMap::new()),
            used: self.used.clone(),
            mine,
        })
    }

    fn clone_box(&self) -> crate::storage::BoxStorageFactory {
        self.clone().boxed()
    }
}

pub struct RamStorage {
    lengths: Lengths,
    file_infos: FileInfos,
    pieces: RwLock<HashMap<u32, Box<[u8]>>>,
    used: Arc<AtomicU64>,
    /// This torrent's bytes.
    mine: Arc<AtomicU64>,
}

impl RamStorage {
    fn add_used(&self, n: u64) {
        self.used.fetch_add(n, Ordering::Relaxed);
        self.mine.fetch_add(n, Ordering::Relaxed);
    }

    fn sub_used(&self, n: u64) {
        self.used.fetch_sub(n, Ordering::Relaxed);
        self.mine.fetch_sub(n, Ordering::Relaxed);
    }

    /// Calls `f(piece, offset_in_piece, range_in_buf)` for each piece the
    /// file range `[offset, offset + len)` touches.
    fn for_each_piece(
        &self,
        file_id: usize,
        offset: u64,
        len: usize,
        mut f: impl FnMut(ValidPieceIndex, usize, std::ops::Range<usize>) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let fi = self.file_infos.get(file_id).context("invalid file id")?;
        let pl = self.lengths.default_piece_length() as u64;
        let mut abs = fi.offset_in_torrent + offset;
        let mut done = 0usize;
        while done < len {
            let piece_id: u32 = (abs / pl).try_into()?;
            let piece = self
                .lengths
                .validate_piece_index(piece_id)
                .context("offset past the end of the torrent")?;
            let in_piece = (abs % pl) as usize;
            let piece_len = self.lengths.piece_length(piece) as usize;
            let n = (piece_len - in_piece).min(len - done);
            f(piece, in_piece, done..done + n)?;
            done += n;
            abs += n as u64;
        }
        Ok(())
    }
}

impl TorrentStorage for RamStorage {
    fn init(
        &mut self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let g = self.pieces.read();
        self.for_each_piece(file_id, offset, buf.len(), |piece, at, range| {
            let data = g
                .get(&piece.get())
                .with_context(|| format!("piece {piece} is not in memory"))?;
            let n = range.len();
            buf[range].copy_from_slice(&data[at..at + n]);
            Ok(())
        })
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let mut g = self.pieces.write();
        self.for_each_piece(file_id, offset, buf.len(), |piece, at, range| {
            let data = g.entry(piece.get()).or_insert_with(|| {
                let len = self.lengths.piece_length(piece) as usize;
                self.add_used(len as u64);
                vec![0u8; len].into_boxed_slice()
            });
            let n = range.len();
            data[at..at + n].copy_from_slice(&buf[range]);
            Ok(())
        })
    }

    fn remove_file(&self, _file_id: usize, _filename: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        let pieces = std::mem::take(&mut *self.pieces.write());
        Ok(Box::new(RamStorage {
            lengths: self.lengths,
            file_infos: self.file_infos.clone(),
            pieces: RwLock::new(pieces),
            used: self.used.clone(),
            mine: self.mine.clone(),
        }))
    }

    fn discard_piece(&self, piece_index: ValidPieceIndex) -> anyhow::Result<()> {
        if let Some(data) = self.pieces.write().remove(&piece_index.get()) {
            self.sub_used(data.len() as u64);
        }
        Ok(())
    }
}

impl Drop for RamStorage {
    fn drop(&mut self) {
        let freed: u64 = self.pieces.get_mut().values().map(|d| d.len() as u64).sum();
        self.sub_used(freed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_info::FileInfo;

    /// Two files over three 16 KiB pieces: file 0 is 20 KiB, file 1 is 28 KiB.
    fn storage(used: Arc<AtomicU64>) -> RamStorage {
        let pl = 16384u32;
        let lengths = Lengths::new(3 * pl as u64, pl).unwrap();
        let file_infos: FileInfos = vec![
            FileInfo {
                relative_filename: "a".into(),
                offset_in_torrent: 0,
                len: 20 * 1024,
                piece_range: 0..2,
                attrs: Default::default(),
            },
            FileInfo {
                relative_filename: "b".into(),
                offset_in_torrent: 20 * 1024,
                len: 28 * 1024,
                piece_range: 1..3,
                attrs: Default::default(),
            },
        ];
        RamStorage {
            lengths,
            file_infos,
            pieces: RwLock::new(HashMap::new()),
            used,
            mine: Arc::new(AtomicU64::new(0)),
        }
    }

    #[test]
    fn reads_back_writes_across_piece_boundaries() {
        let used = Arc::new(AtomicU64::new(0));
        let st = storage(used.clone());
        // 10 KiB into file 1 starts at torrent byte 30 KiB (piece 1) and runs
        // into piece 2.
        let data: Vec<u8> = (0..8192u32).map(|i| (i % 251) as u8).collect();
        st.pwrite_all(1, 10 * 1024, &data).unwrap();
        assert_eq!(used.load(Ordering::Relaxed), 2 * 16384);

        let mut back = vec![0u8; data.len()];
        st.pread_exact(1, 10 * 1024, &mut back).unwrap();
        assert_eq!(back, data);

        // Reading a piece that was never written fails instead of returning zeros.
        let mut b = [0u8; 16];
        assert!(st.pread_exact(0, 0, &mut b).is_err());
    }

    #[test]
    fn discard_and_drop_release_memory() {
        let used = Arc::new(AtomicU64::new(0));
        let st = storage(used.clone());
        st.pwrite_all(0, 0, &[1u8; 100]).unwrap();
        st.pwrite_all(1, 27 * 1024, &[2u8; 100]).unwrap(); // last piece (2)
        assert_eq!(used.load(Ordering::Relaxed), 2 * 16384);

        let p0 = st.lengths.validate_piece_index(0).unwrap();
        st.discard_piece(p0).unwrap();
        assert_eq!(used.load(Ordering::Relaxed), 16384);
        let mut b = [0u8; 10];
        assert!(st.pread_exact(0, 0, &mut b).is_err());

        let moved = st.take().unwrap();
        assert_eq!(used.load(Ordering::Relaxed), 16384);
        drop(st);
        assert_eq!(used.load(Ordering::Relaxed), 16384);
        drop(moved);
        assert_eq!(used.load(Ordering::Relaxed), 0);
    }
}

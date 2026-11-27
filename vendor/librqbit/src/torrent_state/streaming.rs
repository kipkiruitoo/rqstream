use std::{
    collections::VecDeque,
    io::SeekFrom,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Poll, Waker},
    time::Instant,
};

use anyhow::Context;
use dashmap::DashMap;

use librqbit_core::lengths::{CurrentPiece, Lengths, ValidPieceIndex};
use tokio::io::{AsyncRead, AsyncSeek};
use tracing::{debug, trace};

use crate::{ManagedTorrent, file_info::FileInfo, storage::TorrentStorage};

use super::{ManagedTorrentHandle, TorrentMetadata};

type StreamId = usize;

// 32 mb lookahead by default.
const PER_STREAM_BUF_DEFAULT: u64 = 32 * 1024 * 1024;

/// [PATCH: startup-window] Read-ahead of a stream that has just opened or
/// seeked. It grows to [`STARTUP_GROWTH`] times what the stream has read, up
/// to the full window. A player reads a file's header at the start before it
/// seeks to the resume point: that peek mustn't claim the whole window and
/// send every peer to the beginning while the player waits elsewhere.
const STARTUP_AHEAD: u64 = 8 * 1024 * 1024;
const STARTUP_GROWTH: u64 = 4;
/// ...and never fewer pieces than this: a piece comes from a single peer, so
/// with big pieces (season packs use several MiB) a window of one or two
/// pieces leaves every other peer idle while one slow peer holds the start.
const STARTUP_MIN_PIECES: u64 = 8;

/// [PATCH: urgent-pieces] The piece under the read position plus this many
/// after it count as urgent (see `PieceTracker::try_steal_urgent`).
const URGENT_PIECES_AHEAD: u32 = 2;

struct StreamState {
    file_id: usize,
    file_len: u64,
    file_abs_offset: u64,
    position: u64,
    /// [PATCH: startup-window] Where reading started (open or last seek).
    read_from: u64,
    /// [PATCH: startup-window] When it last read: the player's current
    /// stream is the one read most recently.
    last_read: Option<Instant>,
    waker: Option<Waker>,
}

impl StreamState {
    fn current_piece(&self, lengths: &Lengths) -> Option<CurrentPiece> {
        lengths.compute_current_piece(self.position, self.file_abs_offset)
    }

    fn queue<'a>(
        &self,
        lengths: &'a Lengths,
        ahead: u64,
        current: bool,
    ) -> impl Iterator<Item = ValidPieceIndex> + use<'a> {
        let start = self.file_abs_offset + self.position;
        // [PATCH: startup-window] Only the stream being read grows its window:
        // a connection the player has moved away from (or a prefetch hold)
        // keeps the startup window and can't hog the peers.
        let read = self.position.saturating_sub(self.read_from);
        let startup = STARTUP_AHEAD.max(STARTUP_MIN_PIECES * lengths.default_piece_length() as u64);
        let grown = if current { read.saturating_mul(STARTUP_GROWTH) } else { 0 };
        let ahead = ahead.min(startup.max(grown));
        let end = (start + ahead).min(self.file_abs_offset + self.file_len);
        let dpl = lengths.default_piece_length();
        let start_id = (start / dpl as u64).try_into().unwrap();
        let end_id = end.div_ceil(dpl as u64).try_into().unwrap();
        (start_id..end_id).filter_map(|i| lengths.validate_piece_index(i))
    }
}

pub(crate) struct TorrentStreams {
    next_stream_id: AtomicUsize,
    streams: DashMap<StreamId, StreamState>,
    /// [PATCH: ram-streaming] How far ahead of each read position to fetch.
    ahead_bytes: AtomicU64,
    /// [PATCH: ram-streaming] False for a stream held in memory: download
    /// only the stream windows, never the rest of the file in order.
    natural_order: AtomicBool,
    /// [PATCH: ram-streaming] Signalled when a stream opens or its read
    /// position enters another piece, so idle peers pick up the pieces that
    /// just came into its window instead of sleeping out their timer.
    pub(crate) window_moved: tokio::sync::Notify,
}

impl Default for TorrentStreams {
    fn default() -> Self {
        Self {
            next_stream_id: AtomicUsize::new(0),
            streams: DashMap::new(),
            ahead_bytes: AtomicU64::new(PER_STREAM_BUF_DEFAULT),
            natural_order: AtomicBool::new(true),
            window_moved: tokio::sync::Notify::new(),
        }
    }
}

/// [PATCH: ram-streaming] Where a stream is and how much is ready after it.
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct StreamBufferInfo {
    /// The stream's id within its torrent ([`FileStream::id`]).
    pub stream_id: usize,
    pub file_id: usize,
    /// Read position within the file.
    pub position: u64,
    /// Bytes from `position` that are downloaded without a gap.
    pub contiguous_bytes_ahead: u64,
    /// The stream read most recently: the one a player is waiting on.
    pub current: bool,
}

impl TorrentStreams {
    /// [PATCH: startup-window] The stream read most recently, if any has read.
    fn current_stream(&self) -> Option<StreamId> {
        self.streams
            .iter()
            .filter_map(|s| s.last_read.map(|t| (t, *s.key())))
            .max()
            .map(|(_, id)| id)
    }

    pub(crate) fn natural_order(&self) -> bool {
        self.natural_order.load(Ordering::Relaxed)
    }

    /// [PATCH: urgent-pieces] The piece each stream is reading plus the next
    /// few, in stream order.
    pub(crate) fn urgent_pieces(&self, lengths: &Lengths) -> Vec<ValidPieceIndex> {
        let mut out = Vec::new();
        for s in self.streams.iter() {
            let Some(cur) = s.current_piece(lengths) else { continue };
            let file_end = s.file_abs_offset + s.file_len;
            let last = (file_end.saturating_sub(1) / lengths.default_piece_length() as u64) as u32;
            for i in cur.id.get()..=(cur.id.get() + URGENT_PIECES_AHEAD).min(last) {
                if let Some(p) = lengths.validate_piece_index(i) {
                    if !out.contains(&p) {
                        out.push(p);
                    }
                }
            }
        }
        out
    }

    /// [PATCH: ram-streaming] Absolute byte ranges (in torrent space) of every
    /// stream's window: `behind` bytes before its position to `ahead` after.
    fn windows(&self, behind: u64, ahead: u64) -> Vec<(usize, u64, u64)> {
        self.streams
            .iter()
            .map(|s| {
                let pos = s.file_abs_offset + s.position;
                let start = pos.saturating_sub(behind).max(s.file_abs_offset);
                let end = (pos + ahead).min(s.file_abs_offset + s.file_len);
                (s.file_id, start, end)
            })
            .collect()
    }
    fn next_id(&self) -> usize {
        self.next_stream_id.fetch_add(1, Ordering::Relaxed)
    }

    fn register_waker(&self, stream_id: StreamId, waker: Waker) {
        if let Some(mut s) = self.streams.get_mut(&stream_id) {
            let vm = s.value_mut();
            vm.waker = Some(waker);
        }
    }

    // Interleave 1st, 2nd etc pieces from each active stream in turn until they get 1/10th of the file .
    pub(crate) fn iter_next_pieces<'a>(
        &'a self,
        lengths: &'a Lengths,
    ) -> impl Iterator<Item = ValidPieceIndex> + 'a {
        struct Interleave<I> {
            all: VecDeque<I>,
        }

        impl<I: Iterator<Item = ValidPieceIndex>> Iterator for Interleave<I> {
            type Item = ValidPieceIndex;

            fn next(&mut self) -> Option<Self::Item> {
                while let Some(mut it) = self.all.pop_front() {
                    if let Some(piece) = it.next() {
                        self.all.push_back(it);
                        return Some(piece);
                    }
                }
                None
            }
        }

        let ahead = self.ahead_bytes.load(Ordering::Relaxed);
        let current = self.current_stream();
        let mut all: Vec<_> = self
            .streams
            .iter()
            .map(|s| s.queue(lengths, ahead, Some(*s.key()) == current))
            .collect();

        // Shuffle to decrease determinism and make queueing fairer.
        use rand::seq::SliceRandom;
        all.shuffle(&mut rand::rng());

        Interleave { all: all.into() }
    }

    pub(crate) fn wake_streams_on_piece_completed(
        &self,
        piece_id: ValidPieceIndex,
        lengths: &Lengths,
    ) {
        for mut w in self.streams.iter_mut() {
            if w.value().current_piece(lengths).map(|p| p.id) == Some(piece_id)
                && let Some(waker) = w.value_mut().waker.take()
            {
                debug!(
                    stream_id = *w.key(),
                    piece_id = piece_id.get(),
                    "waking stream"
                );
                waker.wake();
            }
        }
    }

    fn drop_stream(&self, stream_id: StreamId) -> Option<StreamState> {
        debug!(stream_id, "dropping stream");
        self.streams.remove(&stream_id).map(|s| s.1)
    }

    pub(crate) fn streamed_file_ids(&self) -> impl Iterator<Item = usize> + '_ {
        self.streams.iter().map(|s| s.value().file_id)
    }
}

pub struct FileStream {
    torrent: ManagedTorrentHandle,
    metadata: Arc<TorrentMetadata>,
    streams: Arc<TorrentStreams>,
    stream_id: usize,
    file_id: usize,
    position: u64,

    // file params
    file_len: u64,
    file_torrent_abs_offset: u64,
    // [PATCH] No blocking-semaphore permit held for the stream's lifetime:
    // the session has 8, and piece writes need them too. A player with a
    // few connections open must not be able to starve the download.
}

macro_rules! map_io_err {
    ($e:expr) => {
        $e.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    };
}

macro_rules! poll_try_io {
    ($e:expr) => {{
        let e = map_io_err!($e);
        match e {
            Ok(r) => r,
            Err(e) => {
                debug!("stream error {e:#}");
                return Poll::Ready(Err(e));
            }
        }
    }};
}

impl AsyncRead for FileStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        tbuf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        // if the file is over, return 0
        if self.position == self.file_len {
            debug!(
                stream_id = self.stream_id,
                file_id = self.file_id,
                "stream completed, EOF"
            );
            return Poll::Ready(Ok(()));
        }

        let current = poll_try_io!(
            self.metadata
                .lengths()
                .compute_current_piece(self.position, self.file_torrent_abs_offset)
                .context("invalid position")
        );

        // if the piece is not there, register to wake when it is
        // check if we have the piece for real
        let have = poll_try_io!(self.torrent.with_chunk_tracker(|ct| {
            let have = ct.get_have_pieces().as_slice()[current.id.get() as usize];
            if !have {
                self.streams
                    .register_waker(self.stream_id, cx.waker().clone());
            }
            have
        }));
        if !have {
            debug!(stream_id = self.stream_id, file_id = self.file_id, piece_id = %current.id, "poll pending, not have");
            return Poll::Pending;
        }

        // actually stream the piece
        let buf = tbuf.initialize_unfilled();
        let file_remaining = self.file_len - self.position;
        let bytes_to_read: usize = poll_try_io!(
            (buf.len() as u64)
                .min(current.piece_remaining as u64)
                .min(file_remaining)
                .try_into()
        );

        let buf = &mut buf[..bytes_to_read];

        let start = Instant::now();
        poll_try_io!(poll_try_io!(self.torrent.shared.spawner.block_in_place(
            || {
                self.torrent.with_storage_and_file(
                    self.file_id,
                    |files, _fi| {
                        files.pread_exact(self.file_id, self.position, buf)?;
                        Ok::<_, anyhow::Error>(())
                    },
                    &self.metadata,
                )
            }
        )));

        trace!(
            buflen = buf.len(),
            stream_id = self.stream_id,
            file_id = self.file_id,
            read_time = ?start.elapsed(),
            "will write bytes"
        );

        self.as_mut().advance(bytes_to_read as u64);
        tbuf.advance(bytes_to_read);

        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for FileStream {
    fn start_seek(
        mut self: std::pin::Pin<&mut Self>,
        position: std::io::SeekFrom,
    ) -> std::io::Result<()> {
        let end_i64 = map_io_err!(TryInto::<i64>::try_into(self.file_len))?;
        let new_pos: i64 = match position {
            SeekFrom::Start(s) => map_io_err!(s.try_into())?,
            SeekFrom::End(e) => map_io_err!(TryInto::<i64>::try_into(self.file_len))? + e,
            SeekFrom::Current(o) => map_io_err!(TryInto::<i64>::try_into(self.position))? + o,
        };

        if new_pos < 0 || new_pos > end_i64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                anyhow::anyhow!("invalid seek"),
            ));
        }

        let new_pos: u64 = map_io_err!(new_pos.try_into())?;
        // [PATCH: startup-window] A seek starts a new read: small window again.
        if let Some(mut st) = self.streams.streams.get_mut(&self.stream_id) {
            st.value_mut().read_from = new_pos;
        }
        self.as_mut().set_position(new_pos);
        debug!(stream_id = self.stream_id, position = self.position, "seek");
        Ok(())
    }

    fn poll_complete(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<u64>> {
        Poll::Ready(Ok(self.position))
    }
}

impl Drop for FileStream {
    fn drop(&mut self) {
        self.streams.drop_stream(self.stream_id);
    }
}

impl ManagedTorrent {
    fn with_storage_and_file<F, R>(
        &self,
        file_id: usize,
        f: F,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<R>
    where
        F: FnOnce(&dyn TorrentStorage, &FileInfo) -> R,
    {
        self.with_state(|s| {
            let files = match s {
                crate::ManagedTorrentState::Paused(p) => &*p.files,
                crate::ManagedTorrentState::Live(l) => &*l.files,
                s => anyhow::bail!("with_storage_and_file: invalid state: {}", s.name()),
            };
            let fi = metadata.file_infos.get(file_id).context("invalid file")?;
            Ok(f(files, fi))
        })
    }

    fn streams(&self) -> anyhow::Result<Arc<TorrentStreams>> {
        self.with_state(|s| match s {
            crate::ManagedTorrentState::Paused(p) => Ok(p.streams.clone()),
            crate::ManagedTorrentState::Live(l) => Ok(l.streams.clone()),
            s => anyhow::bail!("streams: invalid state {}", s.name()),
        })
    }

    fn maybe_reconnect_needed_peers_for_file(&self, file_id: usize) -> bool {
        // If we have the full file, don't bother.
        if self.is_file_finished(file_id) {
            return false;
        }
        self.with_state(|state| {
            if let crate::ManagedTorrentState::Live(l) = &state {
                l.reconnect_all_not_needed_peers();
            }
        });
        true
    }

    fn is_file_finished(&self, file_id: usize) -> bool {
        let metadata = self.metadata.load();
        let metadata = match metadata.as_ref() {
            Some(r) => r,
            None => return false,
        };
        // TODO: would be nice to remove locking
        self.with_chunk_tracker(|ct| ct.is_file_finished(&metadata.file_infos[file_id]))
            .unwrap_or(false)
    }

    pub async fn stream(self: Arc<Self>, file_id: usize) -> anyhow::Result<FileStream> {
        // Streams need live or paused state, so wait out the initial check
        // of existing data instead of failing while it runs.
        self.wait_until_initialized().await?;
        let metadata = self
            .metadata
            .load_full()
            .context("torrent metadata is not resolved")?;
        let (fd_len, fd_offset) = self.with_storage_and_file(
            file_id,
            |_fd, fi| (fi.len, fi.offset_in_torrent),
            &metadata,
        )?;
        let streams = self.streams()?;
        let s = FileStream {
            stream_id: streams.next_id(),
            streams: streams.clone(),
            file_id,
            position: 0,

            file_len: fd_len,
            file_torrent_abs_offset: fd_offset,
            torrent: self,
            metadata,
        };
        s.torrent.maybe_reconnect_needed_peers_for_file(file_id);
        streams.streams.insert(
            s.stream_id,
            StreamState {
                file_id,
                position: 0,
                read_from: 0,
                last_read: None,
                waker: None,
                file_len: fd_len,
                file_abs_offset: fd_offset,
            },
        );
        // [PATCH: ram-streaming] Its window is new work for idle peers.
        streams.window_moved.notify_waiters();

        debug!(stream_id = s.stream_id, file_id, "started stream");

        Ok(s)
    }
}

// [PATCH: ram-streaming] Window control, eviction and buffer reporting.
impl ManagedTorrent {
    /// How far ahead of each read position to download, and whether to keep
    /// downloading the rest of the selected files in order (false for a
    /// stream held in memory).
    pub fn set_stream_window(&self, ahead_bytes: u64, natural_order: bool) -> anyhow::Result<()> {
        let streams = self.streams()?;
        streams.ahead_bytes.store(ahead_bytes.max(1), Ordering::Relaxed);
        streams.natural_order.store(natural_order, Ordering::Relaxed);
        Ok(())
    }

    /// For each open stream: its position and how much is ready after it.
    pub fn stream_buffers(&self) -> Vec<StreamBufferInfo> {
        let Ok(streams) = self.streams() else { return Vec::new() };
        let Some(metadata) = self.metadata.load_full() else { return Vec::new() };
        let lengths = *metadata.lengths();
        let current = streams.current_stream();
        let positions: Vec<_> = streams
            .streams
            .iter()
            .map(|s| (*s.key(), s.file_id, s.position, s.file_abs_offset, s.file_len))
            .collect();
        self.with_chunk_tracker(|ct| {
            let have = ct.get_have_pieces().as_slice();
            positions
                .into_iter()
                .map(|(stream_id, file_id, position, abs, len)| {
                    let file_end = abs + len;
                    let pl = lengths.default_piece_length() as u64;
                    let mut cursor = abs + position;
                    while cursor < file_end {
                        let piece = (cursor / pl) as usize;
                        if !have.get(piece).map(|b| *b).unwrap_or(false) {
                            break;
                        }
                        cursor = ((piece as u64) + 1) * pl;
                    }
                    StreamBufferInfo {
                        current: Some(stream_id) == current,
                        stream_id,
                        file_id,
                        position,
                        contiguous_bytes_ahead: cursor.min(file_end) - (abs + position),
                    }
                })
                .collect()
        })
        .unwrap_or_default()
    }

    /// Drops up to `release_target` bytes of verified pieces of the streamed
    /// files that no stream needs: more than `behind_bytes` before a read
    /// position, or past its window ahead, farthest first. The first and last
    /// `edge_bytes` of each streamed file are kept, since players re-read the
    /// container header and index there on every seek. Does nothing while no
    /// stream is open. Returns the bytes released.
    ///
    /// Call it only under memory pressure: a player moves its read position
    /// around while it opens a file (header, index at the end, resume point),
    /// and evicting on every move throws away what it's about to read.
    pub fn evict_unneeded_stream_pieces(
        &self,
        behind_bytes: u64,
        edge_bytes: u64,
        release_target: u64,
    ) -> anyhow::Result<u64> {
        let streams = self.streams()?;
        let ahead = streams.ahead_bytes.load(Ordering::Relaxed);
        let windows = streams.windows(behind_bytes, ahead);
        if windows.is_empty() {
            return Ok(0);
        }
        self.with_state(|s| match s {
            crate::ManagedTorrentState::Live(l) => {
                l.evict_pieces_outside(&windows, edge_bytes, release_target)
            }
            _ => Ok(0),
        })
    }
}

impl FileStream {
    /// [PATCH] This stream's id within its torrent, as reported by
    /// [`ManagedTorrent::stream_buffers`].
    pub fn id(&self) -> usize {
        self.stream_id
    }

    pub fn position(&self) -> u64 {
        self.position
    }

    fn advance(&mut self, diff: u64) {
        if let Some(mut st) = self.streams.streams.get_mut(&self.stream_id) {
            st.value_mut().last_read = Some(Instant::now());
        }
        self.set_position(self.position + diff)
    }

    fn set_position(&mut self, new_pos: u64) {
        let pl = self.metadata.lengths().default_piece_length() as u64;
        let abs = self.file_torrent_abs_offset;
        let piece_changed = (abs + self.position) / pl != (abs + new_pos) / pl;
        self.position = new_pos;
        self.streams
            .streams
            .get_mut(&self.stream_id)
            .unwrap()
            .value_mut()
            .position = new_pos;
        // [PATCH: ram-streaming]
        if piece_changed {
            self.streams.window_moved.notify_waiters();
        }
    }

    pub fn len(&self) -> u64 {
        self.file_len
    }
}

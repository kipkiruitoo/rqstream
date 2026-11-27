# librqbit 9.1.0, patched for streaming

This is the crates.io release of `librqbit` 9.1.0, used through
`[patch.crates-io]` in `rust/stream-server/Cargo.toml`. Every other rqbit
crate (dht, utp, core, …) still comes from crates.io. Changes are tagged
`[PATCH: …]` in the source.

To move to a newer librqbit: copy the new release over this directory
(`~/.cargo/registry/src/*/librqbit-X.Y.Z`), then re-apply the changes below.
`grep -rn "\[PATCH" src` lists every place.

## urgent-pieces: disabled

`piece_tracker.rs`

`try_steal_urgent` let any peer take over the piece a stream waits on after a
short hold, even one with no history. On a real swarm (~20 idle peers) the
piece was passed from peer to peer faster than any could finish it, and
playback never started. The call is disabled; upstream's 3x/10x stealing
still applies. `test_stream_piece_not_handed_around_idle_peers` guards it.
A future version should request the piece from a second peer instead.

## startup-window: a fresh read only claims a small window

`torrent_state/streaming.rs`

A stream that has just opened or seeked fetches 8 MiB ahead, growing to 4x
what it has read, up to the configured window. A player reads the header at
the start before it seeks to the resume point; with the full window that peek
sent every peer to the beginning while the player waited elsewhere.

Only the stream read most recently (`StreamState::last_read`) grows its
window; a connection the player has moved away from, or a prefetch hold,
keeps the startup window and can't hog the peers.
`StreamBufferInfo` carries `stream_id` and `current` (the stream being read),
and `FileStream::id()` gives a stream's id, so the server can tell the
player's streams from its own and report what's ready where it's reading.

## ram-streaming: streams held in memory, watched pieces dropped

`storage/ram.rs` (new), `storage/mod.rs`, `chunk_tracker.rs`,
`piece_tracker.rs`, `torrent_state/streaming.rs`, `torrent_state/live/mod.rs`

- `storage::ram::RamStorageFactory`: pieces live in RAM; one shared counter
  tracks the bytes all such storages hold.
- `TorrentStorage::discard_piece` (default no-op): release a piece's bytes.
- `ManagedTorrent::set_stream_window(ahead_bytes, natural_order)`: read-ahead
  per stream (upstream: fixed 32 MiB); with `natural_order = false` only the
  stream windows are downloaded, never the rest of the file.
- `ManagedTorrent::evict_unneeded_stream_pieces(behind, edge, target)`: drops
  up to `target` bytes of verified pieces outside every stream's window,
  farthest first, keeping the file's first/last `edge` bytes. Callers should
  evict only under memory pressure (`RamStorageFactory::used_bytes_of` gives a
  torrent's own usage): a player moves its read position around while
  opening a file, and eager eviction threw away what it read next. An evicted piece stops being "have" (so it's never uploaded) but is
  not re-queued; a stream that reaches it again fetches it through the
  priority path. Takes the state lock, then only *tries* the piece lock, so it
  can't deadlock with writers and skips pieces being written or uploaded.
- Upload reads (`read_chunk`) hold the piece's read lock so eviction can't
  drop a piece mid-read.
- `ManagedTorrent::stream_buffers()`: each stream's position and the
  contiguous bytes downloaded after it.
- Idle peers wake when a stream opens or its read position enters another
  piece (`TorrentStreams::window_moved`). Without natural-order downloading,
  nothing else tells them the window moved, and they'd sleep out their 5 s
  timer while the player waits.
- `session_persistence/json.rs`: a torrent with non-filesystem storage is not
  saved (upstream refuses to add it at all). It can't be restored anyway.
- `torrent_state/initializing.rs`: a RAM torrent starts with nothing — no
  fastresume load, no initial check. A `.bitv` left by a killed run would
  otherwise claim pieces that aren't in memory.

## No blocking permit held per stream

`torrent_state/streaming.rs`

9.x made every open `FileStream` hold one of the session's 8 blocking-I/O
permits for its whole life. Those permits also gate piece writes, so a player
with several connections open could starve the download. Streams no longer
hold one (8.1 behaviour); each read still runs in `block_in_place`.

## upload-trickle: per-torrent upload limit at runtime

`torrent_state/live/mod.rs`

`TorrentStateLive::set_upload_bps`. The server drops a torrent's upload to a
trickle once nothing has streamed from it for a while, without disconnecting
its peers.

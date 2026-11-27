# HTTP API

The server listens on `127.0.0.1:<port>` only (11470 by default in the
Flutter plugin and the CLI). Every reply is JSON, except the stream and
audio-proxy endpoints, which return media.

Errors come back as a non-2xx status with a body of:

```json
{ "error": "torrent not found 0" }
```

A torrent can be addressed by its 40-character hex info hash or by its numeric
id in the session (`torrent_id`). Prefer the hash: an id only means something
within one run of the server.

The API is versioned with the crate. Until 1.0, a minor version bump may
change it; the changelog says so when it does.

---

## Streaming model

There are two kinds of torrent:

- **Streams** (`POST /torrents`) are for playing now. Only one is kept: adding
  a stream removes every other stream, and its data, first. By default a
  stream lives in RAM (see `storage`), and watched pieces are dropped as the
  player moves on.
- **Downloads** (`POST /torrents/download`) are kept on disk and are
  *protected*. Adding a stream never removes them, and the protection survives
  restarts. Release one with `DELETE /torrents/download/{hash}` once you've
  moved the file where you want it.

Either way, you play the returned `stream_url` with any player that does HTTP
range requests.

---

## `GET /`

Health check.

```json
{ "status": "running", "port": 11470, "version": "0.1.0" }
```

## `POST /torrents`: start a stream

```json
{
  "magnet_uri": "magnet:?xt=urn:btih:…",
  "file_index": -1,
  "only_files": [3],
  "storage": "ram",
  "resume_fraction": 0.42
}
```

| Field | Type | Default | Meaning |
|---|---|---|---|
| `magnet_uri` | string | required | Magnet link. |
| `file_index` | int | `0` | File to stream. Pass `-1` to let the server pick: the largest video file that isn't a sample or trailer, or else the largest file. An index out of range also falls back to that choice. |
| `only_files` | int[] | the chosen file | Files to download. Defaults to the streamed file alone, so a season pack doesn't fill the disk. |
| `storage` | `"ram"` \| `"disk"` | `"ram"` | Where the stream's pieces are held. The RAM budget is an eighth of device memory, between 128 MiB and 1 GiB (`STREAM_SERVER_RAM_BUDGET_MB` overrides it). |
| `resume_fraction` | number 0..1 | none | Where playback will start, as a share of the file. The server begins fetching there at once. |

The call waits until the torrent's metadata is known: about a second for a
well-shared torrent, up to a minute or more for a rare one. Use a client
timeout of at least 60 s. Metadata is cached on disk (the newest 300
torrents), so adding the same torrent again is instant.

```json
{
  "info_hash": "dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c",
  "torrent_id": 0,
  "file_index": 1,
  "stream_url": "http://127.0.0.1:11470/dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c/1",
  "status": "downloading"
}
```

`400` if the magnet can't be parsed or added.

## `POST /torrents/download`: start a protected download

Same body as `POST /torrents` (`storage` and `resume_fraction` are ignored;
downloads always go to disk). Other torrents are left alone.

```json
{
  "info_hash": "…",
  "torrent_id": 2,
  "stream_url": "http://127.0.0.1:11470/…/0",
  "status": "downloading"
}
```

## `DELETE /torrents/download/{hash}?delete_files=true`

Drops the protection. With `delete_files=true` (the default) it also removes
the torrent and its data. Pass `false` if you have already moved the file and
only want the torrent forgotten later.

```json
{ "ok": true }
```

## `GET /torrents`

```json
{ "torrents": [ { "id": 0, "info_hash": "…" } ] }
```

## `DELETE /torrents`

Stops every torrent, protected ones included, and keeps their files.

```json
{ "deleted": 2 }
```

## `DELETE /torrents/{hash}?delete_files=false`

Removes one torrent. `delete_files` defaults to `false`.

```json
{ "ok": true }
```

## `GET /torrents/{hash}/stats`

```json
{
  "state": "live",
  "total_bytes": 276299776,
  "progress_bytes": 3932160,
  "uploaded_bytes": 0,
  "fetched_bytes": 4964352,
  "finished": false,
  "download_speed": 5725151,
  "upload_speed": 0,
  "live_peers": 14,
  "seen_peers": 823,
  "connecting_peers": 114,
  "buffers": [
    { "stream_id": 3, "file_id": 1, "position": 104857600,
      "contiguous_bytes_ahead": 25165824, "current": true }
  ],
  "ready_bytes": 25165824,
  "ram_used_bytes": 6553600,
  "ram_budget_bytes": 1073741824
}
```

| Field | Meaning |
|---|---|
| `state` | librqbit's state: `initializing`, `live`, `paused`, `error`. |
| `progress_bytes` | Bytes held now. For a RAM stream this can *fall*, as watched pieces are dropped. |
| `fetched_bytes` | Bytes fetched from peers this session; only grows. `null` until live. |
| `download_speed`, `upload_speed` | Bytes per second. `null` until live. |
| `live_peers`, `seen_peers`, `connecting_peers` | Connected, discovered, and being dialled. Many seen and none live means a dead swarm; some live and slow means a slow one. |
| `buffers` | One entry per open player connection: its read position in the file and the bytes ready after it without a gap. The server's own prefetching is left out. |
| `ready_bytes` | `contiguous_bytes_ahead` of the connection the player read most recently. Use it as the buffer bar. `null` before the player reads. |

Uploads drop to 16 KiB/s after 30 s with no player connected, and go back to
unlimited when one connects.

`404` if the torrent isn't known.

## `GET /torrents/{hash}/files`

```json
{
  "files": [
    { "index": 1, "name": "Big Buck Bunny.mp4", "length": 276134947,
      "included": true, "absolute_path": "/data/rqstream/Big Buck Bunny/Big Buck Bunny.mp4" }
  ]
}
```

`absolute_path` is where the file is (or will be) on disk. Once `finished` is
true for a download, you can move it from there.

## `GET /{hash}/{file_index}` and `GET /{hash}/{file_index}/{filename}`

The media itself. The second form only adds a filename for players that look
at the URL's extension.

- Supports `Range: bytes=start-` and `bytes=start-end` (`206` with
  `Content-Range`); no range gives `200` with the whole file.
- `Content-Type` comes from the file's extension.
- Answers the DLNA headers (`transferMode.dlna.org`,
  `getcontentFeatures.dlna.org`), so TVs and media renderers can play it.
- Each read waits for the pieces it needs; seeking moves the download to the
  new position. `503` if the torrent has no metadata yet.

## `POST /audio-proxy`, `GET /audio-proxy/{id}`

A separate helper: fetch remote audio with your own headers, decode it, and
serve it back as WAV. It's there for players that can't send custom headers
or can't decode a codec. It has nothing to do with torrents.

```json
{ "url": "https://example.com/track.m4a", "headers": { "Referer": "…" }, "hint": "m4a" }
```

`hint` is the container extension. Leave it out to take it from the URL.

```json
{ "session_id": "…", "proxy_url": "http://127.0.0.1:11470/audio-proxy/…" }
```

`GET proxy_url` streams `audio/x-wav` (no range support). Sessions expire
after 30 minutes. Decodes MP3, AAC, ALAC, FLAC, Vorbis, WAV, in MP4, MKV,
Ogg and raw containers.

---

## Files kept in the download directory

| Path | What |
|---|---|
| `.dht.json` | DHT routing table, so the first torrent of a run finds peers quickly. |
| `.meta/` | Cached torrent metadata. |
| `.protected_hashes` | Downloads that streams must not remove. |
| `.trackers_best.txt` | Cached public tracker list, refreshed at most daily from [ngosang/trackerslist](https://github.com/ngosang/trackerslist). |
| session JSON | librqbit's own fast-resume state. |

## Security

The server binds to loopback only, but it has no authentication, and it
allows any CORS origin. A web page open in a browser on the same device can
therefore call it, including the audio proxy, which fetches any URL. That's
acceptable inside a mobile or TV app. On a shared desktop, or when embedding
it next to a browser, run it on a random port, or put your own auth in front
of it.

# rqstream

Stream torrents over local HTTP. Hand it a magnet link and it returns a URL
any video player can open, with seeking. It's built on
[librqbit](https://github.com/ikatson/rqbit) and meant to be embedded in
mobile, TV and desktop apps.

```sh
make cli
server/target/release/rqstream --port 11470 &

curl -s localhost:11470/torrents -H 'content-type: application/json' \
  -d '{"magnet_uri":"magnet:?xt=urn:btih:dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c&dn=Big+Buck+Bunny&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce","file_index":-1}'
# {"info_hash":"dd82…","file_index":1,"stream_url":"http://127.0.0.1:11470/dd82…/1",…}

mpv http://127.0.0.1:11470/dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c/1
```

## What it does for streaming

librqbit is a full BitTorrent client. rqstream adds what playback needs:

- **Starts quickly and seeks.** A new or seeked stream claims a small window
  first and grows it as the player reads, so a player that peeks at the header
  and then jumps to the resume point doesn't send every peer to the wrong
  place. The end of the file (where MP4 and MKV keep their index) and the
  resume point are fetched at once.
- **RAM-only streams.** By default a stream lives in memory: an eighth of
  device RAM, between 128 MiB and 1 GiB. Pieces already watched are dropped
  under pressure, so a file larger than the device's free storage still plays.
- **Picks the file.** Pass `file_index: -1` and it takes the largest video
  that isn't a sample or trailer, and downloads only that file of a season
  pack.
- **Remembers.** Torrent metadata and the DHT table are cached, so playing a
  torrent again, or the first play after a restart, doesn't wait for DHT
  bootstrap and metadata exchange.
- **Downloads alongside streams.** A download is protected: starting a stream
  never removes it.
- **Reports what a player needs.** Bytes ready ahead of the read position, and
  live versus seen peers, so you can tell a dead torrent from a slow one.
- **DLNA headers**, so TVs and media renderers can play the URL.
- **Audio proxy.** It can also fetch remote audio with custom headers, decode
  it and serve it as WAV, for players that can't do either.

The librqbit changes are in [`vendor/librqbit/PATCHES.md`](vendor/librqbit/PATCHES.md).
They're meant to go upstream.

## Repository layout

| Path | What |
|---|---|
| [`server/`](server/) | The Rust crate: HTTP server, C ABI, Android JNI, and the `rqstream` CLI. |
| [`vendor/librqbit/`](vendor/librqbit/) | librqbit 9.1.0 with the streaming patches, used through `[patch.crates-io]`. |
| [`flutter/`](flutter/) | Flutter plugin for Android and macOS, with a typed Dart client. |
| [`docs/API.md`](docs/API.md) | The HTTP API. |

## Embedding

The server runs inside your process and listens on `127.0.0.1`. You start and
stop it through one of the entry points below, and do everything else over
HTTP ([API](docs/API.md)).

| Host | Start / stop |
|---|---|
| Flutter (Android, macOS) | [`flutter/`](flutter/): `RqstreamServer.start()` |
| Any FFI (C, Swift, Dart, Python…) | `uint8_t stream_server_start(const char *download_dir, uint16_t port)` / `void stream_server_stop(void)` from `libstream_server` |
| Android, without Flutter | `com.rqbit.streamserver.StreamServer.initTls(context)`, then `.start(dir, port)` / `.stop()`. Copy [`StreamServer.kt`](flutter/android/src/main/kotlin/com/rqbit/streamserver/StreamServer.kt). |
| Rust | `stream_server::serve(dir, port, shutdown_rx).await` |

`start` blocks until the listener is bound and returns 1 (true) on success.
Calling it while the server runs does nothing. On Android, `initTls` must run
once first: librqbit's HTTPS uses the platform certificate verifier, which
needs the app's Context.

## Building

You need Rust stable (1.85 or later; librqbit uses edition 2024).

```sh
make cli        # host build of the CLI
make test       # Rust and Dart tests
make macos      # universal StreamServer.framework for the Flutter plugin
make android    # libstream_server.so for arm64-v8a, armeabi-v7a, x86_64, x86
```

`make android` needs [cargo-ndk](https://github.com/bbqsrc/cargo-ndk) and an
Android NDK. Set `ANDROID_HOME` and `NDK_VERSION`, or `NDK_ROOT`, if yours
isn't at the default path. Release builds are size-optimised
(`opt-level = "z"`, LTO, stripped): 6 to 11 MB per Android ABI.

Linux and Windows build with plain `cargo build --release --lib`. The plugin
doesn't bundle the library on those yet, so pass its path to
`RqstreamServer.start(libraryPath: …)`. iOS isn't supported yet: it needs a
static library and an XCFramework, and nobody has tried it.

## Status

The server comes out of an app in daily use on Android phones and Android TV
boxes. The macOS build is newer and less tried. The HTTP API may still
change before 1.0. The changelog will say when it does.

## Legal

rqstream is a general-purpose BitTorrent client. It doesn't include, index or
point to any content. You're responsible for what you download and share with
it, and for following the laws where you are. The examples use
[Big Buck Bunny](https://peach.blender.org/), © Blender Foundation, CC BY 3.0.

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or
[MIT](LICENSE-MIT), at your option. The vendored librqbit is Apache-2.0; see
[NOTICE](NOTICE).

Unless you explicitly state otherwise, any contribution you intentionally
submit for inclusion is dual licensed as above, without any additional terms
or conditions.

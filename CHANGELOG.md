# Changelog

## 0.1.0 (unreleased)

First public release.

- HTTP server that streams torrents with range requests, built on a patched
  librqbit 9.1.0 (see `vendor/librqbit/PATCHES.md`).
- Streams held in RAM, watched pieces dropped; resume-point prefetch;
  protected on-disk downloads; cached metadata and DHT table.
- Audio proxy: fetch with custom headers, decode, serve as WAV.
- C ABI, Android JNI and Rust (`serve`) entry points, and the `rqstream` CLI.
- Flutter plugin (`flutter/`) for Android and macOS with a typed client.

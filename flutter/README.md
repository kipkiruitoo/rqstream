# rqstream for Flutter

Stream torrents in a Flutter app. The plugin embeds the
[rqstream](../README.md) server, which serves torrent files over local HTTP
with seeking, so any player (video_player, media_kit, better_player…) can play
them.

| Platform | Status |
|---|---|
| Android (API 24+) | ✅ arm64-v8a, armeabi-v7a, x86_64, x86 |
| macOS (10.15+) | ✅ universal, via CocoaPods |
| Linux, Windows | Pass your own build with `libraryPath:` |
| iOS, web | ❌ |

## Use

```dart
import 'package:rqstream/rqstream.dart';

final client = await RqstreamServer.start();

// -1: let the server pick the main video file.
final stream = await client.stream(magnet, fileIndex: -1, resumeFraction: 0.3);
player.open(stream.streamUrl);

// Buffer bar and dead-torrent detection.
final s = await client.stats(stream.infoHash);
print('${s.readyBytes} bytes ready, ${s.livePeers}/${s.seenPeers} peers');

await RqstreamServer.stop();
```

Starting a stream removes the previous stream. To keep a file, use
`client.download(magnet)`. Then, when `stats(...).finished` is true, find it
with `client.files(hash)`, move it, and call `client.release(hash)`.

The full API, with what every field means, is in
[docs/API.md](../docs/API.md).

## Build the native library

The plugin doesn't ship prebuilt binaries yet. From the repo root:

```sh
make android    # → flutter/android/src/main/jniLibs/<abi>/libstream_server.so
make macos      # → flutter/macos/Frameworks/StreamServer.framework
```

Then depend on the plugin by path or git:

```yaml
dependencies:
  rqstream:
    git:
      url: https://github.com/kipkiruitoo/rqstream
      path: flutter
```

### Android

The plugin adds the `INTERNET` permission. Most players refuse plain `http://`
unless you allow it, so allow it for loopback in
`res/xml/network_security_config.xml`:

```xml
<network-security-config>
    <domain-config cleartextTrafficPermitted="true">
        <domain includeSubdomains="false">127.0.0.1</domain>
    </domain-config>
</network-security-config>
```

Then reference it from `<application android:networkSecurityConfig="@xml/network_security_config">`.
[`example/`](example/) does both.

### macOS

The app needs network access in both entitlement files
(`macos/Runner/DebugProfile.entitlements` and `Release.entitlements`):

```xml
<key>com.apple.security.network.client</key><true/>
<key>com.apple.security.network.server</key><true/>
```

The app uses CocoaPods. Swift Package Manager isn't supported yet.

## Test

```sh
flutter test                                   # client, against a fake server
RQSTREAM_LIB=$PWD/macos/Frameworks/StreamServer.framework/StreamServer \
  flutter test test/native_test.dart           # the real library, after make macos
```

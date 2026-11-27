import 'dart:ffi' as ffi;
import 'dart:io';
import 'dart:isolate';

import 'package:ffi/ffi.dart';
import 'package:flutter/services.dart';

import 'client.dart';
import 'models.dart';

/// Starts and stops the embedded server.
///
/// Android goes through the plugin (the native TLS verifier needs the app's
/// Context). Everywhere else the library is called through dart:ffi.
class RqstreamServer {
  RqstreamServer._();

  static const defaultPort = 11470;
  static const _channel = MethodChannel('dev.rqstream/server');

  /// Start the server on 127.0.0.1:[port] and return a client for it.
  /// Starting it while it runs does nothing.
  ///
  /// [downloadDir] holds torrent data, the DHT table and cached metadata.
  /// It defaults to the app's files directory on Android, and to a folder in
  /// the system temp directory elsewhere: pass your app's support directory
  /// to keep the cache across reboots.
  ///
  /// [libraryPath] overrides where the native library is loaded from (not
  /// used on Android): for Linux or Windows hosts, or a library you built
  /// yourself.
  static Future<RqstreamClient> start({
    String? downloadDir,
    int port = defaultPort,
    String? libraryPath,
  }) async {
    final bool started;
    if (Platform.isAndroid) {
      started = await _channel.invokeMethod<bool>('start', {
            'downloadDir': ?downloadDir,
            'port': port,
          }) ??
          false;
    } else {
      final dir = downloadDir ?? '${Directory.systemTemp.path}/rqstream';
      final path = libraryPath ?? StreamServerLibrary.defaultPath();
      // The call blocks until the listener is bound, so keep it off the UI
      // isolate. The server itself is process-wide, not tied to the isolate.
      started = await Isolate.run(() => StreamServerLibrary.open(path).start(dir, port));
    }
    if (!started) {
      throw RqstreamException(
        'server did not start on port $port (is another process using it?)',
      );
    }
    return RqstreamClient(port: port);
  }

  /// Stop the server. Safe to call when it isn't running.
  static Future<void> stop({String? libraryPath}) async {
    if (Platform.isAndroid) {
      await _channel.invokeMethod<void>('stop');
    } else {
      final path = libraryPath ?? StreamServerLibrary.defaultPath();
      await Isolate.run(() => StreamServerLibrary.open(path).stop());
    }
  }
}

/// dart:ffi bindings for the C entry points of the native library.
class StreamServerLibrary {
  StreamServerLibrary._(this._start, this._stop);

  /// Throws if the library can't be loaded or lacks the entry points.
  factory StreamServerLibrary.open(String path) {
    final lib = ffi.DynamicLibrary.open(path);
    return StreamServerLibrary._(
      lib.lookupFunction<ffi.Uint8 Function(ffi.Pointer<Utf8>, ffi.Uint16),
          int Function(ffi.Pointer<Utf8>, int)>('stream_server_start'),
      lib.lookupFunction<ffi.Void Function(), void Function()>('stream_server_stop'),
    );
  }

  final int Function(ffi.Pointer<Utf8>, int) _start;
  final void Function() _stop;

  bool start(String downloadDir, int port) {
    final dir = downloadDir.toNativeUtf8();
    try {
      return _start(dir, port) != 0;
    } finally {
      malloc.free(dir);
    }
  }

  void stop() => _stop();

  /// Where the library is in an app built with this plugin.
  static String defaultPath() {
    if (Platform.isMacOS) {
      // Runner.app/Contents/MacOS/Runner → Contents/Frameworks
      final frameworks = '${File(Platform.resolvedExecutable).parent.parent.path}/Frameworks';
      const binary = 'StreamServer.framework/Versions/A/StreamServer';
      if (File('$frameworks/$binary').existsSync()) return '$frameworks/$binary';
      return 'StreamServer.framework/StreamServer'; // let dyld search @rpath
    }
    if (Platform.isWindows) return 'stream_server.dll';
    return 'libstream_server.so';
  }
}

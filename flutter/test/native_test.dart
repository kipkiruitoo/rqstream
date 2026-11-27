// Runs the real native library through dart:ffi. Skipped unless
// RQSTREAM_LIB points at one, e.g. after `make macos`:
//
//   RQSTREAM_LIB=$PWD/macos/Frameworks/StreamServer.framework/StreamServer flutter test
@TestOn('mac-os || linux || windows')
library;

import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:rqstream/rqstream.dart';

void main() {
  final lib = Platform.environment['RQSTREAM_LIB'];
  const port = 11497;

  test('starts, answers, stops, and starts again', () async {
    final dir = await Directory.systemTemp.createTemp('rqstream-test');
    addTearDown(() async {
      await RqstreamServer.stop(libraryPath: lib);
      await dir.delete(recursive: true);
    });

    var client = await RqstreamServer.start(downloadDir: dir.path, port: port, libraryPath: lib);
    expect((await client.health()).status, 'running');
    expect(await client.torrents(), isEmpty);
    await expectLater(
      client.stats('0000000000000000000000000000000000000000'),
      throwsA(isA<RqstreamException>().having((e) => e.statusCode, 'statusCode', 404)),
    );
    // A second start while running is a no-op.
    await RqstreamServer.start(downloadDir: dir.path, port: port, libraryPath: lib);
    client.close(force: true);

    await RqstreamServer.stop(libraryPath: lib);
    // Give the listener a moment to close.
    await Future<void>.delayed(const Duration(milliseconds: 500));

    client = await RqstreamServer.start(downloadDir: dir.path, port: port, libraryPath: lib);
    expect((await client.health()).port, port);
    client.close(force: true);
  }, skip: lib == null ? 'set RQSTREAM_LIB to run' : false);
}

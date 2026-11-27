import 'dart:convert';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:rqstream/rqstream.dart';

/// A stand-in server that records requests and answers with canned JSON.
class FakeServer {
  late HttpServer _server;
  final requests = <({String method, Uri uri, Object? body})>[];
  int status = 200;
  Object? reply = const {};

  int get port => _server.port;

  Future<void> start() async {
    _server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    _server.listen((req) async {
      final text = await utf8.decoder.bind(req).join();
      requests.add((method: req.method, uri: req.uri, body: text.isEmpty ? null : jsonDecode(text)));
      req.response
        ..statusCode = status
        ..headers.contentType = ContentType.json
        ..write(jsonEncode(reply));
      await req.response.close();
    });
  }

  Future<void> stop() => _server.close(force: true);
}

void main() {
  late FakeServer fake;
  late RqstreamClient client;

  setUp(() async {
    fake = FakeServer();
    await fake.start();
    client = RqstreamClient(port: fake.port);
  });

  tearDown(() async {
    client.close(force: true);
    await fake.stop();
  });

  test('stream sends the body the server expects and parses the handle', () async {
    fake.reply = {
      'info_hash': 'dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c',
      'torrent_id': 0,
      'file_index': 1,
      'stream_url': 'http://127.0.0.1:11470/dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c/1',
      'status': 'downloading',
    };

    final h = await client.stream('magnet:?xt=urn:btih:dd82', resumeFraction: 0.5);

    final req = fake.requests.single;
    expect(req.method, 'POST');
    expect(req.uri.path, '/torrents');
    expect(req.body, {
      'magnet_uri': 'magnet:?xt=urn:btih:dd82',
      'file_index': -1,
      'storage': 'ram',
      'resume_fraction': 0.5,
    });
    expect(h.fileIndex, 1);
    expect(h.streamUrl.path, '/dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c/1');
  });

  test('download leaves out storage and resume', () async {
    fake.reply = {'info_hash': 'aa', 'torrent_id': 2, 'stream_url': 'http://127.0.0.1:1/aa/0'};
    final h = await client.download('magnet:x', onlyFiles: [0, 3]);
    final req = fake.requests.single;
    expect(req.uri.path, '/torrents/download');
    expect(req.body, {'magnet_uri': 'magnet:x', 'file_index': -1, 'only_files': [0, 3]});
    expect(h.fileIndex, isNull);
  });

  test('stats parses a live torrent', () async {
    fake.reply = {
      'state': 'live',
      'total_bytes': 1000,
      'progress_bytes': 400,
      'uploaded_bytes': 0,
      'fetched_bytes': 500,
      'finished': false,
      'download_speed': 123,
      'upload_speed': 0,
      'live_peers': 3,
      'seen_peers': 40,
      'connecting_peers': 5,
      'buffers': [
        {'stream_id': 2, 'file_id': 1, 'position': 100, 'contiguous_bytes_ahead': 300, 'current': true},
      ],
      'ready_bytes': 300,
      'ram_used_bytes': 10,
      'ram_budget_bytes': 20,
    };
    final s = await client.stats('aa');
    expect(fake.requests.single.uri.path, '/torrents/aa/stats');
    expect(s.livePeers, 3);
    expect(s.readyBytes, 300);
    expect(s.buffers.single.current, isTrue);
  });

  test('stats before the torrent is live has nulls', () async {
    fake.reply = {
      'state': 'initializing',
      'total_bytes': 0,
      'progress_bytes': 0,
      'uploaded_bytes': 0,
      'fetched_bytes': null,
      'finished': false,
      'download_speed': null,
      'upload_speed': null,
      'live_peers': null,
      'seen_peers': null,
      'connecting_peers': null,
      'buffers': [],
      'ready_bytes': null,
      'ram_used_bytes': 0,
      'ram_budget_bytes': 20,
    };
    final s = await client.stats('aa');
    expect(s.downloadSpeed, isNull);
    expect(s.buffers, isEmpty);
  });

  test('remove and release pass delete_files', () async {
    fake.reply = {'ok': true};
    await client.remove('aa', deleteFiles: true);
    await client.release('bb', deleteFiles: false);
    expect(fake.requests[0].method, 'DELETE');
    expect(fake.requests[0].uri.toString(), '/torrents/aa?delete_files=true');
    expect(fake.requests[1].uri.toString(), '/torrents/download/bb?delete_files=false');
  });

  test('an error reply becomes RqstreamException with the server message', () async {
    fake
      ..status = 404
      ..reply = {'error': 'torrent not found 0'};
    await expectLater(
      client.stats('0'),
      throwsA(isA<RqstreamException>()
          .having((e) => e.statusCode, 'statusCode', 404)
          .having((e) => e.message, 'message', 'torrent not found 0')),
    );
  });

  test('streamUri builds the media path', () {
    final c = RqstreamClient(port: 11470);
    expect(c.streamUri('aa', 1, filename: 'Big Buck Bunny.mp4').toString(),
        'http://127.0.0.1:11470/aa/1/Big%20Buck%20Bunny.mp4');
    c.close();
  });
}

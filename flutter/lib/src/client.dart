import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'models.dart';

/// Typed client for the server's HTTP API (docs/API.md).
///
/// Plain dart:io, no Flutter, so it also works against a server you run
/// yourself, such as the `rqstream` CLI.
class RqstreamClient {
  RqstreamClient({this.host = '127.0.0.1', this.port = 11470, HttpClient? httpClient})
      : _http = httpClient ?? HttpClient();

  final String host;
  final int port;
  final HttpClient _http;

  /// Adding a torrent waits for its metadata, which can take a minute on a
  /// rare torrent.
  static const addTimeout = Duration(seconds: 90);
  static const requestTimeout = Duration(seconds: 10);

  Uri get baseUri => Uri(scheme: 'http', host: host, port: port);

  Future<ServerHealth> health() async =>
      ServerHealth.fromJson(await _send('GET', '/'));

  /// Start streaming [magnetUri] and return where to play it.
  ///
  /// This removes every other stream, and its data, first; downloads started
  /// with [download] are kept. [fileIndex] -1 lets the server pick the main
  /// video file. [resumeFraction] (0..1) is where playback will start, so the
  /// server fetches there first.
  Future<TorrentHandle> stream(
    String magnetUri, {
    int fileIndex = -1,
    List<int>? onlyFiles,
    StreamStorage storage = StreamStorage.ram,
    double? resumeFraction,
  }) async {
    final body = {
      'magnet_uri': magnetUri,
      'file_index': fileIndex,
      'only_files': ?onlyFiles,
      'storage': storage.name,
      'resume_fraction': ?resumeFraction,
    };
    return TorrentHandle.fromJson(
      await _send('POST', '/torrents', body: body, timeout: addTimeout),
    );
  }

  /// Download [magnetUri] to disk. The torrent is protected: streams don't
  /// remove it, and it stays protected across restarts until [release].
  Future<TorrentHandle> download(
    String magnetUri, {
    int fileIndex = -1,
    List<int>? onlyFiles,
  }) async {
    final body = {
      'magnet_uri': magnetUri,
      'file_index': fileIndex,
      'only_files': ?onlyFiles,
    };
    return TorrentHandle.fromJson(
      await _send('POST', '/torrents/download', body: body, timeout: addTimeout),
    );
  }

  /// Drop a download's protection. With [deleteFiles] it is also removed,
  /// with its data; move the file out first if you want to keep it.
  Future<void> release(String infoHash, {bool deleteFiles = true}) =>
      _send('DELETE', '/torrents/download/$infoHash', query: {'delete_files': '$deleteFiles'});

  Future<List<TorrentSummary>> torrents() async {
    final j = await _send('GET', '/torrents');
    return [
      for (final t in j['torrents'] as List) TorrentSummary.fromJson(t as Map<String, dynamic>),
    ];
  }

  Future<void> remove(String infoHash, {bool deleteFiles = false}) =>
      _send('DELETE', '/torrents/$infoHash', query: {'delete_files': '$deleteFiles'});

  /// Stop every torrent, downloads included. Files are kept. Returns how many
  /// were stopped.
  Future<int> stopAll() async => (await _send('DELETE', '/torrents'))['deleted'] as int;

  Future<TorrentStats> stats(String infoHash) async =>
      TorrentStats.fromJson(await _send('GET', '/torrents/$infoHash/stats'));

  Future<List<TorrentFile>> files(String infoHash) async {
    final j = await _send('GET', '/torrents/$infoHash/files');
    return [for (final f in j['files'] as List) TorrentFile.fromJson(f as Map<String, dynamic>)];
  }

  /// URL of a file in a torrent. [filename] is only for players that want an
  /// extension in the URL.
  Uri streamUri(String infoHash, int fileIndex, {String? filename}) => baseUri.replace(
        pathSegments: [infoHash, '$fileIndex', ?filename],
      );

  /// Have the server fetch [url] with [headers], decode it and serve it back
  /// as WAV. [hint] is the container extension, if the URL doesn't show it.
  Future<AudioProxySession> audioProxy(
    String url, {
    Map<String, String> headers = const {},
    String? hint,
  }) async =>
      AudioProxySession.fromJson(
        await _send('POST', '/audio-proxy', body: {'url': url, 'headers': headers, 'hint': ?hint}),
      );

  void close({bool force = false}) => _http.close(force: force);

  Future<Map<String, dynamic>> _send(
    String method,
    String path, {
    Map<String, Object?>? body,
    Map<String, String>? query,
    Duration timeout = requestTimeout,
  }) async {
    final uri = baseUri.replace(path: path, queryParameters: query);
    try {
      final request = await _http.openUrl(method, uri).timeout(requestTimeout);
      if (body != null) {
        request.headers.contentType = ContentType.json;
        request.write(jsonEncode(body));
      }
      final response = await request.close().timeout(timeout);
      final text = await response.transform(utf8.decoder).join().timeout(timeout);
      final Object? decoded = text.isEmpty ? null : jsonDecode(text);
      if (response.statusCode >= 400) {
        final message = decoded is Map && decoded['error'] is String
            ? decoded['error'] as String
            : text;
        throw RqstreamException(message, statusCode: response.statusCode);
      }
      return decoded is Map<String, dynamic> ? decoded : const {};
    } on TimeoutException {
      throw RqstreamException('$method $path timed out');
    } on SocketException catch (e) {
      throw RqstreamException('$method $path: ${e.message}');
    } on FormatException catch (e) {
      throw RqstreamException('$method $path: bad JSON (${e.message})');
    }
  }
}

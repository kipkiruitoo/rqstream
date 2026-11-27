/// Replies from the server's HTTP API. See docs/API.md for what each field
/// means.
library;

class RqstreamException implements Exception {
  RqstreamException(this.message, {this.statusCode});

  final String message;

  /// HTTP status, when the server answered.
  final int? statusCode;

  @override
  String toString() => statusCode == null
      ? 'RqstreamException: $message'
      : 'RqstreamException($statusCode): $message';
}

class ServerHealth {
  ServerHealth({required this.status, required this.port, required this.version});

  factory ServerHealth.fromJson(Map<String, dynamic> j) => ServerHealth(
        status: j['status'] as String,
        port: j['port'] as int,
        version: j['version'] as String,
      );

  final String status;
  final int port;
  final String version;
}

/// A torrent the server has added, and where to play it.
class TorrentHandle {
  TorrentHandle({
    required this.infoHash,
    required this.torrentId,
    required this.streamUrl,
    this.fileIndex,
  });

  factory TorrentHandle.fromJson(Map<String, dynamic> j) => TorrentHandle(
        infoHash: j['info_hash'] as String,
        torrentId: j['torrent_id'] as int,
        streamUrl: Uri.parse(j['stream_url'] as String),
        fileIndex: j['file_index'] as int?,
      );

  final String infoHash;
  final int torrentId;
  final Uri streamUrl;

  /// The file being streamed, once the server has chosen it. Only streams
  /// report it.
  final int? fileIndex;
}

class TorrentSummary {
  TorrentSummary({required this.id, required this.infoHash});

  factory TorrentSummary.fromJson(Map<String, dynamic> j) =>
      TorrentSummary(id: j['id'] as int, infoHash: j['info_hash'] as String);

  final int id;
  final String infoHash;
}

/// One open player connection to a file.
class StreamBuffer {
  StreamBuffer({
    required this.streamId,
    required this.fileId,
    required this.position,
    required this.contiguousBytesAhead,
    required this.current,
  });

  factory StreamBuffer.fromJson(Map<String, dynamic> j) => StreamBuffer(
        streamId: j['stream_id'] as int,
        fileId: j['file_id'] as int,
        position: j['position'] as int,
        contiguousBytesAhead: j['contiguous_bytes_ahead'] as int,
        current: j['current'] as bool,
      );

  final int streamId;
  final int fileId;

  /// Read position within the file.
  final int position;

  /// Bytes after [position] that are downloaded without a gap.
  final int contiguousBytesAhead;

  /// Whether this is the connection read most recently.
  final bool current;
}

class TorrentStats {
  TorrentStats({
    required this.state,
    required this.totalBytes,
    required this.progressBytes,
    required this.uploadedBytes,
    required this.finished,
    required this.buffers,
    required this.ramUsedBytes,
    required this.ramBudgetBytes,
    this.fetchedBytes,
    this.downloadSpeed,
    this.uploadSpeed,
    this.livePeers,
    this.seenPeers,
    this.connectingPeers,
    this.readyBytes,
  });

  factory TorrentStats.fromJson(Map<String, dynamic> j) => TorrentStats(
        state: j['state'] as String,
        totalBytes: j['total_bytes'] as int,
        progressBytes: j['progress_bytes'] as int,
        uploadedBytes: j['uploaded_bytes'] as int,
        finished: j['finished'] as bool,
        buffers: [
          for (final b in (j['buffers'] as List? ?? const []))
            StreamBuffer.fromJson(b as Map<String, dynamic>),
        ],
        ramUsedBytes: j['ram_used_bytes'] as int,
        ramBudgetBytes: j['ram_budget_bytes'] as int,
        fetchedBytes: j['fetched_bytes'] as int?,
        downloadSpeed: j['download_speed'] as int?,
        uploadSpeed: j['upload_speed'] as int?,
        livePeers: j['live_peers'] as int?,
        seenPeers: j['seen_peers'] as int?,
        connectingPeers: j['connecting_peers'] as int?,
        readyBytes: j['ready_bytes'] as int?,
      );

  /// `initializing`, `live`, `paused` or `error`.
  final String state;
  final int totalBytes;

  /// Bytes held now. Falls for a RAM stream as watched pieces are dropped.
  final int progressBytes;
  final int uploadedBytes;
  final bool finished;
  final List<StreamBuffer> buffers;
  final int ramUsedBytes;
  final int ramBudgetBytes;

  // The rest are null until the torrent is live.

  /// Bytes fetched from peers this run. Only grows.
  final int? fetchedBytes;

  /// Bytes per second.
  final int? downloadSpeed;

  /// Bytes per second.
  final int? uploadSpeed;
  final int? livePeers;
  final int? seenPeers;
  final int? connectingPeers;

  /// Bytes ready where the player is reading: the buffer bar. Null before the
  /// player reads.
  final int? readyBytes;
}

class TorrentFile {
  TorrentFile({
    required this.index,
    required this.name,
    required this.length,
    required this.included,
    required this.absolutePath,
  });

  factory TorrentFile.fromJson(Map<String, dynamic> j) => TorrentFile(
        index: j['index'] as int,
        name: j['name'] as String,
        length: j['length'] as int,
        included: j['included'] as bool,
        absolutePath: j['absolute_path'] as String,
      );

  final int index;
  final String name;
  final int length;

  /// Whether the file is being downloaded.
  final bool included;

  /// Where the file is, or will be, on disk.
  final String absolutePath;
}

class AudioProxySession {
  AudioProxySession({required this.sessionId, required this.proxyUrl});

  factory AudioProxySession.fromJson(Map<String, dynamic> j) => AudioProxySession(
        sessionId: j['session_id'] as String,
        proxyUrl: Uri.parse(j['proxy_url'] as String),
      );

  final String sessionId;

  /// Serves the decoded audio as WAV.
  final Uri proxyUrl;
}

/// Where a stream's pieces are kept.
enum StreamStorage { ram, disk }

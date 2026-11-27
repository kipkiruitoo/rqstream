/// Stream torrents over local HTTP.
///
/// ```dart
/// final client = await RqstreamServer.start();
/// final stream = await client.stream(magnet, fileIndex: -1);
/// player.open(stream.streamUrl);
/// ```
library;

export 'src/client.dart';
export 'src/models.dart';
export 'src/server.dart';

import 'dart:async';
import 'dart:io';

import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:rqstream/rqstream.dart';

/// Big Buck Bunny, © Blender Foundation, CC BY 3.0.
const _sample = 'magnet:?xt=urn:btih:dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c'
    '&dn=Big+Buck+Bunny'
    '&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce'
    '&tr=udp%3A%2F%2Fexplodie.org%3A6969%2Fannounce';

/// Not the default 11470, so the example runs next to another app that
/// embeds the server.
const _port = 11480;

const _player = MethodChannel('rqstream_example/player');

void main() => runApp(const MaterialApp(home: ExamplePage()));

class ExamplePage extends StatefulWidget {
  const ExamplePage({super.key});

  @override
  State<ExamplePage> createState() => _ExamplePageState();
}

class _ExamplePageState extends State<ExamplePage> {
  final _magnet = TextEditingController(text: _sample);
  RqstreamClient? _client;
  TorrentHandle? _stream;
  TorrentStats? _stats;
  String? _error;
  bool _busy = false;
  Timer? _poll;

  @override
  void initState() {
    super.initState();
    RqstreamServer.start(port: _port).then(
      (c) => setState(() => _client = c),
      onError: (Object e) => setState(() => _error = '$e'),
    );
  }

  @override
  void dispose() {
    _poll?.cancel();
    _client?.close();
    RqstreamServer.stop();
    super.dispose();
  }

  Future<void> _play() async {
    final client = _client;
    if (client == null) return;
    setState(() {
      _busy = true;
      _error = null;
      _stats = null;
    });
    _poll?.cancel();
    try {
      final stream = await client.stream(_magnet.text.trim());
      setState(() => _stream = stream);
      _poll = Timer.periodic(const Duration(seconds: 1), (_) async {
        try {
          final stats = await client.stats(stream.infoHash);
          if (mounted) setState(() => _stats = stats);
        } on RqstreamException {
          // The torrent was replaced or removed.
        }
      });
    } on RqstreamException catch (e) {
      setState(() => _error = e.message);
    } finally {
      if (mounted) setState(() => _busy = false);
    }
  }

  /// Hand the stream to whatever video player is installed.
  Future<void> _openExternally() async {
    final url = _stream!.streamUrl.toString();
    bool opened;
    try {
      if (Platform.isAndroid) {
        opened = await _player.invokeMethod<bool>('open', {'url': url}) ?? false;
      } else {
        opened = (await Process.run('open', [url])).exitCode == 0;
      }
    } catch (_) {
      opened = false;
    }
    if (!opened && mounted) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('No app found that plays video. Install VLC or MX Player.')),
      );
    }
  }

  @override
  Widget build(BuildContext context) {
    final s = _stats;
    return Scaffold(
      appBar: AppBar(title: const Text('rqstream')),
      body: ListView(
        padding: const EdgeInsets.all(16),
        children: [
          Text(_client == null ? 'Starting server…' : 'Server on ${_client!.baseUri}'),
          const SizedBox(height: 12),
          TextField(
            controller: _magnet,
            decoration: const InputDecoration(labelText: 'Magnet link'),
            maxLines: 3,
            minLines: 1,
          ),
          const SizedBox(height: 12),
          FilledButton(
            onPressed: _client == null || _busy ? null : _play,
            child: Text(_busy ? 'Fetching metadata…' : 'Stream'),
          ),
          if (_error != null) ...[
            const SizedBox(height: 12),
            Text(_error!, style: TextStyle(color: Theme.of(context).colorScheme.error)),
          ],
          if (_stream != null) ...[
            const SizedBox(height: 24),
            const Text('Open this in a player:'),
            SelectableText('${_stream!.streamUrl}'),
            const SizedBox(height: 8),
            OutlinedButton.icon(
              onPressed: _openExternally,
              icon: const Icon(Icons.open_in_new),
              label: const Text('Open in external player'),
            ),
          ],
          if (s != null) ...[
            const SizedBox(height: 24),
            Text('State: ${s.state}'),
            Text('Peers: ${s.livePeers ?? 0} connected, ${s.seenPeers ?? 0} seen'),
            Text('Download: ${_mib(s.downloadSpeed ?? 0)}/s'),
            Text('Fetched: ${_mib(s.fetchedBytes ?? 0)} of ${_mib(s.totalBytes)}'),
            Text('Ready ahead of the player: ${s.readyBytes == null ? '–' : _mib(s.readyBytes!)}'),
          ],
        ],
      ),
    );
  }

  static String _mib(int bytes) => '${(bytes / (1024 * 1024)).toStringAsFixed(1)} MiB';
}

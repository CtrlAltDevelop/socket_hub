import 'dart:convert';

import 'package:material_ui/material_ui.dart';
import 'package:socket_hub/socket_hub.dart';
import 'package:socket_hub/socket_hub_testing.dart';

void main() => runApp(const DemoApp());

const List<String> _symbols = <String>['BTCUSDT', 'ETHUSDT', 'SOLUSDT'];

typedef Payload = Map<String, Object?>;

class DemoApp extends StatelessWidget {
  const DemoApp({super.key});

  @override
  Widget build(BuildContext context) => MaterialApp(
    title: 'socket_hub',
    theme: ThemeData(colorSchemeSeed: Colors.indigo, useMaterial3: true),
    home: const DemoPage(),
  );
}

class DemoPage extends StatefulWidget {
  const DemoPage({super.key});

  @override
  State<DemoPage> createState() => _DemoPageState();
}

class _DemoPageState extends State<DemoPage> {
  late final MockSocketServer _server = MockSocketServer(
    tick: const Duration(milliseconds: 400),
    build: (SubscriptionKey key, int tick) => <String, Object?>{
      'last': 100 + (key.args['symbol']!.length * 10) + (tick % 17) * 1.5,
    },
  );

  late final SocketChannelHub<Payload> _hub = SocketChannelHub<Payload>(
    transport: _server.open,
    codec: JsonSocketCodec<Payload>(
      parsers: <String, JsonPayloadParser<Payload>>{
        'ticker': (Object? data) => (data! as Map).cast<String, Object?>(),
      },
    ),
    retainLatest: true,
    reconnectPolicy: const ReconnectPolicy(
      initialDelay: Duration(seconds: 1),
      jitter: 0,
    ),
  );

  final Set<String> _subscribed = <String>{};

  SubscriptionKey _key(String symbol) =>
      SubscriptionKey('ticker', <String, String>{'symbol': symbol});

  @override
  void dispose() {
    _hub.dispose();
    _server.dispose();
    super.dispose();
  }

  void _toggle(String symbol, bool on) =>
      setState(() => on ? _subscribed.add(symbol) : _subscribed.remove(symbol));

  @override
  Widget build(BuildContext context) => Scaffold(
    appBar: AppBar(title: const Text('socket_hub')),
    body: ListView(
      padding: const EdgeInsets.all(16),
      children: <Widget>[
        Row(
          children: <Widget>[
            StreamBuilder<SocketConnectionState>(
              stream: _hub.watchConnectionState(),
              builder: (_, AsyncSnapshot<SocketConnectionState> s) =>
                  Chip(label: Text('state: ${s.data?.name ?? '…'}')),
            ),
            const SizedBox(width: 12),
            FilledButton.tonal(
              onPressed: () => _server.transport?.closeByPeer(),
              child: const Text('Drop the socket'),
            ),
          ],
        ),
        const SizedBox(height: 8),
        const Text(
          'One mock socket. Switching a symbol on subscribes it; off '
          'unsubscribes it. Drop the socket and every live subscription '
          'resumes on its own.',
        ),
        const SizedBox(height: 8),
        for (final String symbol in _symbols)
          _Ticker(
            symbol: symbol,
            on: _subscribed.contains(symbol),
            hub: _hub,
            subscription: _key(symbol),
            onChanged: (bool on) => _toggle(symbol, on),
          ),
        const SizedBox(height: 8),
        StreamBuilder<SocketConnectionState>(
          stream: _hub.watchConnectionState(),
          builder: (_, _) => Text(
            'on the wire: ${_hub.wireSubscriptions.length} · '
            'frames sent: ${_server.transport?.sent.length ?? 0}'
            '${_lastFrame()}',
          ),
        ),
      ],
    ),
  );

  String _lastFrame() {
    final List<Object>? sent = _server.transport?.sent;
    if (sent == null || sent.isEmpty) return '';
    final Object last = sent.last;
    return '\nlast frame: ${last is String ? last : jsonEncode(last)}';
  }
}

class _Ticker extends StatelessWidget {
  const _Ticker({
    required this.symbol,
    required this.subscription,
    required this.on,
    required this.hub,
    required this.onChanged,
  });

  final String symbol;
  final SubscriptionKey subscription;
  final bool on;
  final SocketChannelHub<Payload> hub;
  final ValueChanged<bool> onChanged;

  @override
  Widget build(BuildContext context) => Card(
    child: SwitchListTile(
      title: Text(symbol),
      value: on,
      onChanged: onChanged,
      subtitle: !on
          ? const Text('not subscribed')
          : StreamBuilder<Payload>(
              stream: hub.stream(subscription),
              builder: (_, AsyncSnapshot<Payload> s) =>
                  Text('last: ${s.data?['last'] ?? 'waiting…'}'),
            ),
    ),
  );
}

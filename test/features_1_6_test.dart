import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:socket_hub/socket_hub.dart';
import 'package:socket_hub/socket_hub_gzip.dart';
import 'package:socket_hub/socket_hub_testing.dart';
import 'package:test/test.dart';

typedef Hub = SocketChannelHub<Object?>;

JsonSocketCodec<Object?> codec({
  Map<String, Object?>? Function(Map<String, Object?>)? pingReply,
  Map<String, Object?>? heartbeat,
}) =>
    JsonSocketCodec<Object?>(
      parsers: <String, JsonPayloadParser<Object?>>{'ticker': (Object? d) => d},
      pingReply: pingReply,
      heartbeatFrame: heartbeat,
    );

SubscriptionKey ticker(String symbol) =>
    SubscriptionKey('ticker', <String, String>{'symbol': symbol});

String tick(int n) => '{"channel":"ticker","symbol":"BTC","data":$n}';

Future<void> wait([int ms = 5]) =>
    Future<void>.delayed(Duration(milliseconds: ms));

List<String> ops(FakeTransport transport) => <String>[
      for (final Object frame in transport.sent)
        (jsonDecode(frame as String) as Map<String, Object?>)['op']! as String,
    ];

/// A socket that never opens and never finishes closing.
class StuckTransport implements SocketTransport {
  @override
  Stream<dynamic> get incoming => const Stream<dynamic>.empty();

  @override
  Future<void> get ready => Completer<void>().future;

  @override
  void send(Object data) {}

  @override
  Future<void> close() => Completer<void>().future;
}

void main() {
  late FakeTransport transport;
  setUp(() => transport = FakeTransport());

  Hub hubWith({
    Duration? linger,
    int? maxKeys,
    bool routeErrors = false,
    JsonSocketCodec<Object?>? wire,
    Duration? heartbeat,
  }) {
    final Hub hub = Hub(
      transport: () => transport,
      codec: wire ?? codec(),
      unsubscribeLinger: linger,
      maxKeysPerFrame: maxKeys,
      routeServerErrors: routeErrors,
      heartbeatInterval: heartbeat,
    );
    addTearDown(hub.dispose);
    return hub;
  }

  test('connectTimeout fails a socket that never opens', () async {
    final List<Object?> errors = <Object?>[];
    final Hub hub = Hub(
      transport: StuckTransport.new,
      codec: codec(),
      connectTimeout: const Duration(milliseconds: 10),
      reconnectPolicy: const ReconnectPolicy.none(),
      onEvent: errors.add,
      log: (String m, {Object? error, StackTrace? stackTrace}) =>
          errors.add(error),
    );

    await hub.connect().timeout(const Duration(seconds: 1));

    expect(errors, contains(isA<TimeoutException>()));
    expect(hub.connectionState, SocketConnectionState.closed);
  });

  test('maxKeysPerFrame splits both subscribe and unsubscribe', () async {
    final Hub hub = hubWith(maxKeys: 2);
    final SubscriptionLease lease = hub.subscribeAll(<SubscriptionKey>[
      ticker('A'),
      ticker('B'),
      ticker('C'),
    ]);
    await wait();
    expect(ops(transport), <String>['subscribe', 'subscribe']);
    expect(hub.wireSubscriptions, hasLength(3));

    transport.sent.clear();
    lease.close();
    await wait();
    expect(ops(transport), <String>['unsubscribe', 'unsubscribe']);
    expect(hub.wireSubscriptions, isEmpty);
  });

  test('a caller returning within the linger sends nothing', () async {
    final Hub hub = hubWith(linger: const Duration(milliseconds: 30));
    final SubscriptionLease first = hub.subscribe(ticker('BTC'));
    await wait();
    transport.sent.clear();

    first.close();
    await wait();
    final SubscriptionLease second = hub.subscribe(ticker('BTC'));
    await wait(50);
    expect(transport.sent, isEmpty);

    second.close();
    await wait();
    expect(transport.sent, isEmpty, reason: 'still lingering');
    await wait(50);
    expect(ops(transport), <String>['unsubscribe']);
  });

  test('throttle delivers the first then only the newest', () async {
    final Hub hub = hubWith();
    final List<Object?> seen = <Object?>[];
    final StreamSubscription<Object?> sub = hub
        .stream(ticker('BTC'), throttle: const Duration(milliseconds: 30))
        .listen(seen.add);
    await wait();

    <int>[1, 2, 3].map(tick).forEach(transport.emit);
    await wait();
    expect(seen, <int>[1]);

    await wait(60);
    expect(seen, <int>[1, 3]);
    await sub.cancel();
  });

  test('refresh resubscribes a live key only', () async {
    final Hub hub = hubWith();
    expect(hub.refresh(ticker('BTC')), isFalse);
    hub.subscribe(ticker('BTC'));
    await wait();
    transport.sent.clear();

    expect(hub.refresh(ticker('BTC')), isTrue);
    expect(ops(transport), <String>['unsubscribe', 'subscribe']);
    expect(hub.refCount(ticker('BTC')), 1);
  });

  for (final String frame in <String>[
    '{"op":"subscribe","error":"nope",'
        '"args":[{"channel":"ticker","symbol":"BTC"}]}',
    '{"op":"subscribe","error":"nope","channel":"ticker","symbol":"BTC"}',
  ]) {
    test('a server error reaches the key stream: $frame', () async {
      final Hub hub = hubWith(routeErrors: true);
      final List<Object> errors = <Object>[];
      hub.stream(ticker('BTC')).listen((_) {}, onError: errors.add);
      await wait();

      transport.emit(frame);
      await wait();

      final SocketServerException error =
          errors.single as SocketServerException;
      expect(error.key, ticker('BTC'));
      expect(error.error, 'nope');
    });
  }

  test('server errors stay off streams by default', () async {
    final Hub hub = hubWith();
    final List<Object> errors = <Object>[];
    hub.stream(ticker('BTC')).listen((_) {}, onError: errors.add);
    await wait();
    transport.emit(
      '{"op":"subscribe","error":"nope","channel":"ticker","symbol":"BTC"}',
    );
    await wait();
    expect(errors, isEmpty);
  });

  test('heartbeat latency is measured from the pong', () async {
    final Hub hub = hubWith(
      wire: codec(heartbeat: <String, Object?>{'op': 'ping'}),
      heartbeat: const Duration(milliseconds: 10),
    );
    await hub.connect();
    expect(hub.metrics.heartbeatLatency, isNull);
    await wait(25);
    transport.emit('{"op":"pong"}');
    await wait();
    expect(hub.metrics.heartbeatLatency, greaterThan(Duration.zero));
  });

  test('pingReply answers a server ping, with or without an op', () async {
    final Hub hub = hubWith(
      wire: codec(
        pingReply: (Map<String, Object?> f) =>
            f.containsKey('ping') ? <String, Object?>{'pong': f['ping']} : null,
      ),
    );
    await hub.connect();
    transport.emit('{"ping":7}');
    await wait();
    expect(transport.sent, <Object>['{"pong":7}']);
  });

  test('GzipTransport inflates gzip frames and passes others', () async {
    final GzipTransport zipped = GzipTransport(transport);
    final Future<List<dynamic>> frames = zipped.incoming.take(3).toList();
    transport
      ..emit(gzip.encode(utf8.encode(tick(1))))
      ..emit('plain')
      ..emit(<int>[1, 2]);
    expect(await frames, <Object>[
      tick(1),
      'plain',
      <int>[1, 2],
    ]);
  });

  test('GzipTransport rejects a frame that inflates too far', () async {
    final GzipTransport zipped = GzipTransport(transport, maxDecodedBytes: 100);
    final Future<dynamic> first = zipped.incoming.first;
    transport.emit(gzip.encode(List<int>.filled(10000, 0)));
    await expectLater(first, throwsA(isA<SocketFrameTooLargeException>()));
  });

  test('the close code and reason reach SocketClosedException', () async {
    final List<Object?> errors = <Object?>[];
    final Hub hub = Hub(
      transport: () => transport,
      codec: codec(),
      reconnectPolicy: const ReconnectPolicy.none(),
      onEvent: (SocketHubEvent e) => errors.add(e.error),
    );
    await hub.connect();
    await transport.closeByPeer(code: 4001, reason: 'token expired');
    await wait();

    final SocketClosedException closed =
        errors.whereType<SocketClosedException>().first;
    expect(closed.code, 4001);
    expect(closed.reason, 'token expired');
    expect('$closed', contains('(code 4001): token expired'));
  });
}

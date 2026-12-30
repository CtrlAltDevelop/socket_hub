import 'dart:async';
import 'dart:convert';

import 'package:socket_hub/socket_hub.dart';
import 'package:socket_hub/socket_hub_testing.dart';
import 'package:test/test.dart';

typedef Hub = SocketChannelHub<Object?>;

JsonSocketCodec<Object?> codec({Map<String, Object?>? heartbeat}) =>
    JsonSocketCodec<Object?>(
      parsers: <String, JsonPayloadParser<Object?>>{'ticker': (Object? d) => d},
      heartbeatFrame: heartbeat,
    );

SubscriptionKey ticker(String symbol) =>
    SubscriptionKey('ticker', <String, String>{'symbol': symbol});

String tick(int n, [String symbol = 'BTC']) =>
    '{"channel":"ticker","symbol":"$symbol","data":$n}';

Future<void> wait([int ms = 5]) =>
    Future<void>.delayed(Duration(milliseconds: ms));

const ReconnectPolicy fast = ReconnectPolicy(
  initialDelay: Duration(milliseconds: 1),
  jitter: 0,
);

/// Never answers its login until told to.
class LoginCodec extends JsonSocketCodec<Object?> {
  LoginCodec() : super(parsers: <String, JsonPayloadParser<Object?>>{});

  @override
  Future<void> handshake(SocketHandshake socket) async {
    await socket.expect('login', timeout: const Duration(milliseconds: 50));
  }
}

/// A socket whose close takes forever, as a dead one's can.
class SlowClose extends FakeTransport {
  @override
  Future<void> close() {
    super.close();
    return Completer<void>().future;
  }
}

void main() {
  late List<FakeTransport> opened;
  setUp(() => opened = <FakeTransport>[]);

  FakeTransport open() {
    final FakeTransport t = FakeTransport();
    opened.add(t);
    return t;
  }

  Hub hubWith({
    bool retain = false,
    bool queue = false,
    Duration? age,
    Duration? unused,
    bool Function(Object)? reconnectWhen,
    SocketFrameTap? tap,
    Map<String, Object?>? heartbeat,
    SocketTransportFactory? transport,
    ReconnectPolicy policy = fast,
  }) {
    final Hub hub = Hub(
      transport: transport ?? open,
      codec: codec(heartbeat: heartbeat),
      retainLatest: retain,
      queueOutgoing: queue,
      maxConnectionAge: age,
      disconnectWhenUnused: unused,
      reconnectWhen: reconnectWhen,
      frameTap: tap,
      reconnectPolicy: policy,
    );
    addTearDown(hub.dispose);
    return hub;
  }

  group('bugs', () {
    test('a drop mid-handshake still reconnects', () async {
      final Hub hub = Hub(
        transport: open,
        codec: LoginCodec(),
        reconnectPolicy: fast,
      );
      addTearDown(hub.dispose);
      unawaited(hub.connect());
      await wait();
      await opened.first.closeByPeer();
      await wait(20);
      expect(opened, hasLength(greaterThan(1)));
      opened.last.emit('{"op":"login"}');
      await wait();
      expect(hub.connectionState, SocketConnectionState.ready);
    });

    test('a slow close neither delays the retry nor loses a send', () async {
      int made = 0;
      final List<FakeTransport> all = <FakeTransport>[];
      final Hub hub = hubWith(
        queue: true,
        policy: const ReconnectPolicy(
          initialDelay: Duration(milliseconds: 20),
          jitter: 0,
        ),
        transport: () {
          final FakeTransport t = made++ == 0 ? SlowClose() : FakeTransport();
          all.add(t);
          return t;
        },
      );
      await hub.connect();
      all.first.emitError(StateError('dead'));
      await wait(1);
      expect(hub.connectionState, SocketConnectionState.reconnecting);
      expect(hub.send('order'), isTrue);
      await wait(60);
      expect(all.last.sent, contains('order'));
    });

    test('listening after dispose gets done', () async {
      final Hub hub = hubWith();
      final Stream<Object?> stream = hub.stream(ticker('BTC'));
      await hub.dispose();
      await expectLater(stream, emitsDone);
    });

    test('watchConnectionState misses no change', () async {
      final Hub hub = hubWith();
      final List<SocketConnectionState> seen = <SocketConnectionState>[];
      hub.watchConnectionState().listen(seen.add);
      await hub.connect();
      await wait();
      expect(seen, <SocketConnectionState>[
        SocketConnectionState.idle,
        SocketConnectionState.connecting,
        SocketConnectionState.ready,
      ]);
    });

    test('disconnecting from the connected hook leaves no timers', () async {
      int beats = 0;
      late final Hub hub;
      bool once = true;
      hub = Hub(
        transport: open,
        codec: codec(heartbeat: <String, Object?>{'op': 'ping'}),
        heartbeatInterval: const Duration(milliseconds: 10),
        frameTap: (SocketFrameDirection d, Object? f) => beats++,
        onEvent: (SocketHubEvent e) {
          if (e.type == SocketHubEventType.connected && once) {
            once = false;
            unawaited(hub.disconnect());
          }
        },
      );
      addTearDown(hub.dispose);
      await hub.connect();
      await hub.connect();
      await wait(55);
      // A leaked first timer would double the count.
      expect(beats, lessThanOrEqualTo(6));
    });

    test('disconnecting from reconnectScheduled cancels the retry', () async {
      late final Hub hub;
      hub = Hub(
        transport: open,
        codec: codec(),
        reconnectPolicy: fast,
        onEvent: (SocketHubEvent e) {
          if (e.type == SocketHubEventType.reconnectScheduled) {
            unawaited(hub.disconnect());
          }
        },
      );
      addTearDown(hub.dispose);
      await hub.connect();
      await opened.single.closeByPeer();
      await wait(20);
      expect(opened, hasLength(1));
      expect(hub.connectionState, SocketConnectionState.idle);
    });

    test('the mock does not ack an old socket on a new one', () async {
      final MockSocketServer server = MockSocketServer(
        tick: const Duration(days: 1),
        build: (_, int t) => t,
      );
      addTearDown(server.dispose);
      server.open().send('{"op":"subscribe","args":[]}');
      final List<dynamic> received = <dynamic>[];
      server.open().incoming.listen(received.add);
      await wait();
      expect(received, isEmpty);
    });

    test('a bar in a value does not collide, and round-trips', () {
      final SubscriptionKey a = SubscriptionKey('c', {'a': 'x|b=y'});
      final SubscriptionKey b = SubscriptionKey('c', {'a': 'x', 'b': 'y'});
      expect(a, isNot(b));
      for (final String value in <String>['x|b=y', '|', 'x||', '|y']) {
        final SubscriptionKey key =
            SubscriptionKey('c', {'a': value, 'b': value});
        expect(SubscriptionKey.parse(key.id).args, key.args);
      }
      expect(() => a.args['z'] = 'q', throwsUnsupportedError);
    });
  });

  group('features', () {
    test('first takes one payload and releases', () async {
      final Hub hub = hubWith();
      final Future<Object?> value = hub.first(ticker('BTC'));
      await wait();
      opened.single.emit(tick(1));
      expect(await value, 1);
      expect(hub.refCount(ticker('BTC')), 0);
      await expectLater(
        hub.first(ticker('BTC'), timeout: const Duration(milliseconds: 5)),
        throwsA(isA<TimeoutException>()),
      );
      expect(hub.refCount(ticker('BTC')), 0);
      final Future<Object?> closed = hub.first(ticker('BTC'));
      unawaited(hub.dispose());
      await expectLater(closed, throwsStateError);
    });

    test('streamAll tags payloads and sends one frame', () async {
      final Hub hub = hubWith();
      final List<(String?, Object?)> seen = <(String?, Object?)>[];
      final StreamSubscription<void> sub = hub.streamAll(
        <SubscriptionKey>[ticker('BTC'), ticker('ETH'), ticker('BTC')],
      ).listen((e) => seen.add((e.key.args['symbol'], e.value)));
      await wait();
      expect(opened.single.takeSent(), hasLength(1));
      opened.single
        ..emit(tick(1))
        ..emit(tick(2, 'ETH'));
      await wait();
      expect(seen, <(String, int)>[('BTC', 1), ('ETH', 2)]);
      await sub.cancel();
      expect(hub.activeSubscriptions, isEmpty);
      await expectLater(hub.streamAll(<SubscriptionKey>[]), emitsDone);
    });

    test('a group sends only the difference', () async {
      final Hub hub = hubWith();
      final SubscriptionGroup group =
          hub.group(<SubscriptionKey>[ticker('A'), ticker('B')]);
      await wait();
      opened.single.takeSent();
      group.replace(<SubscriptionKey>[ticker('B'), ticker('C')]);
      await wait();
      final List<Object> sent = opened.single.takeSent();
      expect(sent, hasLength(2));
      expect(sent.join(), isNot(contains('"symbol":"B"')));
      expect(group.keys, <SubscriptionKey>{ticker('B'), ticker('C')});
      group
        ..close()
        ..close();
      expect(hub.activeSubscriptions, isEmpty);
      expect(() => group.add(<SubscriptionKey>[ticker('A')]), throwsStateError);
    });

    test('reconnectNow replaces the socket and resubscribes', () async {
      final Hub hub = hubWith();
      hub.stream(ticker('BTC')).listen((_) {});
      await wait();
      await hub.reconnectNow();
      await wait();
      expect(opened, hasLength(2));
      expect(opened.first.isClosed, isTrue);
      expect(opened.last.sent.single, contains('subscribe'));
      expect(hub.metrics.reconnects, 1);
      expect(hub.metrics.failures, 0);
    });

    test('reconnectNow skips a long backoff', () async {
      final Hub hub = hubWith(
        policy: const ReconnectPolicy(initialDelay: Duration(hours: 1)),
      );
      await hub.connect();
      await opened.single.closeByPeer();
      await wait();
      await hub.reconnectNow();
      expect(hub.connectionState, SocketConnectionState.ready);
    });

    test('maxConnectionAge recycles the socket', () async {
      final Hub hub = hubWith(age: const Duration(milliseconds: 30));
      await hub.connect();
      await wait(45);
      expect(opened.length, 2);
      expect(hub.connectionState, SocketConnectionState.ready);
    });

    test('disconnectWhenUnused closes, and a new listener reopens', () async {
      final Hub hub = hubWith(unused: const Duration(milliseconds: 20));
      final StreamSubscription<Object?> sub =
          hub.stream(ticker('BTC')).listen((_) {});
      await wait();
      await sub.cancel();
      expect(hub.connectionState, SocketConnectionState.ready);
      await wait(40);
      expect(hub.connectionState, SocketConnectionState.idle);
      hub.stream(ticker('BTC')).listen((_) {});
      await wait();
      expect(hub.connectionState, SocketConnectionState.ready);
    });

    test('disconnecting inside reconnectWhen is honoured', () async {
      for (final bool retry in <bool>[true, false]) {
        opened.clear();
        late final Hub hub;
        hub = hubWith(
          reconnectWhen: (_) {
            unawaited(hub.disconnect());
            return retry;
          },
        );
        await hub.connect();
        await opened.single.closeByPeer();
        await wait(20);
        expect(opened, hasLength(1));
        expect(hub.connectionState, SocketConnectionState.idle);
      }
    });

    test('streamAll listened to after dispose gets done', () async {
      final Hub hub = hubWith();
      final Stream<Object?> all =
          hub.streamAll(<SubscriptionKey>[ticker('BTC')]);
      await hub.dispose();
      await expectLater(all, emitsDone);
    });

    test('connect restarts the unused countdown', () async {
      final Hub hub = hubWith(unused: const Duration(milliseconds: 100));
      hub.subscribe(ticker('BTC')).close();
      await wait(60);
      await hub.connect();
      await wait(70);
      expect(hub.connectionState, SocketConnectionState.ready);
      await wait(80);
      expect(hub.connectionState, SocketConnectionState.idle);
    });

    test('measureLatency is not held by the send limit', () async {
      final Hub hub = Hub(
        transport: open,
        codec: codec(heartbeat: <String, Object?>{'op': 'ping'}),
        maxSendsPerWindow: 1,
        sendWindow: const Duration(hours: 1),
      );
      addTearDown(hub.dispose);
      await hub.connect();
      hub.send('a');
      final Future<Duration> latency = hub.measureLatency(
        timeout: const Duration(milliseconds: 200),
      );
      expect(hub.deferredFrameCount, 0);
      opened.single.emit('{"op":"pong"}');
      await latency;
    });

    test('reconnectWhen false gives up and closes streams', () async {
      final Hub hub = hubWith(
        reconnectWhen: (Object e) =>
            !(e is SocketClosedException && e.code == 1008),
      );
      final Future<void> ended = expectLater(
        hub.stream(ticker('BTC')),
        emitsInOrder(<Object>[
          emitsError(isA<SocketClosedException>()),
          emitsDone,
        ]),
      );
      await wait();
      await opened.single.closeByPeer(code: 1008);
      await ended;
      expect(hub.connectionState, SocketConnectionState.closed);
      expect(opened, hasLength(1));
    });

    test('a throwing reconnectWhen still reconnects', () async {
      final Hub hub = hubWith(reconnectWhen: (_) => throw StateError('x'));
      await hub.connect();
      await opened.single.closeByPeer();
      await wait(20);
      expect(hub.connectionState, SocketConnectionState.ready);
    });

    test('inject delivers and retains, only for held keys', () async {
      final Hub hub = hubWith(retain: true);
      expect(hub.inject(ticker('BTC'), 1), isFalse);
      final List<Object?> seen = <Object?>[];
      hub.stream(ticker('BTC')).listen(seen.add);
      await wait();
      expect(hub.inject(ticker('BTC'), 7), isTrue);
      await wait();
      expect(seen, <Object?>[7]);
      expect(hub.latest(ticker('BTC')), 7);
    });

    test('frameTap, ignoredFrames and framesIgnored', () async {
      final List<SocketFrameDirection> directions = <SocketFrameDirection>[];
      final Hub hub = hubWith(
        tap: (SocketFrameDirection d, Object? f) {
          directions.add(d);
          throw StateError('a broken tap is ignored');
        },
      );
      final Future<SocketIgnored<Object?>> ignored = hub.ignoredFrames.first;
      hub.stream(ticker('BTC')).listen((_) {});
      await wait();
      opened.single.emit('nonsense');
      expect((await ignored).frame, 'nonsense');
      expect(hub.metrics.framesIgnored, 1);
      expect(hub.metrics.framesSent, 1);
      expect(directions, <SocketFrameDirection>[
        SocketFrameDirection.outbound,
        SocketFrameDirection.inbound,
      ]);
    });

    test('measureLatency times the reply', () async {
      final Hub hub = hubWith(heartbeat: <String, Object?>{'op': 'ping'});
      await expectLater(hub.measureLatency(), throwsStateError);
      await hub.connect();
      final Future<Duration> latency = hub.measureLatency();
      await wait(10);
      opened.single.emit(jsonEncode(<String, Object?>{'op': 'pong'}));
      expect((await latency).inMilliseconds, greaterThanOrEqualTo(5));
      await expectLater(hubWith().measureLatency(), throwsStateError);
    });

    test('the mock server rejects and drops', () async {
      final MockSocketServer server = MockSocketServer(
        tick: const Duration(days: 1),
        build: (_, int t) => t,
        rejectWhen: (SubscriptionKey k) =>
            k.args['symbol'] == 'BAD' ? 'no such symbol' : null,
      );
      addTearDown(server.dispose);
      final Hub hub = Hub(
        transport: server.open,
        codec: codec(),
        reconnectPolicy: fast,
        routeServerErrors: true,
      );
      addTearDown(hub.dispose);
      final Future<Object?> bad = hub.first(ticker('BAD'));
      hub.stream(ticker('BTC')).listen((_) {});
      await expectLater(bad, throwsA(isA<SocketServerException>()));
      expect(server.subscriptions, <SubscriptionKey>{ticker('BTC')});
      final FakeTransport before = server.transport!;
      await server.drop(code: 1012);
      await wait(20);
      expect(server.transport, isNot(same(before)));
      expect(server.subscriptions, <SubscriptionKey>{ticker('BTC')});
    });
  });
}

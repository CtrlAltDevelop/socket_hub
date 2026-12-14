import 'dart:async';

import 'package:socket_hub/socket_hub.dart';
import 'package:socket_hub/socket_hub_testing.dart';
import 'package:test/test.dart';

Future<void> settle([int turns = 6]) async {
  for (int i = 0; i < turns; i++) {
    await Future<void>.delayed(Duration.zero);
  }
}

JsonSocketCodec<Map<String, Object?>> codec({bool ping = false}) =>
    JsonSocketCodec<Map<String, Object?>>(
      parsers: <String, JsonPayloadParser<Map<String, Object?>>>{
        'ticker': (Object? d) => (d! as Map).cast<String, Object?>(),
      },
      heartbeatFrame: ping ? const <String, Object?>{'op': 'ping'} : null,
    );

SubscriptionKey ticker(String s) =>
    SubscriptionKey('ticker', <String, String>{'symbol': s});

const ReconnectPolicy fast = ReconnectPolicy(
  initialDelay: Duration(milliseconds: 5),
  maxDelay: Duration(milliseconds: 5),
  jitter: 0,
);

void main() {
  group('outgoing queue', () {
    test('send() without queueing keeps returning false when down', () {
      final hub = SocketChannelHub<Map<String, Object?>>(
        transport: FakeTransport.new,
        codec: codec(),
        autoConnect: false,
      );
      addTearDown(hub.dispose);
      expect(hub.send('x'), isFalse);
    });

    test(
      'frames sent while disconnected flush on reconnect, in order',
      () async {
        final List<FakeTransport> transports = <FakeTransport>[];
        final hub = SocketChannelHub<Map<String, Object?>>(
          transport: () {
            final t = FakeTransport();
            transports.add(t);
            return t;
          },
          codec: codec(),
          reconnectPolicy: fast,
          queueOutgoing: true,
          autoConnect: false,
        );
        addTearDown(hub.dispose);

        expect(hub.send('a'), isTrue);
        expect(hub.send('b'), isTrue);
        expect(hub.queuedFrameCount, 2);
        await hub.connect();
        await settle();

        expect(transports.single.sent, <Object>['a', 'b']);
        expect(hub.queuedFrameCount, 0);
        expect(hub.metrics.framesQueued, 2);
      },
    );

    test('a full queue drops the oldest frame and counts it', () async {
      final hub = SocketChannelHub<Map<String, Object?>>(
        transport: FakeTransport.new,
        codec: codec(),
        queueOutgoing: true,
        maxQueuedFrames: 2,
        autoConnect: false,
      );
      addTearDown(hub.dispose);
      hub.send('a');
      hub.send('b');
      hub.send('c');
      expect(hub.queuedFrameCount, 2);
      expect(hub.metrics.framesDropped, 1);
    });

    test('dispose clears the queue', () async {
      final hub = SocketChannelHub<Map<String, Object?>>(
        transport: FakeTransport.new,
        codec: codec(),
        queueOutgoing: true,
        autoConnect: false,
      );
      hub.send('a');
      await hub.dispose();
      expect(hub.queuedFrameCount, 0);
    });
  });

  group('dead connection detection', () {
    test('maxMissedHeartbeats reconnects after unanswered pings', () async {
      final List<FakeTransport> transports = <FakeTransport>[];
      final hub = SocketChannelHub<Map<String, Object?>>(
        transport: () {
          final t = FakeTransport();
          transports.add(t);
          return t;
        },
        codec: codec(ping: true),
        reconnectPolicy: fast,
        heartbeatInterval: const Duration(milliseconds: 10),
        maxMissedHeartbeats: 2,
      );
      addTearDown(hub.dispose);
      await hub.connect();
      await Future<void>.delayed(const Duration(milliseconds: 120));
      expect(transports.length, greaterThan(1));
      expect(hub.metrics.deadConnections, greaterThanOrEqualTo(1));
    });

    test('inbound frames keep the connection alive', () async {
      final List<FakeTransport> transports = <FakeTransport>[];
      final hub = SocketChannelHub<Map<String, Object?>>(
        transport: () {
          final t = FakeTransport();
          transports.add(t);
          return t;
        },
        codec: codec(ping: true),
        reconnectPolicy: fast,
        heartbeatInterval: const Duration(milliseconds: 10),
        maxMissedHeartbeats: 2,
      );
      addTearDown(hub.dispose);
      await hub.connect();
      final Timer pong = Timer.periodic(
        const Duration(milliseconds: 5),
        (_) => transports.first.emit('{"op":"pong"}'),
      );
      await Future<void>.delayed(const Duration(milliseconds: 100));
      pong.cancel();
      expect(transports, hasLength(1));
    });
  });

  group('metrics and hooks', () {
    test('counts frames, reconnects and resubscribes', () async {
      final List<FakeTransport> transports = <FakeTransport>[];
      final List<SocketHubEvent> events = <SocketHubEvent>[];
      final hub = SocketChannelHub<Map<String, Object?>>(
        transport: () {
          final t = FakeTransport();
          transports.add(t);
          return t;
        },
        codec: codec(),
        reconnectPolicy: fast,
        onEvent: events.add,
      );
      addTearDown(hub.dispose);
      final sub = hub.stream(ticker('BTC')).listen((_) {});
      await hub.whenReady();
      await settle();
      transports.first.emit('{"channel":"ticker","symbol":"BTC","data":{}}');
      await settle();

      await transports.first.closeByPeer();
      await hub.whenReady().then((_) {}, onError: (_) {});
      await Future<void>.delayed(const Duration(milliseconds: 40));
      await settle();

      final SocketHubMetrics m = hub.metrics;
      expect(m.framesReceived, 1);
      expect(m.connects, 2);
      expect(m.reconnects, 1);
      expect(m.framesSent, greaterThanOrEqualTo(2), reason: 'resubscribed');
      expect(
        events.map((SocketHubEvent e) => e.type),
        containsAllInOrder(<SocketHubEventType>[
          SocketHubEventType.connected,
          SocketHubEventType.disconnected,
          SocketHubEventType.reconnectScheduled,
          SocketHubEventType.connected,
          SocketHubEventType.resubscribed,
        ]),
      );
      await sub.cancel();
    });

    test('a throwing hook does not break the hub', () async {
      final hub = SocketChannelHub<Map<String, Object?>>(
        transport: FakeTransport.new,
        codec: codec(),
        onEvent: (_) => throw StateError('bad hook'),
      );
      addTearDown(hub.dispose);
      await hub.connect();
      expect(hub.connectionState, SocketConnectionState.ready);
    });
  });

  group('cleanup', () {
    test('whenReady timeout leaves no state listener behind', () async {
      final hub = SocketChannelHub<Map<String, Object?>>(
        transport: () => FakeTransport(autoReady: false),
        codec: codec(),
      );
      unawaited(hub.connect());
      await expectLater(
        hub.whenReady(timeout: const Duration(milliseconds: 10)),
        throwsA(isA<TimeoutException>()),
      );
      expect(hub.debugHasStateListeners, isFalse);
      await hub.dispose();
    });
  });
}

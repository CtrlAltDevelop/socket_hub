import 'dart:async';

import 'package:socket_hub/socket_hub.dart';
import 'package:socket_hub/socket_hub_testing.dart';
import 'package:test/test.dart';

typedef Hub = SocketChannelHub<Object?>;

final JsonSocketCodec<Object?> codec = JsonSocketCodec<Object?>(
  parsers: <String, JsonPayloadParser<Object?>>{'ticker': (Object? d) => d},
);

const ReconnectPolicy slow = ReconnectPolicy(
  initialDelay: Duration(hours: 1),
  maxDelay: Duration(hours: 1),
  jitter: 0,
);

Future<void> settle() => Future<void>.delayed(const Duration(milliseconds: 5));

int scheduled(List<SocketHubEvent> events) => events
    .where(
        (SocketHubEvent e) => e.type == SocketHubEventType.reconnectScheduled)
    .length;

void main() {
  test('a failed manual connect during backoff schedules again', () async {
    final List<SocketHubEvent> events = <SocketHubEvent>[];
    final Hub hub = Hub(
      transport: () =>
          FakeTransport(autoReady: false)..failReady(StateError('refused')),
      codec: codec,
      reconnectPolicy: slow,
      onEvent: events.add,
    );
    addTearDown(hub.dispose);

    await hub.connect();
    await hub.connect();

    expect(scheduled(events), 2);
  });

  test('disconnect during failure teardown schedules no reconnect', () async {
    final List<SocketHubEvent> events = <SocketHubEvent>[];
    final FakeTransport transport = FakeTransport();
    late final Hub hub;
    hub = Hub(
      transport: () => transport,
      codec: codec,
      reconnectPolicy: slow,
      onEvent: (SocketHubEvent e) {
        events.add(e);
        if (e.type == SocketHubEventType.disconnected) {
          unawaited(hub.disconnect());
        }
      },
    );
    addTearDown(hub.dispose);

    await hub.connect();
    await transport.closeByPeer();
    await settle();

    expect(scheduled(events), 0);
    expect(hub.connectionState, SocketConnectionState.idle);
  });

  test('connect after disconnect of a pending attempt connects', () async {
    final List<FakeTransport> made = <FakeTransport>[];
    final Hub hub = Hub(
      transport: () {
        made.add(FakeTransport(autoReady: made.isNotEmpty));
        return made.last;
      },
      codec: codec,
    );
    addTearDown(hub.dispose);

    unawaited(hub.connect());
    await hub.disconnect();
    await hub.connect();

    expect(made, hasLength(2));
    expect(hub.connectionState, SocketConnectionState.ready);
  });

  test('connect without awaiting disconnect still connects', () async {
    final Hub hub = Hub(transport: FakeTransport.new, codec: codec);
    addTearDown(hub.dispose);
    await hub.connect();

    unawaited(hub.disconnect());
    await hub.connect();
    await settle();

    expect(hub.connectionState, SocketConnectionState.ready);
  });

  test('a voided beforeConnect attempt opens no second socket', () async {
    final Completer<void> gate = Completer<void>();
    int made = 0;
    final Hub hub = Hub(
      transport: () {
        made++;
        return FakeTransport();
      },
      codec: codec,
      beforeConnect: () => gate.future,
    );
    addTearDown(hub.dispose);

    final Future<void> first = hub.connect();
    await hub.disconnect();
    final Future<void> second = hub.connect();
    gate.complete();
    await first;
    await second;

    expect(made, 1);
  });

  test('queued frames honour the send rate limit', () async {
    final FakeTransport transport = FakeTransport();
    final Hub hub = Hub(
      transport: () => transport,
      codec: codec,
      autoConnect: false,
      queueOutgoing: true,
      maxSendsPerWindow: 2,
      sendWindow: const Duration(milliseconds: 40),
    );
    addTearDown(hub.dispose);
    <String>['a', 'b', 'c'].forEach(hub.send);

    await hub.connect();
    expect(transport.sent, <Object>['a', 'b']);
    expect(hub.deferredFrameCount, 1);

    await Future<void>.delayed(const Duration(milliseconds: 80));
    expect(transport.sent, <Object>['a', 'b', 'c']);
  });

  test('a factory that throws goes through the reconnect policy', () async {
    final List<SocketHubEvent> events = <SocketHubEvent>[];
    final Hub hub = Hub(
      transport: () => throw StateError('bad url'),
      codec: codec,
      reconnectPolicy: slow,
      onEvent: events.add,
    );
    addTearDown(hub.dispose);

    await hub.connect();

    expect(scheduled(events), 1);
    expect(hub.connectionState, SocketConnectionState.reconnecting);
  });
}

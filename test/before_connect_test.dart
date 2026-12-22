import 'package:socket_hub/socket_hub.dart';
import 'package:socket_hub/socket_hub_testing.dart';
import 'package:test/test.dart';

JsonSocketCodec<Object?> codec() => JsonSocketCodec<Object?>(
      parsers: <String, JsonPayloadParser<Object?>>{'t': (Object? d) => d},
    );

const ReconnectPolicy fast = ReconnectPolicy(
  initialDelay: Duration(milliseconds: 5),
  maxDelay: Duration(milliseconds: 5),
  jitter: 0,
);

void main() {
  test('beforeConnect runs before every transport is opened', () async {
    final List<String> order = <String>[];
    final List<FakeTransport> transports = <FakeTransport>[];
    final hub = SocketChannelHub<Object?>(
      transport: () {
        order.add('open');
        final t = FakeTransport();
        transports.add(t);
        return t;
      },
      codec: codec(),
      reconnectPolicy: fast,
      autoConnect: false,
      beforeConnect: () async {
        await Future<void>.delayed(Duration.zero);
        order.add('refresh');
      },
    );
    addTearDown(hub.dispose);

    await hub.connect();
    await transports.first.closeByPeer();
    await hub.whenReady();
    await Future<void>.delayed(const Duration(milliseconds: 30));

    expect(order.take(4), <String>['refresh', 'open', 'refresh', 'open']);
  });

  test(
    'a throwing beforeConnect counts as a failed attempt and retries',
    () async {
      int calls = 0;
      final hub = SocketChannelHub<Object?>(
        transport: FakeTransport.new,
        codec: codec(),
        reconnectPolicy: fast,
        autoConnect: false,
        beforeConnect: () async {
          if (++calls == 1) throw StateError('token endpoint down');
        },
      );
      addTearDown(hub.dispose);

      await hub.connect();
      expect(hub.metrics.failures, 1);
      await hub.whenReady(timeout: const Duration(seconds: 1));
      expect(calls, 2);
      expect(hub.connectionState, SocketConnectionState.ready);
    },
  );
}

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
  test('a refused endpoint fails over to the next one', () async {
    final List<String> opened = <String>[];
    SocketTransportFactory endpoint(String name, {bool refuse = false}) => () {
          opened.add(name);
          final t = FakeTransport(autoReady: !refuse);
          if (refuse) t.failReady(StateError('refused'));
          return t;
        };

    final hub = SocketChannelHub<Object?>(
      transport: endpoint('a', refuse: true),
      fallbackTransports: <SocketTransportFactory>[endpoint('b')],
      codec: codec(),
      reconnectPolicy: fast,
      autoConnect: false,
    );
    addTearDown(hub.dispose);

    await hub.connect();
    await hub.whenReady(timeout: const Duration(seconds: 1));

    expect(opened, <String>['a', 'b']);
    expect(hub.connectionState, SocketConnectionState.ready);
  });

  test('a dropped live connection retries the same endpoint first', () async {
    final List<String> opened = <String>[];
    final List<FakeTransport> made = <FakeTransport>[];
    SocketTransportFactory endpoint(String name) => () {
          opened.add(name);
          final t = FakeTransport();
          made.add(t);
          return t;
        };

    final hub = SocketChannelHub<Object?>(
      transport: endpoint('a'),
      fallbackTransports: <SocketTransportFactory>[endpoint('b')],
      codec: codec(),
      reconnectPolicy: fast,
      autoConnect: false,
    );
    addTearDown(hub.dispose);

    await hub.connect();
    await made.first.closeByPeer();
    await Future<void>.delayed(const Duration(milliseconds: 50));

    expect(opened.take(2), <String>['a', 'a']);
  });

  test('endpoints are tried in rotation when all keep failing', () async {
    final List<String> opened = <String>[];
    SocketTransportFactory dead(String name) => () {
          opened.add(name);
          final t = FakeTransport(autoReady: false)..failReady(StateError('x'));
          return t;
        };
    final hub = SocketChannelHub<Object?>(
      transport: dead('a'),
      fallbackTransports: <SocketTransportFactory>[dead('b')],
      codec: codec(),
      reconnectPolicy: fast,
      autoConnect: false,
    );
    addTearDown(hub.dispose);
    await hub.connect();
    await Future<void>.delayed(const Duration(milliseconds: 60));
    expect(opened.take(4), <String>['a', 'b', 'a', 'b']);
  });
}

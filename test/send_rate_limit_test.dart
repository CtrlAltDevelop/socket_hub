import 'package:socket_hub/socket_hub.dart';
import 'package:socket_hub/socket_hub_testing.dart';
import 'package:test/test.dart';

JsonSocketCodec<Object?> codec() => JsonSocketCodec<Object?>(
      parsers: <String, JsonPayloadParser<Object?>>{'t': (Object? d) => d},
    );

void main() {
  test('sends past the limit are deferred, in order, then released', () async {
    final FakeTransport t = FakeTransport();
    final hub = SocketChannelHub<Object?>(
      transport: () => t,
      codec: codec(),
      autoConnect: false,
      maxSendsPerWindow: 2,
      sendWindow: const Duration(milliseconds: 60),
    );
    addTearDown(hub.dispose);
    await hub.connect();

    for (final String f in <String>['a', 'b', 'c', 'd']) {
      expect(hub.send(f), isTrue);
    }
    expect(t.sent, <Object>['a', 'b']);
    expect(hub.deferredFrameCount, 2);

    await Future<void>.delayed(const Duration(milliseconds: 200));
    expect(t.sent, <Object>['a', 'b', 'c', 'd']);
    expect(hub.deferredFrameCount, 0);
  });

  test('without a limit every send goes straight out', () async {
    final FakeTransport t = FakeTransport();
    final hub = SocketChannelHub<Object?>(
      transport: () => t,
      codec: codec(),
      autoConnect: false,
    );
    addTearDown(hub.dispose);
    await hub.connect();
    for (int i = 0; i < 50; i++) {
      hub.send('$i');
    }
    expect(t.sent.length, 50);
  });

  test('dispose discards deferred frames', () async {
    final FakeTransport t = FakeTransport();
    final hub = SocketChannelHub<Object?>(
      transport: () => t,
      codec: codec(),
      autoConnect: false,
      maxSendsPerWindow: 1,
      sendWindow: const Duration(milliseconds: 50),
    );
    await hub.connect();
    hub.send('a');
    hub.send('b');
    await hub.dispose();
    await Future<void>.delayed(const Duration(milliseconds: 120));
    expect(t.sent, <Object>['a']);
  });
}

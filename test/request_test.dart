import 'dart:async';

import 'package:socket_hub/socket_hub.dart';
import 'package:socket_hub/socket_hub_testing.dart';
import 'package:test/test.dart';

JsonSocketCodec<Object?> codec() => JsonSocketCodec<Object?>(
      parsers: <String, JsonPayloadParser<Object?>>{'t': (Object? d) => d},
    );

bool idIs(SocketControl<Object?> c, String id) =>
    (c.frame as Map<String, Object?>)['id'] == id;

Future<void> settle() async {
  for (int i = 0; i < 6; i++) {
    await Future<void>.delayed(Duration.zero);
  }
}

void main() {
  group('request', () {
    late FakeTransport transport;
    late SocketChannelHub<Object?> hub;

    setUp(() async {
      transport = FakeTransport();
      hub = SocketChannelHub<Object?>(
        transport: () => transport,
        codec: codec(),
        autoConnect: false,
      );
      await hub.connect();
    });
    tearDown(() => hub.dispose());

    test('completes with the reply matching its correlation id', () async {
      final Future<SocketControl<Object?>> reply = hub.request(
        '{"op":"rpc","id":"2"}',
        isReply: (c) => idIs(c, '2'),
      );
      transport.emit('{"op":"result","id":"1"}');
      transport.emit('{"op":"result","id":"2","v":9}');
      final SocketControl<Object?> got = await reply;
      expect(transport.sent, contains('{"op":"rpc","id":"2"}'));
      expect((got.frame as Map)['v'], 9);
    });

    test('times out when no reply matches', () async {
      await expectLater(
        hub.request(
          'x',
          isReply: (c) => idIs(c, 'nope'),
          timeout: const Duration(milliseconds: 20),
        ),
        throwsA(isA<TimeoutException>()),
      );
      await settle();
      expect(hub.debugHasControlListeners, isFalse);
    });

    test('throws StateError when the frame cannot be sent', () async {
      await hub.disconnect();
      await expectLater(
        hub.request('x', isReply: (_) => true),
        throwsA(isA<StateError>()),
      );
    });
  });
}

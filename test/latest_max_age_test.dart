import 'package:socket_hub/socket_hub.dart';
import 'package:socket_hub/socket_hub_testing.dart';
import 'package:test/test.dart';

Future<void> settle() async {
  for (int i = 0; i < 6; i++) {
    await Future<void>.delayed(Duration.zero);
  }
}

SocketChannelHub<Object?> makeHub(FakeTransport t, {Duration? maxAge}) =>
    SocketChannelHub<Object?>(
      transport: () => t,
      codec: JsonSocketCodec<Object?>(
        parsers: <String, JsonPayloadParser<Object?>>{'t': (Object? d) => d},
      ),
      retainLatest: true,
      latestMaxAge: maxAge,
    );

final SubscriptionKey key = SubscriptionKey('t', <String, String>{
  'symbol': 'A',
});
const String frame = '{"channel":"t","symbol":"A","data":{"v":1}}';

void main() {
  test('a stale retained payload is not replayed', () async {
    final FakeTransport t = FakeTransport();
    final hub = makeHub(t, maxAge: const Duration(milliseconds: 30));
    addTearDown(hub.dispose);
    final sub = hub.stream(key).listen((_) {});
    await hub.whenReady();
    t.emit(frame);
    await settle();
    expect(hub.hasLatest(key), isTrue);

    await Future<void>.delayed(const Duration(milliseconds: 80));
    final List<Object?> got = <Object?>[];
    final second = hub.stream(key).listen(got.add);
    await settle();
    expect(got, isEmpty);
    expect(hub.hasLatest(key), isFalse);
    await sub.cancel();
    await second.cancel();
  });

  test('a fresh retained payload is still replayed', () async {
    final FakeTransport t = FakeTransport();
    final hub = makeHub(t, maxAge: const Duration(seconds: 5));
    addTearDown(hub.dispose);
    final sub = hub.stream(key).listen((_) {});
    await hub.whenReady();
    t.emit(frame);
    await settle();
    final List<Object?> got = <Object?>[];
    final second = hub.stream(key).listen(got.add);
    await settle();
    expect(got, <Object?>[
      {'v': 1},
    ]);
    await sub.cancel();
    await second.cancel();
  });
}

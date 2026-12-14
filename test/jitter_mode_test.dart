import 'dart:math';

import 'package:socket_hub/socket_hub.dart';
import 'package:test/test.dart';

void main() {
  group('ReconnectPolicy jitterMode', () {
    const Duration base = Duration(seconds: 1);

    test('full jitter spreads over [0, delay)', () {
      const ReconnectPolicy policy = ReconnectPolicy(
        initialDelay: base,
        maxDelay: base,
        jitterMode: JitterMode.full,
      );
      final Random random = Random(1);
      for (int i = 0; i < 200; i++) {
        final Duration d = policy.delayFor(1, random: random)!;
        expect(d, lessThan(base));
        expect(d, greaterThanOrEqualTo(Duration.zero));
      }
    });

    test('equal jitter keeps at least half the delay', () {
      const ReconnectPolicy policy = ReconnectPolicy(
        initialDelay: base,
        maxDelay: base,
        jitterMode: JitterMode.equal,
      );
      final Random random = Random(2);
      for (int i = 0; i < 200; i++) {
        final Duration d = policy.delayFor(1, random: random)!;
        expect(d, greaterThanOrEqualTo(const Duration(milliseconds: 500)));
        expect(d, lessThan(base));
      }
    });

    test('symmetric stays the default', () {
      expect(const ReconnectPolicy().jitterMode, JitterMode.symmetric);
    });
  });
}

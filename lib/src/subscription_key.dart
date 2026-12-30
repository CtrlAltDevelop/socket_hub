import 'dart:collection';

/// The identity of one subscription on a multiplexed socket.
///
/// A key is a channel name plus the arguments that narrow it — a symbol, an
/// interval, an asset pair, whatever the server's protocol asks for. Two keys
/// with the same channel and the same arguments are the same subscription, so
/// they share a stream and a single wire subscription no matter how many
/// callers ask for them.
///
/// ```dart
/// SubscriptionKey('ticker', {'symbol': 'BTCUSDT'});
/// SubscriptionKey('candle', {'symbol': 'BTCUSDT', 'interval': '15m'});
/// SubscriptionKey('account_orders');            // no arguments
/// ```
///
/// Argument order does not matter: the map is sorted before [id] is built, so
/// `{'symbol': 'BTC', 'interval': '1m'}` and `{'interval': '1m', 'symbol':
/// 'BTC'}` are one key.
final class SubscriptionKey {
  /// Creates a key for [channel], narrowed by [args].
  ///
  /// Entries in [args] with a null value are dropped, so an optional argument
  /// can be passed straight through without a conditional at the call site.
  SubscriptionKey(this.channel, [Map<String, String?> args = const {}])
      // A view, not Map.unmodifiable: the literal is private, so copying it a
      // second time buys nothing, and keys are built for every routed frame.
      : args = UnmodifiableMapView(<String, String>{
          for (final MapEntry<String, String?> e in args.entries)
            if (e.value != null) e.key: e.value!,
        }),
        id = _buildId(channel, args);

  static String _buildId(String channel, Map<String, String?> args) {
    final List<String> names = <String>[
      for (final MapEntry<String, String?> e in args.entries)
        if (e.value != null) e.key,
    ];
    if (names.isEmpty) return channel;
    if (names.length > 1) names.sort();
    final StringBuffer buffer = StringBuffer(channel);
    for (final String name in names) {
      buffer
        ..write('|')
        ..write(name)
        ..write('=')
        // Doubled, so a value holding the separator cannot pose as a second
        // argument and collide with another key.
        ..write(args[name]!.replaceAll('|', '||'));
    }
    return buffer.toString();
  }

  /// Rebuilds a key from the canonical [id] of another.
  ///
  /// The inverse of [id], so a key logged or persisted in one run can be read
  /// back in the next:
  ///
  /// ```dart
  /// SubscriptionKey.parse('candle|interval=15m|symbol=BTC');
  /// ```
  ///
  /// Throws a [FormatException] if [id] is empty, or if a segment after the
  /// channel has no `=` in it. The format is only unambiguous while no channel
  /// name contains `|` and no argument name contains `|` or `=`; argument
  /// *values* may contain `=` freely, as only the first one splits a segment,
  /// and `|`, which [id] writes doubled.
  factory SubscriptionKey.parse(String id) {
    if (id.isEmpty) throw const FormatException('An empty subscription id.');
    final List<String> parts = _split(id);
    final Map<String, String?> args = <String, String?>{};
    for (final String part in parts.skip(1)) {
      final int split = part.indexOf('=');
      if (split <= 0) {
        throw FormatException('Not a "name=value" argument: "$part"', id);
      }
      args[part.substring(0, split)] = part.substring(split + 1);
    }
    return SubscriptionKey(parts.first, args);
  }

  // Splits on single bars; a doubled bar is a literal one inside a value.
  static List<String> _split(String id) {
    if (!id.contains('||')) return id.split('|');
    final List<String> parts = <String>[];
    final StringBuffer part = StringBuffer();
    for (int i = 0; i < id.length; i++) {
      if (id[i] != '|') {
        part.write(id[i]);
      } else if (i + 1 < id.length && id[i + 1] == '|') {
        part.write('|');
        i++;
      } else {
        parts.add(part.toString());
        part.clear();
      }
    }
    return parts..add(part.toString());
  }

  /// Rebuilds a key from [id], or null if it is not a valid [parse] input —
  /// for reading back an id from somewhere that is not trusted, like a
  /// persisted cache or a value from outside the process.
  static SubscriptionKey? tryParse(String id) {
    try {
      return SubscriptionKey.parse(id);
    } on FormatException {
      return null;
    }
  }

  /// The channel name, as the server spells it.
  final String channel;

  /// The arguments narrowing [channel]. Unmodifiable.
  final Map<String, String> args;

  /// A canonical string form, unique per (channel, args) pair.
  ///
  /// Used as the map key for this subscription's stream and reference count,
  /// and stable across runs, so it is safe to log or to persist. Built once,
  /// in the constructor — [hashCode] and [==] are on the hot path of every
  /// subscribe, unsubscribe and routed frame, so neither should pay to
  /// re-sort [args] and rebuild this string on every call.
  final String id;

  /// This key's [args] merged with [extra], as a new key on the same channel.
  ///
  /// Values in [extra] win. A null value removes that argument, which is how
  /// a narrower key is widened:
  ///
  /// ```dart
  /// // 'candle|interval=15m|symbol=BTC' -> 'candle|symbol=BTC'
  /// key.copyWith({'interval': null});
  /// ```
  SubscriptionKey copyWith(Map<String, String?> extra) =>
      SubscriptionKey(channel, <String, String?>{...args, ...extra});

  @override
  String toString() => 'SubscriptionKey($id)';

  @override
  bool operator ==(Object other) => other is SubscriptionKey && other.id == id;

  @override
  int get hashCode => id.hashCode;
}

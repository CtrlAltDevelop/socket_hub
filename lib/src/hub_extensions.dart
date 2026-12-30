import 'dart:async';

import 'socket_channel_hub.dart';
import 'subscription_key.dart';

/// Conveniences built on [SocketChannelHub]'s own streams and leases.
extension SocketChannelHubExtensions<T> on SocketChannelHub<T> {
  /// The next payload for [key], subscribing only for as long as it takes. A
  /// retained payload counts, so with `retainLatest` on it may answer at once.
  ///
  /// Throws a [TimeoutException] after [timeout], and a [StateError] if the
  /// hub closes first. Either way the subscription is released.
  Future<T> first(SubscriptionKey key, {Duration? timeout}) async {
    final Completer<T> done = Completer<T>();
    final StreamSubscription<T> sub = stream(key).listen(
      (T value) {
        if (!done.isCompleted) done.complete(value);
      },
      onError: (Object error, StackTrace stackTrace) {
        if (!done.isCompleted) done.completeError(error, stackTrace);
      },
      onDone: () {
        if (!done.isCompleted) {
          done.completeError(StateError('The hub closed before a payload.'));
        }
      },
    );
    try {
      return await (timeout == null
          ? done.future
          : done.future.timeout(timeout));
    } finally {
      await sub.cancel();
    }
  }

  /// The payloads for every key in [keys] on one stream, each tagged with the
  /// key it arrived for. Listening subscribes them all in one frame;
  /// cancelling releases them all.
  Stream<({SubscriptionKey key, T value})> streamAll(
    Iterable<SubscriptionKey> keys,
  ) {
    // Taken now, so a disposed hub behaves as it does for `stream`: it throws
    // here, or sends done to a listener that arrives after the dispose.
    final List<(SubscriptionKey, Stream<T>)> wanted =
        <(SubscriptionKey, Stream<T>)>[
      for (final SubscriptionKey key in keys.toSet()) (key, stream(key)),
    ];
    return Stream<({SubscriptionKey key, T value})>.multi((out) {
      int open = wanted.length;
      if (open == 0) {
        out.close();
        return;
      }
      final List<StreamSubscription<T>> subs = <StreamSubscription<T>>[
        for (final (SubscriptionKey key, Stream<T> source) in wanted)
          source.listen(
            (T value) => out.add((key: key, value: value)),
            onError: out.addError,
            onDone: () {
              if (--open == 0) out.close();
            },
          ),
      ];
      out.onCancel = () => Future.wait<void>(
            <Future<void>>[for (final sub in subs) sub.cancel()],
          );
    });
  }

  /// A changeable set of held subscriptions, starting with [keys].
  SubscriptionGroup group([
    Iterable<SubscriptionKey> keys = const <SubscriptionKey>[],
  ]) =>
      SubscriptionGroup._(subscribe)..add(keys);
}

/// Subscriptions held open as a set that can change, such as the rows visible
/// in a watchlist. Only the difference goes on the wire.
///
/// Create one with `hub.group()` and [close] it when done. It holds leases, so
/// data flows (and is retained) with no listener attached.
class SubscriptionGroup {
  SubscriptionGroup._(this._subscribe);

  final SubscriptionLease Function(SubscriptionKey key) _subscribe;
  final Map<SubscriptionKey, SubscriptionLease> _leases =
      <SubscriptionKey, SubscriptionLease>{};
  bool _closed = false;

  /// The keys held now.
  Set<SubscriptionKey> get keys =>
      Set<SubscriptionKey>.unmodifiable(_leases.keys);

  /// Whether [close] has been called.
  bool get isClosed => _closed;

  /// Holds [keys] as well. Keys already held are not counted twice.
  void add(Iterable<SubscriptionKey> keys) {
    if (_closed) throw StateError('This SubscriptionGroup is closed.');
    for (final SubscriptionKey key in keys) {
      _leases[key] ??= _subscribe(key);
    }
  }

  /// Releases [keys]; ones not held are ignored.
  void remove(Iterable<SubscriptionKey> keys) {
    for (final SubscriptionKey key in keys.toList()) {
      _leases.remove(key)?.close();
    }
  }

  /// Makes the group hold exactly [keys].
  void replace(Iterable<SubscriptionKey> keys) {
    final Set<SubscriptionKey> next = keys.toSet();
    add(next);
    remove(_leases.keys.where((SubscriptionKey k) => !next.contains(k)));
  }

  /// Releases everything. Safe to call more than once.
  void close() {
    _closed = true;
    remove(_leases.keys);
  }
}

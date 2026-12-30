import 'dart:async';
import 'dart:collection';
import 'dart:math';

import 'connection_state.dart';
import 'hub_metrics.dart';
import 'reconnect_policy.dart';
import 'socket_codec.dart';
import 'subscription_key.dart';
import 'throttle.dart';
import 'transport.dart';

/// Where a hub sends what it wants to say about itself.
///
/// Wire it to whatever the app already logs through:
///
/// ```dart
/// log: (message, {error, stackTrace}) =>
///     logger.d(message, error: error, stackTrace: stackTrace),
/// ```
typedef SocketLogger = void Function(String message,
    {Object? error, StackTrace? stackTrace});

/// A live subscription held open without a listener.
///
/// Most code should just listen to [SocketChannelHub.stream], which counts
/// listeners on its own. A lease is for the case where the data has to keep
/// flowing while nothing is watching — priming a cache before a screen opens,
/// or holding a symbol subscribed across a page transition.
///
/// Always [close] it. A lease that is never closed keeps its subscription on
/// the wire for the life of the hub.
class SubscriptionLease {
  SubscriptionLease._(this._release, this.keys);

  final void Function() _release;
  bool _closed = false;

  /// The subscriptions this lease holds.
  final List<SubscriptionKey> keys;

  /// Whether [close] has been called.
  bool get isClosed => _closed;

  /// Releases the subscriptions. Safe to call more than once.
  void close() {
    if (_closed) return;
    _closed = true;
    _release();
  }
}

/// One socket, many channels.
///
/// The hub owns a single connection and hands out a stream per subscription.
/// It counts how many callers want each subscription, sends one wire frame
/// when the count reaches one and another when it falls to zero, batches
/// everything asked for in the same turn of the event loop into a single
/// frame, and re-sends every live subscription after a reconnect.
///
/// What the server's frames actually look like is a [SocketCodec]'s business,
/// not the hub's.
///
/// ```dart
/// final hub = SocketChannelHub<Object?>(
///   transport: () => WebSocketTransport.connect(url),
///   codec: myCodec,
/// );
///
/// // Subscribes on listen, unsubscribes on cancel. One frame, not two.
/// final sub = hub.stream(SubscriptionKey('ticker', {'symbol': 'BTCUSDT'}))
///     .listen(onTicker);
/// hub.stream(SubscriptionKey('trades', {'symbol': 'BTCUSDT'})).listen(onTrade);
///
/// await sub.cancel();      // sends the unsubscribe
/// await hub.dispose();
/// ```
class SocketChannelHub<T> {
  /// Creates a hub over the socket [transport] opens, speaking [codec].
  ///
  /// [transport] is called once per connection attempt, so every reconnect
  /// gets a fresh socket. Nothing is opened until the first subscription
  /// arrives, unless [autoConnect] is false — in which case [connect] has to
  /// be called explicitly.
  ///
  /// With [retainLatest] on, the most recent payload per subscription is kept
  /// and handed to each new listener immediately, so a widget built after a
  /// tick has already gone past does not sit empty until the next one.
  ///
  /// [heartbeatInterval] sends [SocketCodec.encodeHeartbeat] on a timer, and
  /// [idleTimeout] treats a socket that has delivered nothing for that long
  /// as dead and reconnects it. Both are off when null.
  SocketChannelHub({
    required SocketTransportFactory transport,
    required this.codec,
    this.reconnectPolicy = const ReconnectPolicy(),
    this.retainLatest = false,
    this.autoConnect = true,
    this.heartbeatInterval,
    this.idleTimeout,
    this.log,
    this.random,
    this.maxMissedHeartbeats,
    this.queueOutgoing = false,
    this.maxQueuedFrames = 100,
    this.onEvent,
    this.latestMaxAge,
    this.beforeConnect,
    this.fallbackTransports = const <SocketTransportFactory>[],
    this.maxSendsPerWindow,
    this.sendWindow = const Duration(seconds: 1),
    this.connectTimeout,
    this.maxKeysPerFrame,
    this.unsubscribeLinger,
    this.routeServerErrors = false,
    this.heartbeatReplyOp = 'pong',
    this.maxConnectionAge,
    this.disconnectWhenUnused,
    this.reconnectWhen,
    this.frameTap,
  })  : assert(
          maxKeysPerFrame == null || maxKeysPerFrame > 0,
          'maxKeysPerFrame must be positive',
        ),
        assert(
          maxMissedHeartbeats == null || maxMissedHeartbeats > 0,
          'maxMissedHeartbeats must be positive',
        ),
        assert(
          maxSendsPerWindow == null || maxSendsPerWindow > 0,
          'maxSendsPerWindow must be positive',
        ),
        assert(maxQueuedFrames > 0, 'maxQueuedFrames must be positive'),
        _factories = <SocketTransportFactory>[transport, ...fallbackTransports];

  final List<SocketTransportFactory> _factories;
  int _endpointIndex = 0;

  /// Further endpoints to try, in order, when a connection attempt fails
  /// before the socket is ready. The primary `transport` goes first; each
  /// failed attempt moves to the next endpoint and wraps around. A drop of an
  /// already-open socket retries the same endpoint first. Empty by default.
  final List<SocketTransportFactory> fallbackTransports;

  /// Treat the socket as dead once this many heartbeats in a row go out with
  /// nothing received since the first. Needs [heartbeatInterval]; null (the
  /// default) disables it. Detects a dead link in about
  /// `heartbeatInterval * maxMissedHeartbeats`, independent of [idleTimeout].
  final int? maxMissedHeartbeats;

  /// Whether [send] holds frames while the hub is not ready and sends them,
  /// in order, once it is. Off by default: [send] then returns false instead.
  final bool queueOutgoing;

  /// The most frames held by [queueOutgoing]; the oldest is dropped past it.
  final int maxQueuedFrames;

  /// With [retainLatest] on, a retained payload older than this is discarded
  /// instead of replayed to a new listener, so a screen never paints a price
  /// from minutes ago as if it were current. Null (the default) keeps it
  /// until the next payload or the last unsubscribe.
  final Duration? latestMaxAge;

  /// Awaited before every connection attempt, first connect and reconnects
  /// alike — the place to refresh an auth token the transport factory reads.
  /// If it throws, the attempt counts as failed and the [reconnectPolicy]
  /// decides what happens next. Null (the default) does nothing.
  final Future<void> Function()? beforeConnect;

  /// Caps [send] at this many frames per [sendWindow]; frames past the cap are
  /// held and released in order as the window frees up, never dropped. Applies
  /// to [send] only — the hub's own subscribe, unsubscribe and heartbeat
  /// frames are not limited. Null (the default) means no limit.
  final int? maxSendsPerWindow;

  /// The window [maxSendsPerWindow] is counted over.
  final Duration sendWindow;

  /// How long a new socket may take to open before the attempt counts as
  /// failed. Null (the default) waits as long as the transport does.
  final Duration? connectTimeout;

  /// The most keys passed to one `encodeSubscribe` or `encodeUnsubscribe`
  /// call; a larger batch is split into several frames, for servers that cap
  /// the argument list. Null (the default) sends one frame.
  final int? maxKeysPerFrame;

  /// How long a subscription stays on the wire after its last caller leaves,
  /// so a caller that returns in time costs no frames. Null (the default)
  /// unsubscribes at once.
  final Duration? unsubscribeLinger;

  /// Whether a control frame carrying an error and `SocketControl.keys` puts a
  /// [SocketServerException] on those streams. Off by default; listeners need
  /// an `onError` handler once it is on.
  final bool routeServerErrors;

  /// The control op that answers a heartbeat, used to measure
  /// [SocketHubMetrics.heartbeatLatency].
  final String heartbeatReplyOp;

  /// How long a ready socket is kept before it is replaced with a fresh one,
  /// without backoff. For servers that drop connections at a fixed age. Null
  /// (the default) never recycles.
  final Duration? maxConnectionAge;

  /// How long after the last subscription is released the socket is closed, as
  /// by [disconnect]. A new subscription reopens it when [autoConnect] is on.
  /// Null (the default) keeps it open. Frames still held by [queueOutgoing] or
  /// [maxSendsPerWindow] postpone the close.
  final Duration? disconnectWhenUnused;

  /// Asked after every failure whether to try again. Returning false gives up
  /// as an exhausted [reconnectPolicy] does: streams get the error and close.
  /// Use it for errors a retry cannot fix, such as a
  /// [SocketClosedException] with a policy-violation code. Null (the default)
  /// always retries; so does a callback that throws.
  final bool Function(Object error)? reconnectWhen;

  /// Sees every raw frame received and sent, for a debug console or a traffic
  /// recorder. Frames may carry credentials, so think before logging them. An
  /// exception it throws is swallowed.
  final SocketFrameTap? frameTap;

  /// Called with every lifecycle event, for logging or metrics export. An
  /// exception it throws is swallowed so a bad hook cannot break the hub.
  final SocketHubEventListener? onEvent;

  /// The protocol this hub speaks.
  final SocketCodec<T> codec;

  /// Where the hub reports what it is doing, or null to say nothing.
  final SocketLogger? log;

  /// The source of reconnect jitter. Pass a seeded [Random] to make a test's
  /// backoff reproducible.
  final Random? random;

  /// How long to wait before each reconnect attempt, and when to stop.
  final ReconnectPolicy reconnectPolicy;

  /// Whether each subscription's most recent payload is replayed to new
  /// listeners.
  final bool retainLatest;

  /// Whether the first subscription opens the socket on its own.
  final bool autoConnect;

  /// How often to send the codec's heartbeat frame, or null for never.
  final Duration? heartbeatInterval;

  /// How long a silent socket may stay open before it is treated as dead.
  final Duration? idleTimeout;

  final Map<SubscriptionKey, StreamController<T>> _controllers =
      <SubscriptionKey, StreamController<T>>{};
  final Map<SubscriptionKey, int> _refCounts = <SubscriptionKey, int>{};
  final Set<SubscriptionKey> _onWire = <SubscriptionKey>{};
  final Map<SubscriptionKey, T> _latest = <SubscriptionKey, T>{};
  final Map<SubscriptionKey, Duration> _latestAt =
      <SubscriptionKey, Duration>{};
  final Stopwatch _clock = Stopwatch()..start();
  // Keys whose wanted/on-wire status may have changed since the last flush, so
  // a flush costs O(changes) rather than O(every live subscription).
  final Set<SubscriptionKey> _dirty = <SubscriptionKey>{};
  // Unwanted keys kept on the wire until their linger timer fires.
  final Map<SubscriptionKey, Timer> _lingering = <SubscriptionKey, Timer>{};
  Duration? _heartbeatSentAt;

  final StreamController<SocketConnectionState> _states =
      StreamController<SocketConnectionState>.broadcast();
  final StreamController<SocketControl<Object?>> _controls =
      StreamController<SocketControl<Object?>>.broadcast();

  final StreamController<SocketIgnored<T>> _ignored =
      StreamController<SocketIgnored<T>>.broadcast();

  final Queue<Object> _outbox = Queue<Object>();
  final Queue<Object> _deferred = Queue<Object>();
  final Queue<Duration> _sendTimes = Queue<Duration>();
  Timer? _drainTimer;
  SocketHubMetrics _metrics = const SocketHubMetrics();
  // Counted apart from _metrics so a frame does not cost a snapshot.
  int _framesReceived = 0;
  int _framesSent = 0;
  int _framesIgnored = 0;
  Timer? _ageTimer;
  Timer? _unusedTimer;
  int _missedHeartbeats = 0;
  bool _hasConnectedBefore = false;
  SocketTransport? _transport;
  StreamSubscription<dynamic>? _socketSub;
  Future<void>? _opening;
  Timer? _reconnectTimer;
  Timer? _heartbeatTimer;
  Timer? _idleTimer;
  // A stopwatch, not a DateTime: the watchdog measures elapsed time, and the
  // wall clock can jump backwards (an NTP correction, a user changing the
  // clock) and hold a dead socket open, or jump forwards and kill a live one.
  final Stopwatch _sinceLastFrame = Stopwatch();
  List<SocketControl<Object?>>? _handshakeBuffer;
  int _attempt = 0;
  bool _flushScheduled = false;
  bool _failing = false;
  // Bumped by disconnect(), so work that was in flight can tell it is void.
  int _epoch = 0;
  bool _disposed = false;

  SocketConnectionState _state = SocketConnectionState.idle;

  /// The hub's current place in its connection lifecycle.
  SocketConnectionState get connectionState => _state;

  /// Every change to [connectionState]. Broadcast; does not replay.
  Stream<SocketConnectionState> get connectionStates => _states.stream;

  /// [connectionState] now, then every change — for a UI that must paint the
  /// current state without waiting for the next transition.
  Stream<SocketConnectionState> watchConnectionState() =>
      // Not async*: it would subscribe a turn after yielding the current
      // state, and lose any change made in between.
      Stream<SocketConnectionState>.multi((out) {
        out.add(_state);
        final StreamSubscription<SocketConnectionState> sub =
            _states.stream.listen(out.add, onDone: out.close);
        out.onCancel = sub.cancel;
      });

  /// Every control frame the codec reported, whether it named an error or not.
  ///
  /// Watch it to surface protocol trouble a subscription stream cannot show —
  /// a rejected subscribe, an expired session. Broadcast; does not replay.
  Stream<SocketControl<Object?>> get controlFrames => _controls.stream;

  /// Every inbound frame the hub could not route: the codec returned
  /// [SocketIgnored], or threw. Broadcast; does not replay.
  Stream<SocketIgnored<T>> get ignoredFrames => _ignored.stream;

  /// The subscriptions at least one caller currently wants.
  Set<SubscriptionKey> get activeSubscriptions =>
      Set<SubscriptionKey>.unmodifiable(_refCounts.keys);

  /// The subscriptions the server has actually been told about.
  ///
  /// Equal to [activeSubscriptions] while the socket is ready (plus any held by
  /// [unsubscribeLinger]), and empty while it is not. Exposed for tests and diagnostics.
  Set<SubscriptionKey> get wireSubscriptions =>
      Set<SubscriptionKey>.unmodifiable(_onWire);

  /// How many callers hold [key] — every listener, plus every lease.
  int refCount(SubscriptionKey key) => _refCounts[key] ?? 0;

  /// The payload last routed to [key], when [retainLatest] is on.
  ///
  /// Null both when nothing has been retained and when the retained payload
  /// *is* null, which a nullable [T] allows. Use [hasLatest] to tell them
  /// apart.
  T? latest(SubscriptionKey key) => _latest[key];

  /// Whether a payload has been retained for [key].
  bool hasLatest(SubscriptionKey key) => _latest.containsKey(key);

  /// A snapshot of the hub's counters.
  SocketHubMetrics get metrics => _metrics.copyWith(
        framesReceived: _framesReceived,
        framesSent: _framesSent,
        framesIgnored: _framesIgnored,
      );

  /// How many frames [send] is holding for the next connection.
  int get queuedFrameCount => _outbox.length;

  /// How many frames [maxSendsPerWindow] is holding back right now.
  int get deferredFrameCount => _deferred.length;

  /// Whether anything still listens to [connectionStates]. For leak checks.
  bool get debugHasStateListeners => _states.hasListener;

  /// Whether anything still listens to [controlFrames]. For leak checks.
  bool get debugHasControlListeners => _controls.hasListener;

  // ---------------------------------------------------------------- streams

  /// The payloads routed to [key].
  ///
  /// Listening subscribes on the wire if nobody else had; cancelling the last
  /// listener unsubscribes. Both are batched, so listening to four streams in
  /// one turn of the event loop sends one frame.
  ///
  /// The stream survives reconnects: a drop shows up as a gap in events, not
  /// as a done event, and the subscription is re-sent when the socket returns.
  /// It closes only when the hub is disposed, or when the reconnect policy
  /// gives up — and in that case the last connection error arrives first.
  ///
  /// Safe to call before [connect]: the subscription is remembered and sent as
  /// soon as a socket is ready.
  ///
  /// With [throttle], each listener gets at most one payload per that window:
  /// the first at once, then only the newest of what arrived meanwhile. Errors
  /// are not delayed.
  Stream<T> stream(SubscriptionKey key, {Duration? throttle}) {
    _assertUsable();

    // Stream.multi rather than the controller's own stream, so each listener
    // is counted: a broadcast controller's onListen fires only on the first
    // one, which would make two listeners look like one caller.
    return Stream<T>.multi((MultiStreamController<T> out) {
      // A stream taken before the hub closed and listened to after it would
      // otherwise never get its done event.
      if (_disposed) {
        out.close();
        return;
      }
      _retain(key);
      // Looked up here rather than when `stream` was called: the controller is
      // dropped once nothing holds the key, so a stream object kept across a
      // subscribe/unsubscribe cycle has to find the current one.
      final StreamController<T> controller = _controllerFor(key);
      // Subscribing first and replaying second cannot reorder anything: both
      // happen inside this one synchronous block, and a controller delivers
      // its queue in the order things were added to it.
      final Throttle<T>? gate =
          throttle == null ? null : Throttle<T>(throttle, out.add);
      final void Function(T) deliver = gate == null ? out.add : gate.add;
      final StreamSubscription<T> sub = controller.stream.listen(
        deliver,
        onError: out.addError,
        onDone: () {
          gate?.flush();
          gate?.cancel();
          out.close();
        },
      );
      // containsKey, not a null check on the value: with a nullable T a null
      // payload is a payload, and a new listener should see it like any other.
      if (retainLatest && _hasFreshLatest(key)) {
        deliver(_latest[key] as T);
      }
      // Released before the inner cancel is awaited, not after: awaiting first
      // would push the release into a later microtask than the pending flush,
      // and a listener opened and closed in one turn would send both frames
      // instead of neither.
      out.onCancel = () {
        gate?.cancel();
        _release(key);
        return sub.cancel();
      };
    });
  }

  /// Unsubscribes and resubscribes [key], for a server that sends a snapshot
  /// on subscribe. Listeners and the reference count are untouched.
  ///
  /// Returns false, sending nothing more, if [key] is not currently on the wire
  /// for a caller: it is then already due to be sent, or nobody wants it.
  bool refresh(SubscriptionKey key) {
    _assertUsable();
    if (!_refCounts.containsKey(key) || !_onWire.contains(key)) return false;
    final List<SubscriptionKey> keys = <SubscriptionKey>[key];
    final Object? off = codec.encodeUnsubscribe(keys);
    if (off != null && !_sendRaw(off)) return false;
    final Object? on = codec.encodeSubscribe(keys);
    return on == null || _sendRaw(on);
  }

  /// Delivers [value] to [key]'s listeners as if the server had sent it, and
  /// retains it when [retainLatest] is on. For painting a REST or cached
  /// snapshot, or an optimistic update, before the feed catches up.
  ///
  /// Returns false, doing nothing, if no caller holds [key].
  bool inject(SubscriptionKey key, T value) {
    _assertUsable();
    if (!_refCounts.containsKey(key)) return false;
    _route(SocketPayload<T>.single(value, key));
    return true;
  }

  /// Holds [key] subscribed with no listener attached.
  ///
  /// The returned lease must be closed. See [SubscriptionLease].
  SubscriptionLease subscribe(SubscriptionKey key) =>
      subscribeAll(<SubscriptionKey>[key]);

  /// Holds every key in [keys] subscribed, as one lease and one wire frame.
  SubscriptionLease subscribeAll(Iterable<SubscriptionKey> keys) {
    _assertUsable();
    final List<SubscriptionKey> held = keys.toList(growable: false);
    for (final SubscriptionKey key in held) {
      _retain(key);
    }
    return SubscriptionLease._(() {
      for (final SubscriptionKey key in held) {
        _release(key);
      }
    }, held);
  }

  StreamController<T> _controllerFor(SubscriptionKey key) => _controllers
      .putIfAbsent(key, () => StreamController<T>.broadcast(sync: true));

  bool _hasFreshLatest(SubscriptionKey key) {
    if (!_latest.containsKey(key)) return false;
    final Duration? maxAge = latestMaxAge;
    if (maxAge == null || _clock.elapsed - _latestAt[key]! <= maxAge) {
      return true;
    }
    _latest.remove(key);
    _latestAt.remove(key);
    return false;
  }

  void _retain(SubscriptionKey key) {
    final int next = (_refCounts[key] ?? 0) + 1;
    _refCounts[key] = next;
    if (next != 1) return;
    _unusedTimer?.cancel();
    _unusedTimer = null;
    _lingering.remove(key)?.cancel();
    _dirty.add(key);
    _scheduleFlush();
    if (autoConnect) unawaited(_ensureConnected());
  }

  void _release(SubscriptionKey key) {
    final int current = _refCounts[key] ?? 0;
    if (current <= 1) {
      _refCounts.remove(key);
      _latest.remove(key);
      _latestAt.remove(key);
      // Dropped, not kept: a session cycling through symbols would otherwise
      // grow this map for its whole life. Not closed — the listener whose
      // cancel brought the count here is still unwinding, and a done event
      // now would race it. Unreferenced, it is collected either way.
      _controllers.remove(key);
      final Duration? linger = unsubscribeLinger;
      // A key never sent has nothing to linger over.
      if (linger != null && _onWire.contains(key)) {
        _lingering[key] = Timer(linger, () {
          _lingering.remove(key);
          _dirty.add(key);
          _scheduleFlush();
        });
      }
      _dirty.add(key);
      _scheduleFlush();
      if (_refCounts.isEmpty) _armUnusedTimer();
    } else {
      _refCounts[key] = current - 1;
    }
  }

  void _armUnusedTimer() {
    final Duration? after = disconnectWhenUnused;
    if (after == null || _disposed) return;
    _unusedTimer?.cancel();
    _unusedTimer = Timer(after, () {
      _unusedTimer = null;
      if (_outbox.isNotEmpty || _deferred.isNotEmpty) {
        _armUnusedTimer();
      } else {
        unawaited(disconnect());
      }
    });
  }

  void _scheduleFlush() {
    if (_flushScheduled || _disposed) return;
    _flushScheduled = true;
    scheduleMicrotask(() {
      _flushScheduled = false;
      _reconcile();
    });
  }

  /// Brings the wire in line with what callers want.
  ///
  /// Looks only at the keys touched since the last flush, comparing what is
  /// wanted with what is on the wire, so a subscribe and an unsubscribe of the
  /// same key in one turn cancel out. A reconnect passes [full] — the wire set
  /// is empty then, so every wanted key is looked at.
  void _reconcile({bool full = false}) {
    if (_disposed || !_state.isReady) return;

    final Iterable<SubscriptionKey> candidates =
        full ? <SubscriptionKey>{..._refCounts.keys, ..._onWire} : _dirty;
    final List<SubscriptionKey> toSubscribe = <SubscriptionKey>[];
    final List<SubscriptionKey> toUnsubscribe = <SubscriptionKey>[];
    for (final SubscriptionKey key in candidates) {
      final bool wanted = _refCounts.containsKey(key);
      final bool onWire = _onWire.contains(key);
      if (wanted && !onWire) toSubscribe.add(key);
      if (!wanted && onWire && !_lingering.containsKey(key)) {
        toUnsubscribe.add(key);
      }
    }
    _dirty.clear();

    for (final List<SubscriptionKey> batch in _batches(toSubscribe)) {
      final Object? frame = codec.encodeSubscribe(batch);
      if (frame == null || _sendRaw(frame)) _onWire.addAll(batch);
    }
    for (final List<SubscriptionKey> batch in _batches(toUnsubscribe)) {
      final Object? frame = codec.encodeUnsubscribe(batch);
      if (frame != null) _sendRaw(frame);
      // Dropped from the wire set either way: if the frame could not be sent
      // the socket is gone, and the next one starts with nothing subscribed.
      _onWire.removeAll(batch);
    }
  }

  Iterable<List<SubscriptionKey>> _batches(List<SubscriptionKey> keys) sync* {
    final int size = maxKeysPerFrame ?? keys.length;
    for (int start = 0; start < keys.length; start += size) {
      yield keys.sublist(start, min(start + size, keys.length));
    }
  }

  // ------------------------------------------------------------- lifecycle

  /// Opens the socket, if it is not open already.
  ///
  /// Returns once the socket is ready and the handshake has run, or once the
  /// attempt has failed and a reconnect has been scheduled — it does not throw
  /// on a failed connection, because the reconnect policy decides what happens
  /// next. Concurrent calls share one attempt.
  Future<void> connect() {
    _assertUsable();
    // An explicit connect gets a full countdown, not the tail of one.
    if (_unusedTimer != null) _armUnusedTimer();
    return _ensureConnected();
  }

  /// Drops the current socket, if any, and opens a new one at once, skipping
  /// any backoff and starting the attempt count over. Subscriptions are kept
  /// and re-sent. For "the network is back" or "the app resumed", where the
  /// old socket may be dead without knowing it.
  ///
  /// An attempt already in flight is returned rather than restarted.
  Future<void> reconnectNow() {
    _assertUsable();
    final Future<void>? pending = _opening;
    if (pending != null && !_state.isReady) return pending;
    return _recycle();
  }

  Future<void> _recycle() {
    _cancelReconnect();
    _attempt = 0;
    _failing = false;
    _opening = null;
    final int epoch = ++_epoch;
    final bool wasReady = _state.isReady;
    _closeSocket();
    if (wasReady) {
      _setState(SocketConnectionState.reconnecting);
      _emit(SocketHubEventType.disconnected);
      // The hook may have called disconnect() or dispose().
      if (_disposed || epoch != _epoch) return Future<void>.value();
    }
    return _ensureConnected();
  }

  /// Detaches the socket now and lets it close in its own time: closing a
  /// dead one can take seconds, and nothing should wait on that.
  void _closeSocket() {
    unawaited(_teardownSocket().catchError((Object error, StackTrace stack) {
      _report('Closing the socket failed', error: error, stackTrace: stack);
    }));
  }

  Future<void> _ensureConnected() {
    if (_disposed || _state.isReady) return Future<void>.value();
    final Future<void>? pending = _opening;
    if (pending != null) return pending;
    late final Future<void> attempt;
    attempt = _open().whenComplete(() {
      // disconnect() may have let a newer attempt take the slot.
      if (identical(_opening, attempt)) _opening = null;
    });
    return _opening = attempt;
  }

  /// Completes the next time the hub reaches [SocketConnectionState.ready].
  ///
  /// Returns immediately if it is ready now. Throws a [StateError] if the hub
  /// is closed, or closes while this is waiting, and a [TimeoutException] if
  /// [timeout] passes first — the hub itself is untouched by that, and keeps
  /// reconnecting.
  Future<void> whenReady({Duration? timeout}) {
    if (_state.isReady) return Future<void>.value();
    if (_state.isClosed) {
      throw StateError('This SocketChannelHub is closed.');
    }
    final Completer<void> done = Completer<void>();
    Timer? timer;
    late final StreamSubscription<SocketConnectionState> sub;
    void finish([Object? error]) {
      timer?.cancel();
      unawaited(sub.cancel());
      if (done.isCompleted) return;
      error == null ? done.complete() : done.completeError(error);
    }

    StateError closed() => StateError('The hub closed before it became ready.');
    sub = _states.stream.listen((SocketConnectionState state) {
      if (state.isReady) finish();
      if (state.isClosed) finish(closed());
    }, onDone: () => finish(closed()));
    if (timeout != null) {
      timer = Timer(timeout, () => finish(TimeoutException(null, timeout)));
    }
    return done.future;
  }

  /// Closes the socket and stops reconnecting, keeping every subscription.
  ///
  /// Streams stay open and reference counts are kept, so a later [connect]
  /// restores exactly what was subscribed before. Listeners see a gap, not a
  /// done event — which is the point: a host can drop the socket while the app
  /// is backgrounded and pick it up again on resume without rebuilding
  /// anything.
  Future<void> disconnect() async {
    _cancelReconnect();
    _attempt = 0;
    // Cleared with the socket. It guards against one dying connection
    // reporting itself twice; left set, it would swallow the failure of the
    // *next* attempt and leave the hub connecting with nothing scheduled.
    _failing = false;
    _epoch++;
    _opening = null;
    _unusedTimer?.cancel();
    _unusedTimer = null;
    // Idle before the close is awaited, so a connect() made meanwhile does not
    // see a hub that still looks ready.
    final Future<void> closing = _teardownSocket();
    if (!_disposed) _setState(SocketConnectionState.idle);
    await closing;
  }

  /// Closes the socket and every stream, for good.
  ///
  /// A disposed hub cannot be reused. Listeners get a done event.
  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    _outbox.clear();
    _deferred.clear();
    _drainTimer?.cancel();
    _drainTimer = null;
    _unusedTimer?.cancel();
    _unusedTimer = null;
    _cancelReconnect();
    await _teardownSocket();
    // A listener cancelled during the close above may have started a timer.
    _cancelLingering();
    _setState(SocketConnectionState.closed);
    await _closeStreams();
  }

  Future<void> _closeStreams() async {
    final List<StreamController<T>> controllers = _controllers.values.toList();
    _controllers.clear();
    _refCounts.clear();
    _latest.clear();
    _latestAt.clear();
    for (final StreamController<T> controller in controllers) {
      await controller.close();
    }
    await _states.close();
    await _controls.close();
    await _ignored.close();
  }

  Future<void> _open() async {
    _cancelReconnect();
    // The pending retry that would have cleared this was just cancelled.
    _failing = false;
    final int epoch = _epoch;
    _setState(
      _attempt == 0 && _state != SocketConnectionState.reconnecting
          ? SocketConnectionState.connecting
          : SocketConnectionState.reconnecting,
    );

    final Future<void> Function()? hook = beforeConnect;
    if (hook != null) {
      try {
        await hook();
      } on Object catch (error, stackTrace) {
        if (_disposed || epoch != _epoch) return;
        await _failConnection(error, stackTrace);
        return;
      }
      // disconnect() or dispose() during the hook voids this attempt.
      if (_disposed || epoch != _epoch) return;
    }

    final SocketTransport transport;
    try {
      transport = _factories[_endpointIndex]();
    } on Object catch (error, stackTrace) {
      await _failConnection(error, stackTrace);
      return;
    }
    _transport = transport;
    _onWire.clear();

    try {
      final Duration? limit = connectTimeout;
      await (limit == null ? transport.ready : transport.ready.timeout(limit));
      if (_isStale(transport)) return;

      _socketSub = transport.incoming.listen(
        _onFrame,
        onError: _onSocketError,
        onDone: _onSocketDone,
      );

      final List<SocketControl<Object?>> buffer = <SocketControl<Object?>>[];
      _handshakeBuffer = buffer;
      try {
        await codec.handshake(_Handshake<T>(this, transport));
      } finally {
        // A superseded attempt must not clear its successor's buffer.
        if (identical(_handshakeBuffer, buffer)) _handshakeBuffer = null;
      }
      if (_isStale(transport)) return;
    } on Object catch (error, stackTrace) {
      if (_isStale(transport)) return;
      if (error is TimeoutException) {
        // Closing a socket that is still opening can take as long as the open
        // itself, so the retry does not wait for it.
        _transport = null;
        unawaited(transport.close());
      }
      await _failConnection(error, stackTrace);
      return;
    }

    final bool isReconnect = _hasConnectedBefore;
    _hasConnectedBefore = true;
    _attempt = 0;
    _failing = false;
    _missedHeartbeats = 0;
    _sinceLastFrame
      ..reset()
      ..start();
    _setState(SocketConnectionState.ready);
    _metrics = _metrics.copyWith(
      connects: _metrics.connects + 1,
      reconnects: _metrics.reconnects + (isReconnect ? 1 : 0),
    );
    // Before the hook: if it disconnects, the teardown must see the timers.
    _startTimers();
    _emit(SocketHubEventType.connected);
    _reconcile(full: true);
    if (isReconnect && _onWire.isNotEmpty) {
      _emit(SocketHubEventType.resubscribed);
    }
    // Deferred frames were sent before anything now queued.
    _drainDeferred();
    _flushOutbox();
  }

  /// Whether [transport] has been superseded — the hub moved on while an await
  /// inside [_open] was in flight, so this attempt's outcome is void.
  bool _isStale(SocketTransport transport) =>
      _disposed || !identical(_transport, transport);

  Future<void> _failConnection(Object error, StackTrace stackTrace) async {
    // A dying socket reports itself more than once — an error event, then a
    // done event, then a failed send. The first one owns the reconnect.
    if (_failing || _disposed) return;
    _failing = true;
    // Read before any hook runs: onEvent may call disconnect().
    final int epoch = _epoch;
    final bool wasReady = _state.isReady;
    if (!wasReady) _endpointIndex = (_endpointIndex + 1) % _factories.length;
    _metrics = _metrics.copyWith(failures: _metrics.failures + 1);
    _report('Connection failed', error: error, stackTrace: stackTrace);
    if (wasReady) _emit(SocketHubEventType.disconnected, error: error);
    if (_disposed || epoch != _epoch) return;
    // The attempt that failed may still be stuck in its handshake; left in the
    // slot, it would swallow the retry.
    _opening = null;
    _closeSocket();

    _attempt++;
    final bool retry = _shouldReconnect(error);
    // reconnectWhen may have called disconnect() or dispose().
    if (_disposed || epoch != _epoch) return;
    final Duration? delay =
        retry ? reconnectPolicy.delayFor(_attempt, random: random) : null;
    if (delay == null) {
      _report(
        'Giving up after $_attempt attempt(s); closing every subscription.',
        error: error,
      );
      _disposed = true;
      _outbox.clear();
      _deferred.clear();
      _drainTimer?.cancel();
      _drainTimer = null;
      _unusedTimer?.cancel();
      _unusedTimer = null;
      _setState(SocketConnectionState.closed);
      for (final StreamController<T> controller in _controllers.values) {
        if (controller.hasListener) controller.addError(error, stackTrace);
      }
      await _closeStreams();
      return;
    }

    _setState(SocketConnectionState.reconnecting);
    _reconnectTimer = Timer(delay, () {
      _reconnectTimer = null;
      _failing = false;
      if (!_disposed) unawaited(_ensureConnected());
    });
    // After the timer exists, so a disconnect() from the hook cancels it.
    _emit(
      SocketHubEventType.reconnectScheduled,
      attempt: _attempt,
      delay: delay,
      error: error,
    );
  }

  bool _shouldReconnect(Object error) {
    try {
      return reconnectWhen?.call(error) ?? true;
    } on Object catch (hookError, stackTrace) {
      _report('reconnectWhen threw', error: hookError, stackTrace: stackTrace);
      return true;
    }
  }

  Future<void> _teardownSocket() async {
    _sinceLastFrame.stop();
    _heartbeatTimer?.cancel();
    _heartbeatTimer = null;
    _idleTimer?.cancel();
    _idleTimer = null;
    _ageTimer?.cancel();
    _ageTimer = null;
    final StreamSubscription<dynamic>? sub = _socketSub;
    _socketSub = null;
    _heartbeatSentAt = null;
    _cancelLingering();
    final SocketTransport? transport = _transport;
    _transport = null;
    _onWire.clear();
    await sub?.cancel();
    await transport?.close();
  }

  void _cancelLingering() {
    for (final Timer timer in _lingering.values) {
      timer.cancel();
    }
    _lingering.clear();
  }

  void _cancelReconnect() {
    _reconnectTimer?.cancel();
    _reconnectTimer = null;
  }

  void _setState(SocketConnectionState state) {
    if (_state == state) return;
    _state = state;
    if (!_states.isClosed) _states.add(state);
  }

  // -------------------------------------------------------------- keepalive

  void _startTimers() {
    _startHeartbeat();
    _startIdleWatchdog();
    final Duration? age = maxConnectionAge;
    if (age != null) _ageTimer = Timer(age, () => unawaited(_recycle()));
  }

  void _startHeartbeat() {
    final Duration? interval = heartbeatInterval;
    if (interval == null || codec.encodeHeartbeat() == null) return;

    _heartbeatTimer = Timer.periodic(interval, (_) {
      if (!_state.isReady) return;
      final int? limit = maxMissedHeartbeats;
      if (limit != null && _missedHeartbeats >= limit) {
        _declareDead('$limit heartbeats went unanswered');
        return;
      }
      final Object? frame = codec.encodeHeartbeat();
      if (frame != null && _sendRaw(frame)) {
        _missedHeartbeats++;
        // Kept from the oldest unanswered one, so a late reply is not
        // credited to a newer heartbeat.
        _heartbeatSentAt ??= _clock.elapsed;
      }
    });
  }

  /// Watches for a socket that has stopped delivering.
  ///
  /// Independent of the heartbeat: a server that needs no ping can still have
  /// its silence noticed. The check ticks twice per [idleTimeout] rather than
  /// resetting a timer on every inbound frame, which on a busy feed would mean
  /// a timer per frame — so a dead socket is caught somewhere between
  /// [idleTimeout] and one and a half times it.
  void _startIdleWatchdog() {
    final Duration? limit = idleTimeout;
    if (limit == null) return;
    final Duration period = Duration(
      microseconds: max(1, limit.inMicroseconds ~/ 2),
    );

    _idleTimer = Timer.periodic(period, (_) {
      if (!_state.isReady) return;
      if (_sinceLastFrame.elapsed <= limit) return;

      _declareDead(
        'Nothing received for $limit',
        TimeoutException('Socket idle for longer than $limit'),
      );
    });
  }

  void _declareDead(String reason, [Object? cause]) {
    _report('$reason; treating the socket as dead.');
    _metrics = _metrics.copyWith(deadConnections: _metrics.deadConnections + 1);
    _emit(SocketHubEventType.deadConnection, error: cause);
    unawaited(
      _failConnection(cause ?? TimeoutException(reason), StackTrace.current),
    );
  }

  void _emit(
    SocketHubEventType type, {
    int? attempt,
    Duration? delay,
    Object? error,
  }) {
    final SocketHubEventListener? hook = onEvent;
    if (hook == null) return;
    try {
      hook(SocketHubEvent(type, attempt: attempt, delay: delay, error: error));
    } on Object catch (hookError, stackTrace) {
      _report('onEvent hook threw', error: hookError, stackTrace: stackTrace);
    }
  }

  // ------------------------------------------------------------------ send

  /// Sends [frame] on the socket as it is, bypassing the codec.
  ///
  /// The escape hatch for a one-off the protocol needs and this package does
  /// not model. Returns false if there is no open socket to send it on.
  bool send(Object frame) {
    _assertUsable();
    if (queueOutgoing && !_state.isReady) {
      _enqueue(frame);
      return true;
    }
    final int? cap = maxSendsPerWindow;
    if (cap != null && _state.isReady) {
      if (_deferred.isNotEmpty || !_takeSlot(cap)) {
        _deferred.addLast(frame);
        _scheduleDrain();
        return true;
      }
    }
    return _sendRaw(frame);
  }

  bool _takeSlot(int cap) {
    final Duration now = _clock.elapsed;
    while (_sendTimes.isNotEmpty && now - _sendTimes.first >= sendWindow) {
      _sendTimes.removeFirst();
    }
    if (_sendTimes.length >= cap) return false;
    _sendTimes.addLast(now);
    return true;
  }

  void _scheduleDrain() {
    if (_drainTimer != null || _disposed) return;
    final Duration wait = _sendTimes.isEmpty
        ? Duration.zero
        : _sendTimes.first + sendWindow - _clock.elapsed;
    _drainTimer = Timer(wait.isNegative ? Duration.zero : wait, () {
      _drainTimer = null;
      _drainDeferred();
    });
  }

  void _drainDeferred() {
    final int? cap = maxSendsPerWindow;
    if (cap == null || _disposed || !_state.isReady) return;
    while (_deferred.isNotEmpty && _takeSlot(cap)) {
      if (!_sendRaw(_deferred.first)) break;
      _deferred.removeFirst();
    }
    if (_deferred.isNotEmpty) _scheduleDrain();
  }

  /// Sends [frame] and completes with the first control frame [isReply]
  /// accepts — a request/response call over the socket.
  ///
  /// The correlation id lives in the frame, which this package does not model:
  /// put an id in [frame] and have [isReply] compare it with the id in
  /// `SocketControl.frame`. Replies that do not match are left for everyone
  /// else on [controlFrames].
  ///
  /// Throws a [StateError] if [frame] cannot be sent (or the hub closes while
  /// waiting) and a [TimeoutException] after [timeout]. Honours
  /// [queueOutgoing]: a request made while disconnected waits for the socket.
  Future<SocketControl<Object?>> request(
    Object frame, {
    required bool Function(SocketControl<Object?> control) isReply,
    Duration timeout = const Duration(seconds: 10),
  }) =>
      _awaitReply(() => send(frame), isReply, timeout);

  Future<SocketControl<Object?>> _awaitReply(
    bool Function() transmit,
    bool Function(SocketControl<Object?> control) isReply,
    Duration timeout,
  ) async {
    // Listening before sending, so a reply that lands at once is not missed.
    final Completer<SocketControl<Object?>> reply =
        Completer<SocketControl<Object?>>();
    final StreamSubscription<SocketControl<Object?>> sub = controlFrames.listen(
      (SocketControl<Object?> control) {
        if (!reply.isCompleted && isReply(control)) reply.complete(control);
      },
      onDone: () {
        if (!reply.isCompleted) {
          reply.completeError(StateError('The hub closed before a reply.'));
        }
      },
    );
    try {
      if (!transmit()) {
        throw StateError('Cannot send the request: the hub is not connected.');
      }
      return await reply.future.timeout(timeout);
    } finally {
      await sub.cancel();
    }
  }

  /// Sends the codec's heartbeat now and completes with the time the
  /// [heartbeatReplyOp] reply took — an on-demand ping.
  ///
  /// Like the hub's own heartbeats it is not held by [maxSendsPerWindow].
  /// Replies carry no id, so one still owed to an earlier heartbeat can answer
  /// first and read as a shorter time.
  ///
  /// Throws a [StateError] if the hub is not ready or the codec has no
  /// heartbeat frame, and a [TimeoutException] after [timeout].
  Future<Duration> measureLatency({
    Duration timeout = const Duration(seconds: 10),
  }) async {
    final Object? frame = codec.encodeHeartbeat();
    if (frame == null) throw StateError('The codec has no heartbeat frame.');
    if (!_state.isReady) throw StateError('The hub is not connected.');
    final Stopwatch watch = Stopwatch()..start();
    await _awaitReply(
      () => _sendRaw(frame),
      (SocketControl<Object?> c) => c.op == heartbeatReplyOp,
      timeout,
    );
    return watch.elapsed;
  }

  void _enqueue(Object frame) {
    if (_outbox.length >= maxQueuedFrames) {
      _outbox.removeFirst();
      _metrics = _metrics.copyWith(framesDropped: _metrics.framesDropped + 1);
      _emit(SocketHubEventType.queueOverflow);
    }
    _outbox.addLast(frame);
    _metrics = _metrics.copyWith(framesQueued: _metrics.framesQueued + 1);
    if (autoConnect) unawaited(_ensureConnected());
  }

  void _flushOutbox() {
    if (_outbox.isEmpty) return;
    final int? cap = maxSendsPerWindow;
    int sent = 0;
    while (_outbox.isNotEmpty) {
      if (cap != null && (_deferred.isNotEmpty || !_takeSlot(cap))) {
        _deferred.addAll(_outbox);
        _outbox.clear();
        _scheduleDrain();
        break;
      }
      // Peeked, not popped: a failed send keeps the frame for the next socket.
      if (!_sendRaw(_outbox.first)) break;
      _outbox.removeFirst();
      sent++;
    }
    if (sent > 0) _emit(SocketHubEventType.queueFlushed, attempt: sent);
  }

  bool _sendRaw(Object frame) {
    final SocketTransport? transport = _transport;
    if (transport == null) return false;
    try {
      transport.send(frame);
      _framesSent++;
      _tap(SocketFrameDirection.outbound, frame);
      return true;
    } on Object catch (error, stackTrace) {
      _report('Send failed', error: error, stackTrace: stackTrace);
      unawaited(_failConnection(error, stackTrace));
      return false;
    }
  }

  void _tap(SocketFrameDirection direction, Object? frame) {
    final SocketFrameTap? tap = frameTap;
    if (tap == null) return;
    try {
      tap(direction, frame);
    } on Object catch (error, stackTrace) {
      _report('frameTap threw', error: error, stackTrace: stackTrace);
    }
  }

  // --------------------------------------------------------------- inbound

  void _onFrame(dynamic raw) {
    _sinceLastFrame.reset();
    _missedHeartbeats = 0;
    _framesReceived++;
    _tap(SocketFrameDirection.inbound, raw);

    final SocketDecoded<T> decoded;
    try {
      decoded = codec.decode(raw);
    } on Object catch (error, stackTrace) {
      _report(
        'Codec threw while decoding a frame',
        error: error,
        stackTrace: stackTrace,
      );
      _ignore(SocketIgnored<T>('the codec threw: $error', frame: raw));
      return;
    }

    switch (decoded) {
      case SocketPayload<T>():
        _route(decoded);
      case SocketControl<T>():
        _onControl(
          SocketControl<Object?>(
            decoded.op,
            error: decoded.error,
            frame: decoded.frame,
            keys: decoded.keys,
            reply: decoded.reply,
          ),
        );
      case SocketIgnored<T>():
        // Checked here so the string is only built when someone reads it.
        if (log != null) _report('Dropped a frame: ${decoded.reason}');
        _ignore(decoded);
    }
  }

  void _ignore(SocketIgnored<T> frame) {
    _framesIgnored++;
    if (!_ignored.isClosed) _ignored.add(frame);
  }

  void _route(SocketPayload<T> payload) {
    // The clock is only read when something can expire.
    final Duration? now =
        retainLatest && latestMaxAge != null ? _clock.elapsed : null;
    for (final SubscriptionKey key in payload.keys) {
      final StreamController<T>? controller = _controllers[key];
      // Nothing is cached for a key nobody has asked for, so a server that
      // pushes hundreds of symbols cannot grow the cache without bound.
      if (retainLatest && _refCounts.containsKey(key)) {
        _latest[key] = payload.value;
        if (now != null) _latestAt[key] = now;
      }
      if (controller != null && !controller.isClosed) {
        controller.add(payload.value);
      }
    }
  }

  void _onControl(SocketControl<Object?> control) {
    if (control.isError && log != null) {
      _report('Server reported a "${control.op}" error: ${control.error}');
    }
    final Object? reply = control.reply;
    if (reply != null) _sendRaw(reply);
    final Duration? sentAt = _heartbeatSentAt;
    if (sentAt != null && control.op == heartbeatReplyOp) {
      _heartbeatSentAt = null;
      _metrics = _metrics.copyWith(heartbeatLatency: _clock.elapsed - sentAt);
    }
    final Object? error = control.error;
    if (routeServerErrors && error != null) {
      for (final SubscriptionKey key in control.keys) {
        final StreamController<T>? controller = _controllers[key];
        if (controller != null && controller.hasListener) {
          controller.addError(SocketServerException(control.op, error, key));
        }
      }
    }
    _handshakeBuffer?.add(control);
    if (!_controls.isClosed) _controls.add(control);
  }

  void _onSocketError(Object error, StackTrace stackTrace) {
    _report('Socket error', error: error, stackTrace: stackTrace);
    unawaited(_failConnection(error, stackTrace));
  }

  void _onSocketDone() {
    if (_disposed || _transport == null) return;
    _report('The far end closed the socket.');
    final SocketTransport? transport = _transport;
    final SocketCloseDetails? details = transport is SocketCloseDetails
        ? transport as SocketCloseDetails
        : null;
    unawaited(
      _failConnection(
        SocketClosedException(
          code: details?.closeCode,
          reason: details?.closeReason,
        ),
        StackTrace.current,
      ),
    );
  }

  void _report(String message, {Object? error, StackTrace? stackTrace}) =>
      log?.call(message, error: error, stackTrace: stackTrace);

  void _assertUsable() {
    if (_disposed) {
      throw StateError('This SocketChannelHub is closed and cannot be reused.');
    }
  }
}

/// The error a hub reports when the far end closed the socket without one.
class SocketClosedException implements Exception {
  /// Creates the exception.
  const SocketClosedException({this.code, this.reason});

  /// The WebSocket close code, when the transport reported one.
  final int? code;

  /// The close reason the far end gave, when the transport reported one.
  final String? reason;

  @override
  String toString() => 'SocketClosedException: the socket was closed remotely'
      '${code == null ? '' : ' (code $code)'}'
      '${reason == null || reason!.isEmpty ? '' : ': $reason'}';
}

class _Handshake<T> implements SocketHandshake {
  _Handshake(this._hub, this._transport);

  final SocketChannelHub<T> _hub;
  final SocketTransport _transport;

  @override
  void send(Object frame) {
    if (!identical(_hub._transport, _transport)) {
      throw SocketHandshakeException('The socket went away mid-handshake.');
    }
    _transport.send(frame);
    _hub._tap(SocketFrameDirection.outbound, frame);
  }

  @override
  Stream<SocketControl<Object?>> get controlFrames => _hub.controlFrames;

  @override
  Future<SocketControl<Object?>> expect(
    String op, {
    Duration timeout = const Duration(seconds: 10),
  }) async {
    // A reply that landed before this call was buffered, so a handshake which
    // awaits something else in between does not miss its own answer.
    final List<SocketControl<Object?>> buffered =
        _hub._handshakeBuffer ?? const <SocketControl<Object?>>[];
    for (final SocketControl<Object?> control in buffered) {
      if (control.op == op) return _checked(op, control);
    }

    // Listened to and cancelled by hand: firstWhere().timeout() would leave
    // the control-frame subscription open after a timeout.
    final Completer<SocketControl<Object?>> reply =
        Completer<SocketControl<Object?>>();
    final StreamSubscription<SocketControl<Object?>> sub = controlFrames.listen(
      (SocketControl<Object?> frame) {
        if (frame.op == op && !reply.isCompleted) reply.complete(frame);
      },
      onDone: () {
        if (!reply.isCompleted) reply.completeError(StateError('closed'));
      },
    );
    final SocketControl<Object?> control;
    try {
      control = await reply.future.timeout(timeout);
    } on TimeoutException catch (error) {
      throw SocketHandshakeException(
        'No "$op" reply within $timeout',
        cause: error,
      );
    } on StateError catch (error) {
      throw SocketHandshakeException(
        'The connection ended before a "$op" reply arrived',
        cause: error,
      );
    } finally {
      await sub.cancel();
    }
    return _checked(op, control);
  }

  SocketControl<Object?> _checked(String op, SocketControl<Object?> control) {
    if (control.isError) {
      throw SocketHandshakeException(
        'The server refused "$op": ${control.error}',
        cause: control.error,
      );
    }
    return control;
  }
}

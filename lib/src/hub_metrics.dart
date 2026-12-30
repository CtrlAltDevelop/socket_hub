/// A point-in-time copy of a hub's counters; see `SocketChannelHub.metrics`.
class SocketHubMetrics {
  /// Creates a snapshot.
  const SocketHubMetrics({
    this.connects = 0,
    this.reconnects = 0,
    this.failures = 0,
    this.deadConnections = 0,
    this.framesSent = 0,
    this.framesReceived = 0,
    this.framesQueued = 0,
    this.framesDropped = 0,
    this.heartbeatLatency,
    this.framesIgnored = 0,
  });

  /// Sockets that completed their handshake.
  final int connects;

  /// Of [connects], those that followed a drop.
  final int reconnects;

  /// Connection attempts or live sockets that failed.
  final int failures;

  /// Sockets declared dead by the idle or missed-heartbeat watchdog.
  final int deadConnections;

  /// Frames handed to a transport.
  final int framesSent;

  /// Frames received from the transport.
  final int framesReceived;

  /// Frames held in the outgoing queue while disconnected.
  final int framesQueued;

  /// Queued frames discarded because the queue was full.
  final int framesDropped;

  /// Inbound frames the codec ignored or threw on.
  final int framesIgnored;

  /// How long the server took to answer the latest answered heartbeat, or
  /// null before the first answer. See `SocketChannelHub.heartbeatReplyOp`.
  final Duration? heartbeatLatency;

  /// A copy with the given counters replaced.
  SocketHubMetrics copyWith({
    int? connects,
    int? reconnects,
    int? failures,
    int? deadConnections,
    int? framesSent,
    int? framesReceived,
    int? framesQueued,
    int? framesDropped,
    Duration? heartbeatLatency,
    int? framesIgnored,
  }) =>
      SocketHubMetrics(
        connects: connects ?? this.connects,
        reconnects: reconnects ?? this.reconnects,
        failures: failures ?? this.failures,
        deadConnections: deadConnections ?? this.deadConnections,
        framesSent: framesSent ?? this.framesSent,
        framesReceived: framesReceived ?? this.framesReceived,
        framesQueued: framesQueued ?? this.framesQueued,
        framesDropped: framesDropped ?? this.framesDropped,
        heartbeatLatency: heartbeatLatency ?? this.heartbeatLatency,
        framesIgnored: framesIgnored ?? this.framesIgnored,
      );

  @override
  String toString() =>
      'SocketHubMetrics(connects: $connects, reconnects: $reconnects, '
      'failures: $failures, dead: $deadConnections, sent: $framesSent, '
      'received: $framesReceived, queued: $framesQueued, '
      'dropped: $framesDropped, ignored: $framesIgnored, '
      'latency: $heartbeatLatency)';
}

/// Which way a frame passed; see `SocketChannelHub.frameTap`.
enum SocketFrameDirection {
  /// Received from the server.
  inbound,

  /// Sent by the hub.
  outbound,
}

/// Receives each raw frame. See `SocketChannelHub.frameTap`.
typedef SocketFrameTap = void Function(
  SocketFrameDirection direction,
  Object? frame,
);

/// What a [SocketHubEvent] reports.
enum SocketHubEventType {
  /// The socket is open and the handshake finished.
  connected,

  /// A live socket was lost.
  disconnected,

  /// A reconnect was scheduled; see [SocketHubEvent.delay].
  reconnectScheduled,

  /// Live subscriptions were re-sent after a reconnect.
  resubscribed,

  /// The watchdog declared the socket dead.
  deadConnection,

  /// Queued frames were sent after connecting.
  queueFlushed,

  /// The outgoing queue overflowed and dropped its oldest frame.
  queueOverflow,
}

/// A lifecycle notification passed to `SocketChannelHub.onEvent`.
class SocketHubEvent {
  /// Creates an event.
  const SocketHubEvent(this.type, {this.attempt, this.delay, this.error});

  /// What happened.
  final SocketHubEventType type;

  /// The reconnect attempt number, where relevant.
  final int? attempt;

  /// The wait before the next attempt, for `reconnectScheduled`.
  final Duration? delay;

  /// The cause, where there is one.
  final Object? error;

  @override
  String toString() => 'SocketHubEvent($type, attempt: $attempt, '
      'delay: $delay, error: $error)';
}

/// Receives [SocketHubEvent]s. Exceptions it throws are swallowed.
typedef SocketHubEventListener = void Function(SocketHubEvent event);

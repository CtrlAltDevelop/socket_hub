# socket_hub

<p align="center">
  <a href="https://ctrlaltdev.me/socket_hub/">
    <img src="https://img.shields.io/badge/%E2%96%B6_LIVE_DEMO-Try_it_in_your_browser-0175C2?style=for-the-badge&logo=dart&logoColor=white&labelColor=0F172A" alt="Live demo: try it in your browser" height="44">
  </a>
</p>

Toggle symbols, drop the socket and watch every
subscription resume.

[![pub package](https://img.shields.io/pub/v/socket_hub.svg)](https://pub.dev/packages/socket_hub)
[![pub points](https://img.shields.io/pub/points/socket_hub)](https://pub.dev/packages/socket_hub/score)
[![pub likes](https://img.shields.io/pub/likes/socket_hub)](https://pub.dev/packages/socket_hub/score)
[![CI](https://github.com/CtrlAltDevelop/socket_hub/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/CtrlAltDevelop/socket_hub/actions/workflows/ci.yml?query=branch%3Amain)
[![license: BSD-3-Clause](https://img.shields.io/badge/license-BSD--3--Clause-blue.svg)](https://github.com/CtrlAltDevelop/socket_hub/blob/main/LICENSE)
[![live demo](https://img.shields.io/badge/demo-live-brightgreen)](https://ctrlaltdev.me/socket_hub/)
[![Dart](https://img.shields.io/badge/Dart-%5E3.4-0175C2?logo=dart&logoColor=white)](https://dart.dev)
[![last commit](https://img.shields.io/github/last-commit/CtrlAltDevelop/socket_hub/main)](https://github.com/CtrlAltDevelop/socket_hub/commits/main)

One WebSocket, many channels. A hub owns the connection and hands out **a
stream per subscription** — listening subscribes, cancelling unsubscribes, and
everything asked for in the same turn of the event loop leaves as a single
frame.

```dart
final hub = SocketChannelHub<Payload>(
  transport: () => WebSocketTransport.connect(Uri.parse('wss://…/stream')),
  codec: JsonSocketCodec<Payload>(parsers: {'ticker': Ticker.fromJson}),
);

// One frame on the wire, not three.
hub.stream(SubscriptionKey('ticker', {'symbol': 'BTCUSDT'})).listen(onTick);
hub.stream(SubscriptionKey('ticker', {'symbol': 'ETHUSDT'})).listen(onTick);
hub.stream(SubscriptionKey('trades', {'symbol': 'BTCUSDT'})).listen(onTrade);
```

Pure Dart, so it works in Flutter apps, server code and CLIs alike. Its only
dependency is `web_socket_channel`, and even that is behind an interface you can
replace.

## Why

Multiplexing one socket across a screenful of widgets is the same problem every
time, and it is always solved twice — once per feed — because the protocol
details are tangled up with the plumbing. The plumbing is what this package is:

- **Reference counting from listeners.** Two widgets watching `BTCUSDT` are one
  subscription. The last one to look away unsubscribes. There is no
  `subscribe`/`unsubscribe` pair to keep balanced by hand, so the usual bug —
  a screen that forgets to unsubscribe and leaves the socket pushing data
  nobody reads — cannot be written.
- **Batching.** Frames are reconciled once per microtask, so a screen opening
  four streams sends one frame, and a symbol switch that closes four and opens
  four sends two.
- **Reconnection that keeps its promises.** Streams survive a drop: a listener
  sees a gap in events, not a done event, and every live subscription is
  re-sent on the new socket. Reconciling from *desired versus sent* rather than
  from a queue of deltas means resubscribing is the same code path as
  subscribing.
- **A seam for tests.** The socket is an interface. `FakeTransport` and
  `MockSocketServer` drive the real hub and the real codec with no network, so
  a mock mode is a different far end rather than a second code path.

What is left — how a subscribe frame is spelled, how an inbound frame names its
channel — is a [`SocketCodec`](#the-codec). One is already written for the
`{"op": "subscribe", "args": [...]}` convention most market-data servers use.

## Install

```yaml
dependencies:
  socket_hub: ">=1.4.0 <2.0.0"
```

Requires Dart 3.4.0 or newer (Flutter 3.22.0 or newer, if you are on
Flutter). There is no `flutter` constraint in `pubspec.yaml`, so the package
still resolves in server and CLI projects with no Flutter SDK installed.

## Subscriptions

A [`SubscriptionKey`] is a channel plus the arguments that narrow it. Two keys
with the same channel and arguments are the same subscription, whoever asked
for them and in whatever order the arguments were written.

```dart
SubscriptionKey('ticker', {'symbol': 'BTCUSDT'});
SubscriptionKey('candle', {'symbol': 'BTCUSDT', 'interval': '15m'});
SubscriptionKey('account_orders');                // no arguments
```

Null values are dropped, so an optional argument needs no conditional at the
call site:

```dart
SubscriptionKey('ticker', {'symbol': symbol, 'interval': interval});
```

Keys are cheap value objects — build them where you need them rather than
caching them. A small helper per channel keeps the strings in one place:

```dart
enum Channel {
  ticker('ticker'),
  candle('candle');

  const Channel(this.wire);
  final String wire;

  SubscriptionKey of({String? symbol, String? interval}) =>
      SubscriptionKey(wire, {'symbol': symbol, 'interval': interval});
}

hub.stream(Channel.candle.of(symbol: 'BTCUSDT', interval: '1h'));
```

### Listening is subscribing

```dart
final sub = hub.stream(Channel.ticker.of(symbol: 'BTCUSDT')).listen(onTick);
// …
await sub.cancel();     // unsubscribes, if nothing else is listening
```

Calling `stream` before the socket is open is fine: the subscription is
remembered and sent as soon as one is ready.

### Holding one open with nothing listening

For the case where the data has to keep flowing while no widget is watching —
priming a cache, holding a symbol across a page transition — take a lease:

```dart
final lease = hub.subscribeAll([
  Channel.ticker.of(symbol: 'BTCUSDT'),
  Channel.candle.of(symbol: 'BTCUSDT', interval: '15m'),
]);
// …later
lease.close();
```

A lease and a listener both count, so a leased key with two listeners is one
wire subscription and a reference count of three.

### The last value

With `retainLatest: true`, the most recent payload per subscription is kept and
handed to each new listener straight away, so a widget built between two ticks
does not sit empty until the next one:

```dart
final hub = SocketChannelHub<Payload>(
  transport: …,
  codec: …,
  retainLatest: true,
);

hub.latest(Channel.ticker.of(symbol: 'BTCUSDT'));   // or read it directly
```

`latest` returns null both for a key with nothing retained and for one whose
retained payload *is* null, which a nullable payload type allows;
`hasLatest(key)` tells the two apart. A retained null is replayed to a new
listener like any other value.

Nothing is cached for a key no caller holds, so a server that pushes hundreds
of symbols cannot grow the cache without bound.

## The codec

`SocketCodec` is the whole protocol: three methods to translate frames, and an
optional handshake.

| Member | What it does |
| --- | --- |
| `encodeSubscribe(keys)` | The frame that subscribes to `keys`. Never empty, and already batched |
| `encodeUnsubscribe(keys)` | The frame that unsubscribes. Same |
| `decode(frame)` | Reads one inbound frame into a `SocketPayload`, a `SocketControl`, or a `SocketIgnored` |
| `handshake(socket)` | Runs after the socket opens, before any subscription. Defaults to nothing |
| `encodeHeartbeat()` | The keepalive frame, or null |

`decode` must not throw — return `SocketIgnored` for anything unexpected. A
codec that throws anyway is treated as having ignored the frame.

### The ready-made one

`JsonSocketCodec` speaks the convention most exchange sockets use. Give it a
parser per channel and it handles both directions:

```dart
final codec = JsonSocketCodec<Payload>(
  parsers: {
    'ticker': Ticker.fromJson,
    'candle': Candle.fromJson,
    'account_orders': Order.fromJson,
  },
  channelKeyFields: {'candle': {'symbol', 'interval'}},
  fanOutChannels: {'account_orders'},
  heartbeatFrame: {'op': 'ping'},
);
```

Outbound it writes `{"op":"subscribe","args":[{"channel":…,…}]}`. Inbound it
reads a data frame's key fields from the top level, from a nested `args` map,
or from inside `data` — whichever carries them, which covers all three shapes
in the wild:

```json
{"channel":"ticker","symbol":"BTCUSDT","data":{"last":"64000"}}
{"channel":"candle","symbol":"BTCUSDT","data":{"interval":"15m","close":"1"}}
{"action":"update","args":{"channel":"quote","asset":"BTC","pair":"USDT"},
 "data":{"rate":"64000"}}
```

A frame carrying `op` is control rather than data. Every field name is
configurable — `opField`, `channelField`, `dataField`, `argsField`,
`errorField`, `subscribeOp`, `unsubscribeOp` — for a server that spells them
its own way.

Two escape hatches cover servers that do not fit that split. `controlOps` names
the `op` values that actually mean control, so a server which stamps an `op` on
its data frames too still routes them as data. `errorReader` replaces the
`errorField` lookup for one that reports failure some other way:

```dart
JsonSocketCodec<Payload>(
  parsers: {'ticker': Ticker.fromJson},
  controlOps: {'subscribe', 'unsubscribe', 'login', 'pong'},
  errorReader: (frame) => frame['success'] == false ? frame['msg'] : null,
);
```

| Parameter | Default | Meaning |
| --- | --- | --- |
| `parsers` | — | Channel to payload parser. A channel with no parser is ignored, so subscribing to a subset needs no filtering |
| `keyFields` | `{'symbol'}` | The frame fields that, with the channel, identify a subscription |
| `channelKeyFields` | `{}` | Per-channel override of `keyFields` |
| `fanOutChannels` | `{}` | Channels also routed to the bare channel key — see below |
| `heartbeatFrame` | null | The keepalive frame |

### Fanning one frame out

An account update arrives for one symbol, but a portfolio screen wants all of
them. Return both keys and the hub routes the payload twice:

```dart
fanOutChannels: {'account_orders'},

hub.stream(SubscriptionKey('account_orders', {'symbol': 'BTCUSDT'}));  // one
hub.stream(SubscriptionKey('account_orders'));                         // all
```

In a codec of your own, that is just a longer `keys` list:

```dart
return SocketPayload(order, keys: [
  SubscriptionKey('account_orders', {'symbol': symbol}),
  SubscriptionKey('account_orders'),
]);
```

### Logging in first

Private channels usually sit behind a login, and subscribing before it lands is
rejected. Override `handshake`: it runs after the socket opens and *before* any
subscription frame, so the ordering is guaranteed rather than hoped for.

```dart
@override
Future<void> handshake(SocketHandshake socket) async {
  final token = await readToken();
  if (token == null) return;                 // public channels only
  socket.send(jsonEncode({'op': 'login', 'token': token}));
  await socket.expect('login');              // throws if the server refuses
}
```

Throwing — including `expect` timing out — fails the connection attempt and
hands it to the reconnect policy, which is the behaviour you want for an
expired token: the next attempt reads a fresh one.

Call `expect` in the same turn as the `send` it answers, or rely on the buffer:
replies that arrive during the handshake are held, so `expect` finds one that
has already landed.

## Reconnecting

A dropped socket is reopened on a backoff, and every live subscription is
re-sent once it is ready. Streams stay open throughout.

```dart
reconnectPolicy: const ReconnectPolicy(),                  // the default
reconnectPolicy: const ReconnectPolicy(maxAttempts: 5),
reconnectPolicy: const ReconnectPolicy.none(),             // never retry
```

| Field | Default | Meaning |
| --- | --- | --- |
| `initialDelay` | 500 ms | The wait before the first attempt |
| `maxDelay` | 30 s | The ceiling, however many have failed |
| `factor` | `2` | What each attempt multiplies the delay by. `1` is a fixed delay |
| `jitter` | `0.2` | Fraction to randomise each delay by, so a fleet dropped together does not return in lockstep |
| `maxAttempts` | null | How many tries before giving up. Null retries forever |

When the policy does give up, each open stream receives the last connection
error and then closes, and the hub moves to `closed` for good. With the default
policy that never happens.

### Watching the connection

```dart
hub.connectionStates.listen((state) => banner.visible = !state.isReady);
```

| `SocketConnectionState` | Meaning |
| --- | --- |
| `idle` | No socket, none being opened. The state a hub starts in, and returns to after `disconnect()` |
| `connecting` | Opening, or running the handshake. Subscriptions asked for now are held and sent when it is ready |
| `ready` | Open, handshake done, subscriptions live |
| `reconnecting` | Dropped; a retry is scheduled |
| `closed` | Disposed, or the policy ran out of attempts. Terminal |

`controlFrames` carries every control frame the codec reported — a rejected
subscribe, an expired session — for trouble a subscription stream cannot show.

### Keepalive

Servers that drop idle connections need a ping, and a socket that has silently
died looks exactly like a quiet one until you ask:

```dart
final hub = SocketChannelHub<Payload>(
  transport: …,
  codec: …,                              // with an encodeHeartbeat frame
  heartbeatInterval: const Duration(seconds: 20),
  idleTimeout: const Duration(seconds: 60),
);
```

`heartbeatInterval` sends the codec's heartbeat frame on a timer.
`idleTimeout` treats a socket that has delivered nothing for that long as dead
and reconnects it. Both are off by default, and independent of one another — a
protocol that needs no ping can still set `idleTimeout` alone, and the silence
is noticed somewhere between that timeout and one and a half times it.

### Dead-connection detection

`maxMissedHeartbeats` counts heartbeats sent with nothing received since, and
reconnects at the limit — a dead link is noticed in about
`heartbeatInterval * maxMissedHeartbeats`, without waiting for `idleTimeout`.

### Backoff jitter

`ReconnectPolicy(jitterMode: JitterMode.full)` waits a uniform time between
zero and the backoff delay; `JitterMode.equal` keeps at least half of it. The
default, `JitterMode.symmetric`, is the existing plus-or-minus `jitter`.

### Queueing while disconnected

```dart
final hub = SocketChannelHub<Payload>(
  transport: …, codec: …,
  queueOutgoing: true,   // send() holds frames while not ready
  maxQueuedFrames: 100,  // oldest dropped past this
);
hub.send(orderFrame);    // true: sent, or queued and sent on reconnect
```

Queued frames go out in order after subscriptions are re-sent. The queue is
cleared on `dispose()`. With `queueOutgoing` off, `send` returns false when
the socket is down, as before.

### Request/response

```dart
final reply = await hub.request(
  '{"op":"getOrder","id":"42"}',
  isReply: (c) => (c.frame as Map)['id'] == '42',
  timeout: const Duration(seconds: 5),
);
```

The correlation id lives in your frame; `isReply` picks the matching control
frame. Throws `TimeoutException` on no reply and `StateError` if the frame
cannot be sent.

### Stale retained payloads

`latestMaxAge: Duration(seconds: 30)` (with `retainLatest`) stops replaying a
payload older than that to a new listener.

### Refreshing a token before connecting

`beforeConnect: () async => token = await refresh()` runs before every attempt;
if it throws, the attempt fails and the reconnect policy takes over.

### Endpoint failover

`fallbackTransports: [backupA, backupB]` — each failed connection attempt moves
to the next endpoint (wrapping); a drop of an open socket retries the same one
first.

### Send rate limit

`maxSendsPerWindow: 10, sendWindow: Duration(seconds: 1)` holds `send()` frames
past the cap and releases them in order, never dropping. Subscription and
heartbeat frames are not limited. `deferredFrameCount` shows the backlog.

### Metrics and hooks

`hub.metrics` is an immutable `SocketHubMetrics` snapshot (connects,
reconnects, failures, dead connections, frames sent/received/queued/dropped).
`onEvent` receives a `SocketHubEvent` for connect, disconnect, scheduled
reconnect, resubscribe, dead connection, queue flush and queue overflow.
Exceptions thrown by the hook are swallowed and logged.

### Backgrounding

`disconnect()` closes the socket and stops retrying but keeps every
subscription and stream, so `connect()` restores exactly what was there:

```dart
// AppLifecycleState.paused
await hub.disconnect();
// AppLifecycleState.resumed
await hub.connect();
```

`dispose()` is the other one: it closes the streams too, and the hub cannot be
reused.

### Connection limits and server quirks

- `connectTimeout` fails an attempt whose socket does not open in time.
- `maxKeysPerFrame` splits large batches for servers that cap `args`.
- `unsubscribeLinger` keeps a subscription on the wire for a while after its
  last caller leaves, so switching back costs no frames.
- `hub.refresh(key)` unsubscribes and resubscribes a live key, for a new
  snapshot.
- `hub.stream(key, throttle: const Duration(milliseconds: 250))` delivers at
  most one payload per window to that listener, always the newest.
- `routeServerErrors: true` puts a `SocketServerException` on the stream of
  the key a server error names (`SocketControl.keys`). Listen with `onError`.
- `JsonSocketCodec(pingReply: (f) => f['op'] == 'ping' ? {'op': 'pong'} : null)`
  answers server pings. A custom codec sets `SocketControl.reply`.
- `metrics.heartbeatLatency` is the time to the reply whose op is
  `heartbeatReplyOp` (default `pong`).
- `SocketClosedException` carries `code` and `reason` when the transport
  implements `SocketCloseDetails`, as `WebSocketTransport` does.

### One-shot, merged and changing subscriptions

```dart
// One payload, then unsubscribe.
final ticker = await hub.first(key, timeout: const Duration(seconds: 5));

// Several keys on one stream, each event tagged with its key.
hub.streamAll([btc, eth]).listen((e) => print('${e.key}: ${e.value}'));

// A set that changes: only the difference goes on the wire.
final visible = hub.group([btc, eth]);
visible.replace([eth, sol]);   // unsubscribes btc, subscribes sol
visible.close();

// Paint a REST snapshot before the feed catches up (held keys only).
hub.inject(btc, snapshot);
```

### Controlling the connection

- `hub.reconnectNow()` skips any backoff and replaces the socket, keeping
  subscriptions. Call it when the network returns or the app resumes.
- `maxConnectionAge: const Duration(hours: 23)` replaces a ready socket before
  the server drops it for being old.
- `disconnectWhenUnused: const Duration(seconds: 30)` closes the socket once
  nothing has been subscribed for that long; the next subscription reopens it.
- `reconnectWhen` gives up on errors a retry cannot fix:

```dart
reconnectWhen: (error) =>
    !(error is SocketClosedException && error.code == 1008),
```

### Debugging

- `frameTap: (direction, frame) => ...` sees every raw frame both ways. Frames
  may carry credentials, so think before logging them.
- `hub.ignoredFrames` carries what the codec could not route, with the reason;
  `metrics.framesIgnored` counts them.
- `await hub.measureLatency()` sends the heartbeat now and times the reply.

For servers that gzip each message, on `dart:io` platforms (not the web):

```dart
import 'package:socket_hub/socket_hub_gzip.dart';

transport: () => GzipTransport(
  WebSocketTransport.connect(url),
  maxDecodedBytes: 4 * 1024 * 1024,
),
```

## The hub

| Parameter | Default | Meaning |
| --- | --- | --- |
| `transport` | — | Opens a socket. Called once per attempt, so each reconnect gets a fresh one |
| `codec` | — | The protocol |
| `reconnectPolicy` | exponential | See above |
| `retainLatest` | `false` | Keep and replay the last payload per subscription |
| `latestMaxAge` | null | Discard a retained payload older than this instead of replaying it |
| `beforeConnect` | null | Async hook awaited before every connection attempt |
| `fallbackTransports` | `[]` | Extra endpoints tried in rotation after failed attempts |
| `maxSendsPerWindow` / `sendWindow` | null / 1s | Cap on `send()` frames per window; excess is deferred |
| `connectTimeout` | null | How long a socket may take to open |
| `maxKeysPerFrame` | null | Split subscribe and unsubscribe batches past this size |
| `unsubscribeLinger` | null | Delay before unsubscribing a key nobody wants |
| `routeServerErrors` | `false` | Deliver server errors to the named key's stream |
| `heartbeatReplyOp` | `pong` | The control op that answers a heartbeat |
| `maxConnectionAge` | null | Replace a ready socket after this long |
| `disconnectWhenUnused` | null | Close the socket this long after the last subscription goes |
| `reconnectWhen` | null | Return false to give up on an error |
| `frameTap` | null | Sees every raw frame in and out |
| `autoConnect` | `true` | Whether the first subscription opens the socket on its own |
| `heartbeatInterval` | null | How often to send the codec's heartbeat |
| `idleTimeout` | null | How long a silent socket may stay open |
| `log` | null | Where the hub reports what it is doing |
| `random` | null | The source of backoff jitter. Seed it to make a test reproducible |

| Member | What it does |
| --- | --- |
| `refresh(key)` | Resubscribes a live key for a new snapshot |
| `stream(key)` | The payloads for `key`. Listening subscribes, cancelling unsubscribes |
| `subscribe(key)` / `subscribeAll(keys)` | A lease holding subscriptions open with no listener |
| `connect()` / `disconnect()` / `dispose()` | Lifecycle. `connect` does not throw on a failed attempt |
| `whenReady({timeout})` | Completes the next time the hub is ready; throws a `TimeoutException` if `timeout` passes first, leaving the hub reconnecting |
| `connectionState` / `connectionStates` | Where it is now, and every change |
| `watchConnectionState()` | The current state, then every change — for a UI that builds mid-session |
| `controlFrames` | Control frames the codec reported |
| `activeSubscriptions` / `wireSubscriptions` | What callers want, and what the server has been told |
| `refCount(key)` / `latest(key)` / `hasLatest(key)` | Diagnostics, and the retained payload |
| `send(frame)` | Sends a raw frame, bypassing the codec |
| `first(key, {timeout})` | The next payload for `key`, then releases it |
| `streamAll(keys)` | Several keys on one stream, tagged |
| `group([keys])` | A changeable set of held subscriptions |
| `inject(key, value)` | Delivers a local payload to a held key |
| `reconnectNow()` | Replaces the socket at once |
| `measureLatency({timeout})` | Times a heartbeat round trip |
| `ignoredFrames` | Frames that could not be routed |

## Testing against it

`package:socket_hub/socket_hub_testing.dart` has the two pieces that
make a hub testable without a server.

**`FakeTransport`** is a socket with nothing behind it. Everything the far end
would do is a method call, and everything the hub sends is recorded:

```dart
final transport = FakeTransport();
final hub = SocketChannelHub<Payload>(transport: () => transport, codec: codec);

hub.stream(SubscriptionKey('ticker', {'symbol': 'BTC'})).listen(events.add);
await hub.whenReady();
expect(transport.sent.single, contains('"channel":"ticker"'));

transport.emit('{"channel":"ticker","symbol":"BTC","data":{"last":1}}');
await transport.closeByPeer();          // watch the hub come back
transport.emitError(StateError('rude'));
```

**`MockSocketServer`** goes one further: it reads the subscribe frames the hub
sends and pushes generated payloads back for whatever is subscribed. The hub,
the codec and the app's wiring are all the real ones — only the far end is
invented, which is what makes it usable as a mock mode and not just a test
double.

```dart
final server = MockSocketServer(
  tick: const Duration(days: 1),         // driven by pump(), not a clock
  build: (key, tick) => switch (key.channel) {
    'ticker' => {'symbol': key.args['symbol'], 'last': 64000 + tick},
    _ => null,                           // nothing to say on this channel
  },
);
final hub = SocketChannelHub<Payload>(transport: server.open, codec: codec);

await hub.whenReady();
server.pump();                           // one round of payloads
expect(server.subscriptions, hasLength(1));
```

`server.drop(code: 1012)` hangs up, and `rejectWhen` refuses chosen keys with
an error frame, for testing `routeServerErrors`.

Leave `tick` long in tests and call `pump()`, rather than sleeping. In a mock
mode, set it to the cadence you want and let it run.

## Example

A market-data socket end to end — login handshake, four channels, a fan-out, a
dropped socket that comes back — is in
[`example/socket_hub_example.dart`](example/socket_hub_example.dart).
It runs as it stands, with no network:

```bash
dart run example/socket_hub_example.dart
```

A Flutter web demo — toggle symbols, drop the socket, watch it resume — is
live at <https://ctrlaltdev.me/socket_hub/>, source in
[`example/demo`](example/demo). Run it locally with
`cd example/demo && flutter run -d chrome`.

## Contributing

Issues and pull requests are welcome on
[GitHub](https://github.com/CtrlAltDevelop/socket_hub). CI runs formatting,
analysis, the test suite, the example and `pana` on current stable — the shared
gate in
[CtrlAltDevelop/ci-workflows](https://github.com/CtrlAltDevelop/ci-workflows) —
so these three commands are what to run first:

```bash
dart format . && dart analyze --fatal-infos && dart test
```

## Licence

BSD-3-Clause — see [LICENSE](LICENSE).

[`SubscriptionKey`]: https://pub.dev/documentation/socket_hub/latest/socket_hub/SubscriptionKey-class.html

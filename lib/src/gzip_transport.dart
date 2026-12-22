import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'transport.dart';

/// A [SocketTransport] that inflates gzip-compressed inbound frames before the
/// codec sees them, for servers that compress each message.
///
/// A binary frame starting with the gzip magic bytes is decompressed and
/// decoded as UTF-8 text. Every other frame, and everything sent, passes
/// through untouched. A frame that fails to decompress is a socket error, so
/// the hub reconnects.
///
/// Uses `dart:io`, so it lives in `package:socket_hub/socket_hub_gzip.dart`
/// and is not available on the web.
///
/// ```dart
/// transport: () => GzipTransport(WebSocketTransport.connect(url)),
/// ```
class GzipTransport implements SocketTransport, SocketCloseDetails {
  /// Wraps [inner].
  ///
  /// [maxDecodedBytes] rejects a frame that inflates past that many bytes with
  /// a [SocketFrameTooLargeException], which guards against a tiny frame
  /// expanding into gigabytes. Null accepts any size.
  GzipTransport(this.inner, {this.maxDecodedBytes});

  /// The transport that does the talking.
  final SocketTransport inner;

  /// The most bytes one frame may inflate to, or null for no limit.
  final int? maxDecodedBytes;

  @override
  Stream<dynamic> get incoming => inner.incoming.map(_inflate);

  @override
  Future<void> get ready => inner.ready;

  @override
  void send(Object data) => inner.send(data);

  @override
  Future<void> close() => inner.close();

  @override
  int? get closeCode => switch (inner) {
        final SocketCloseDetails details => details.closeCode,
        _ => null,
      };

  @override
  String? get closeReason => switch (inner) {
        final SocketCloseDetails details => details.closeReason,
        _ => null,
      };

  dynamic _inflate(dynamic frame) {
    if (frame is! List<int> ||
        frame.length < 2 ||
        frame[0] != 0x1f ||
        frame[1] != 0x8b) {
      return frame;
    }
    final _BoundedSink sink = _BoundedSink(maxDecodedBytes);
    gzip.decoder.startChunkedConversion(sink)
      ..add(frame)
      ..close();
    return utf8.decode(sink.bytes.takeBytes());
  }
}

class _BoundedSink implements Sink<List<int>> {
  _BoundedSink(this.limit);

  final int? limit;
  final BytesBuilder bytes = BytesBuilder(copy: false);

  @override
  void add(List<int> chunk) {
    bytes.add(chunk);
    final int? max = limit;
    if (max != null && bytes.length > max) {
      throw SocketFrameTooLargeException(bytes.length, max);
    }
  }

  @override
  void close() {}
}

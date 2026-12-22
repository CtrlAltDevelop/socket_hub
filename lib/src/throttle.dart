import 'dart:async';

/// Passes values to [emit] at most once per [window], keeping only the newest
/// of those that arrive in between.
class Throttle<T> {
  /// Creates a throttle over [emit].
  Throttle(this.window, this.emit);

  /// The shortest gap between two emitted values.
  final Duration window;

  /// Receives the values that get through.
  final void Function(T value) emit;

  Timer? _timer;
  T? _pending;
  bool _hasPending = false;

  /// Emits [value] now, or holds it until the window ends.
  void add(T value) {
    if (_timer != null) {
      _pending = value;
      _hasPending = true;
      return;
    }
    emit(value);
    _arm();
  }

  /// Emits the held value, if any, without waiting.
  void flush() {
    if (!_hasPending) return;
    final T value = _pending as T;
    _hasPending = false;
    _pending = null;
    emit(value);
  }

  /// Drops the held value and stops the timer.
  void cancel() {
    _timer?.cancel();
    _timer = null;
    _hasPending = false;
    _pending = null;
  }

  void _arm() {
    _timer = Timer(window, () {
      _timer = null;
      if (!_hasPending) return;
      flush();
      _arm();
    });
  }
}

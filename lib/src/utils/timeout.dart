import 'dart:async';

/// Waits up to [timeout] for [future], then throws a [TimeoutException].
///
/// A value that [future] delivers later goes to [release]. [onGiveUp] gets
/// the future of that release, which never fails.
Future<T> timeoutReleasingLate<T>(
  Future<T> future,
  Duration timeout, {
  required FutureOr<void> Function(T value) release,
  String message = 'Future not completed',
  void Function(Future<void> released)? onGiveUp,
}) {
  return future.timeout(
    timeout,
    onTimeout: () {
      final released = future
          .then(release)
          .then<void>((_) {}, onError: (Object _) {});
      onGiveUp?.call(released);
      throw TimeoutException(message, timeout);
    },
  );
}

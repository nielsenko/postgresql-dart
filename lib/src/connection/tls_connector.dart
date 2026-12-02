import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:charcode/ascii.dart';

import '../../postgres.dart';

/// A function that opens the connection for
/// [ConnectionSettings.tlsConnector].
typedef TlsConnector = Future<Socket> Function(TlsConnectorContext context);

/// One connection attempt of a [TlsConnector].
///
/// The connector connects to [host] and [port] and completes a TLS handshake
/// that honors [sslMode]. The server expects an SSLRequest first, which
/// [requestSsl] sends. Postgres 17 and later also accept a handshake without
/// one, if it offers the `postgresql` ALPN protocol.
///
/// ```dart
/// Future<Socket> connect(TlsConnectorContext context) async {
///   final socket = await Socket.connect(
///     context.host,
///     context.port,
///     timeout: context.timeout,
///   );
///   await context.requestSsl(socket);
///   return SecureSocket.secure(
///     socket,
///     host: context.host,
///     onBadCertificate: context.sslMode.ignoreCertificateIssues
///         ? (_) => true
///         : (c) => throw BadCertificateException(c),
///   );
/// }
/// ```
///
/// The package treats the socket like one it secured itself, without
/// checking that it is encrypted:
///
/// - It sends a clear text password only over a [SecureSocket], which a
///   native TLS socket can implement.
/// - It sets TCP_NODELAY and [ConnectionSettings.keepAlive] on a TCP socket.
///   A socket without them can throw an [UnsupportedError] from `address`,
///   `setOption` and `setRawOption`.
/// - The connector's errors reach the caller unchanged. The built-in TLS
///   throws a [BadCertificateException] for a rejected certificate.
///
/// The connector also opens the connection that cancels a running statement.
final class TlsConnectorContext {
  final String host;
  final int port;

  /// The TLS mode to honor, never [SslMode.disable].
  final SslMode sslMode;

  /// The time the package waits for the socket.
  final Duration timeout;

  /// A future that completes when the package gives up waiting for the
  /// socket.
  ///
  /// The package destroys a socket returned after that. The connector
  /// releases anything else it holds.
  final Future<void> abandoned;

  TlsConnectorContext({
    required this.host,
    required this.port,
    required this.sslMode,
    required this.timeout,
    required this.abandoned,
  });

  /// Sends an SSLRequest over [socket] and waits for the server to accept it.
  ///
  /// Throws the built-in TLS's [PgException] if the server refuses, and a
  /// [TimeoutException] after [timeout] or when [abandoned] completes.
  /// Destroys [socket] on failure. Afterwards only [SecureSocket.secure] can
  /// use [socket].
  Future<void> requestSsl(Socket socket) =>
      negotiateSsl(socket, timeout, abandoned: abandoned);
}

/// Sends an SSLRequest over [socket] and waits up to [timeout], or until
/// [abandoned] completes, for the server to accept it.
///
/// Returns the paused subscription that read the answer. Destroys [socket]
/// on failure.
Future<StreamSubscription<Uint8List>> negotiateSsl(
  Socket socket,
  Duration timeout, {
  Future<void>? abandoned,
}) async {
  final answer = Completer<int>();
  unawaited(
    abandoned?.then((_) {
      if (!answer.isCompleted) {
        answer.completeError(
          TimeoutException('TLS connection timed out', timeout),
        );
      }
    }),
  );
  // ignore: cancel_subscriptions
  final subscription = socket.listen(
    (data) {
      if (answer.isCompleted) {
        return;
      }
      if (data.length != 1) {
        answer.completeError(
          PgException(
            'Could not initialize SSL connection, received unknown byte stream.',
          ),
        );
        return;
      }
      answer.complete(data.first);
    },
    onDone: () {
      if (!answer.isCompleted) {
        answer.completeError(
          PgException(
            'Could not initialize SSL connection, connection closed during handshake.',
          ),
        );
      }
    },
    onError: (Object error, StackTrace stackTrace) {
      if (!answer.isCompleted) {
        answer.completeError(error, stackTrace);
      }
    },
  );
  try {
    socket.add(
      (ByteData(8)
            ..setUint32(0, 8)
            ..setUint32(4, 80877103))
          .buffer
          .asUint8List(),
    );
    if (await answer.future.timeout(timeout) != $S) {
      throw PgException(
        'Server does not support SSL, but it was required (default configuration). '
        'To disable secure connections, use `ConnectionSettings(sslMode: SslMode.disable)`.',
      );
    }
    return subscription..pause();
  } catch (_) {
    socket.destroy();
    unawaited(subscription.cancel());
    rethrow;
  }
}

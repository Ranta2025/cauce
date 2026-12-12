// The HTTP seam: SyncClient talks to a function, not to a socket. The host app already owns
// authentication, proxies and retries, and a test needs no server, so the client never reaches for
// `dart:io` itself.

import 'dart:convert';
import 'dart:io';

/// Transport performs one HTTP request and reports what came back.
///
/// It is a function type on purpose: a caller can inject anything — a fake in a test, a wrapper
/// that adds the session token, a replay of a recorded exchange — without implementing a class.
typedef Transport = Future<TransportResponse> Function(
  String method,
  Uri uri,
  Map<String, String> headers,
  String? body,
);

/// TransportResponse is the status and body of one request.
///
/// The status is carried as data instead of being an exception so the client owns the single
/// decision of what a non-2xx answer means, and so an error envelope can be read before it becomes
/// a [SyncHttpException].
class TransportResponse {
  final int status;

  /// The response body as text. It is not decoded here: a non-JSON answer still has a status worth
  /// reporting.
  final String body;

  const TransportResponse({required this.status, required this.body});

  /// isSuccess reports a 2xx status.
  bool get isSuccess => status >= 200 && status < 300;

  @override
  String toString() => 'TransportResponse(status: $status, body: $body)';
}

/// HttpClientTransport is the production [Transport], over `dart:io`'s [HttpClient].
class HttpClientTransport {
  final HttpClient _client;

  HttpClientTransport() : _client = HttpClient();

  /// call performs the request.
  Future<TransportResponse> call(
    String method,
    Uri uri,
    Map<String, String> headers,
    String? body,
  ) async {
    final request = await _client.openUrl(method, uri);
    headers.forEach(request.headers.set);
    if (body != null) {
      request.write(body);
    }

    final response = await request.close();
    // Malformed UTF-8 is what a proxy error page may be, and it must still become a non-2xx answer
    // with its status, not a decode failure that hides the status.
    final text = await response
        .transform(const Utf8Decoder(allowMalformed: true))
        .join();
    return TransportResponse(status: response.statusCode, body: text);
  }

  /// close releases this transport's connections. The host app calls it when it is done with the
  /// client, for example in `dispose`.
  void close() => _client.close(force: true);
}

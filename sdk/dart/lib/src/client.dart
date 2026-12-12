// SyncClient is the HTTP half of the protocol: it moves batches of operations to and from the
// endpoints syncapi serves, and it decides nothing else. Ordering, idempotency and tenant scoping
// are the server's job; a client that second-guessed them would have a second, untested authority.

import 'dart:convert';

import 'op.dart';
import 'transport.dart';

/// AcceptedOp is one operation the log stored, with the sequence it was given.
class AcceptedOp {
  final String opId;

  /// The sequence the log assigned, or the original one for a known op_id.
  final int seq;

  const AcceptedOp({required this.opId, required this.seq});

  @override
  String toString() => 'AcceptedOp(opId: $opId, seq: $seq)';
}

/// RejectedOp is one operation the log refused. Its reason is data the caller decides about.
class RejectedOp {
  final String opId;

  /// "replica_mismatch" or "invalid_operation".
  final String reason;

  /// Why this version cannot apply the operation, when the server says so.
  final String? detail;

  const RejectedOp({required this.opId, required this.reason, this.detail});

  @override
  String toString() => 'RejectedOp(opId: $opId, reason: $reason, detail: $detail)';
}

/// PushResult answers a push: every operation is answered on its own.
class PushResult {
  final List<AcceptedOp> accepted;
  final List<RejectedOp> rejected;

  /// How far the tenant log reaches after the push. Informational: never use it as the next since.
  final int head;

  const PushResult({required this.accepted, required this.rejected, required this.head});
}

/// PullResult is one page of the delta, plus the cursor the next pull continues from.
class PullResult {
  final List<StoredOp> ops;

  /// Where the next pull continues from: the server's answer, never a local guess.
  final int cursor;

  const PullResult({required this.ops, required this.cursor});
}

/// SyncHttpException is a non-2xx answer, carrying the code and message from the server envelope.
class SyncHttpException implements Exception {
  final int status;

  /// "unauthorized", "bad_request", "not_found", "method_not_allowed" or "internal".
  final String code;

  /// The server's message, or "HTTP <status>" when the answer carried no envelope.
  final String message;

  const SyncHttpException(this.status, this.code, this.message);

  @override
  String toString() => 'SyncHttpException: $message';
}

/// SyncClient pushes this replica's operations and pulls the delta, over an injected [Transport].
class SyncClient {
  final String _baseUrl;
  final String _replicaId;
  final Transport _transport;

  /// baseUrl is the backend's root, for example "https://salon.example.com". replicaId is this
  /// device's id, carried by every operation it pushes.
  SyncClient({
    required String baseUrl,
    required String replicaId,
    required Transport transport,
  })  : _baseUrl = baseUrl,
        _replicaId = replicaId,
        _transport = transport;

  /// push sends this replica's pending operations and returns what the log did with each one.
  ///
  /// A rejection is a value, not a failure: the batch was answered, so one unusable operation must
  /// not hide the answer for the rest. Only a transport failure or a non-2xx answer throws.
  Future<PushResult> push(List<Op> ops) async {
    // The body is assembled from encodeOp so the operations travel in the same bytes the Go side
    // produces, instead of whatever key order a Dart map happened to have.
    final body = '{"replica_id":${jsonEncode(_replicaId)},"ops":[${ops.map(encodeOp).join(',')}]}';

    final response = await _transport(
      'POST',
      _url('/v1/sync/push'),
      const {'content-type': 'application/json'},
      body,
    );

    return _pushResult(_read(response));
  }

  /// pull reads the operations after [since] and returns the server's cursor unchanged.
  ///
  /// The cursor is deliberately not derived from the operations or from the tenant head: a page cut
  /// short by [limit] would otherwise advance past operations the client never received, which is
  /// the silent loss this protocol exists to avoid.
  Future<PullResult> pull({int since = 0, int? limit}) async {
    final query = <String, String>{
      'since': '$since',
      if (limit != null) 'limit': '$limit',
    };

    final response = await _transport(
      'GET',
      _url('/v1/sync/pull', query),
      const {},
      null,
    );

    return _pullResult(_read(response));
  }

  Uri _url(String path, [Map<String, String>? query]) {
    final uri = Uri.parse(_baseUrl).resolve(path);
    return query == null || query.isEmpty ? uri : uri.replace(queryParameters: query);
  }

  // _read turns a non-2xx answer into SyncHttpException before anything is typed as a result, so a
  // caller can never mistake an error envelope for an empty page.
  Object? _read(TransportResponse response) {
    if (response.isSuccess) {
      return jsonDecode(response.body);
    }

    var code = '';
    var message = '';
    try {
      final envelope = jsonDecode(response.body);
      if (envelope is Map) {
        final error = envelope['error'];
        if (error is Map) {
          final rawCode = error['code'];
          final rawMessage = error['message'];
          if (rawCode is String) code = rawCode;
          if (rawMessage is String) message = rawMessage;
        }
      }
    } on FormatException {
      // A proxy in front of the backend can answer with HTML; the status is still worth carrying, so
      // the caller gets a SyncHttpException instead of a JSON parse error that hides the status.
    }

    throw SyncHttpException(
      response.status,
      code,
      message.isNotEmpty ? message : 'HTTP ${response.status}',
    );
  }

  PushResult _pushResult(Object? json) {
    final map = json as Map<String, Object?>;
    final accepted = <AcceptedOp>[];
    final rejected = <RejectedOp>[];
    final rawAccepted = map['accepted'];
    if (rawAccepted is List) {
      for (final item in rawAccepted) {
        final entry = item as Map<String, Object?>;
        accepted.add(AcceptedOp(opId: _stringField(entry['op_id']), seq: _intField(entry['seq'])));
      }
    }
    final rawRejected = map['rejected'];
    if (rawRejected is List) {
      for (final item in rawRejected) {
        final entry = item as Map<String, Object?>;
        final detail = entry['detail'];
        rejected.add(RejectedOp(
          opId: _stringField(entry['op_id']),
          reason: _stringField(entry['reason']),
          detail: detail is String ? detail : null,
        ));
      }
    }
    return PushResult(accepted: accepted, rejected: rejected, head: _intField(map['head']));
  }

  PullResult _pullResult(Object? json) {
    final map = json as Map<String, Object?>;
    final ops = <StoredOp>[];
    final rawOps = map['ops'];
    if (rawOps is List) {
      for (final item in rawOps) {
        ops.add(storedOpFromJson(item));
      }
    }
    return PullResult(ops: ops, cursor: _intField(map['cursor']));
  }

  static String _stringField(Object? value) => value is String ? value : '';

  static int _intField(Object? value) => value is int ? value : (value is num ? value.toInt() : 0);
}

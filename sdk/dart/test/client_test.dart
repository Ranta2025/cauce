import 'dart:convert';

import 'package:cauce/cauce.dart';
import 'package:test/test.dart';

const op = Op(
  opId: 'op-1',
  replicaId: 'replica-a',
  kind: OpKind.set,
  entityType: 'client',
  entityId: 'c-1',
  fields: {'phone': '555-1234'},
  hlc: HlcTimestamp(wall: 1765000000000, counter: 3, replicaId: 'replica-a'),
);

const storedOpJson = <String, Object?>{
  'op_id': 'op-1',
  'replica_id': 'replica-a',
  'kind': 'set',
  'entity_type': 'client',
  'entity_id': 'c-1',
  'fields': {'phone': '555-1234'},
  'hlc': {'wall': 1765000000000, 'counter': 3, 'replica_id': 'replica-a'},
  'tenant_id': 'salon-1',
  'seq': 7,
};

class Call {
  final String method;
  final Uri uri;
  final Map<String, String> headers;
  final String? body;

  const Call(this.method, this.uri, this.headers, this.body);
}

// FakeTransport answers from a queue of responses and records what the client asked for, so each
// test can assert both sides of the exchange without a server and without the network.
class FakeTransport {
  final List<Call> calls = [];
  final List<TransportResponse> _responses;

  FakeTransport(this._responses);

  Future<TransportResponse> call(
    String method,
    Uri uri,
    Map<String, String> headers,
    String? body,
  ) async {
    calls.add(Call(method, uri, headers, body));
    if (_responses.isEmpty) {
      fail('the client made more requests than the test expected');
    }
    return _responses.removeAt(0);
  }
}

TransportResponse jsonResponse(Object? body, {int status = 200}) =>
    TransportResponse(status: status, body: jsonEncode(body));

void main() {
  group('push', () {
    test('posts the replica and its operations, byte for byte', () async {
      final transport = FakeTransport([
        jsonResponse({
          'accepted': [
            {'op_id': 'op-1', 'seq': 7},
          ],
          'rejected': <Object?>[],
          'head': 7,
        }),
      ]);
      final client =
          SyncClient(baseUrl: 'http://cauce.test', replicaId: 'replica-a', transport: transport.call);

      await client.push([op]);

      expect(transport.calls, hasLength(1));
      expect(transport.calls[0].uri.toString(), 'http://cauce.test/v1/sync/push');
      expect(transport.calls[0].method, 'POST');
      expect(transport.calls[0].body, '{"replica_id":"replica-a","ops":[${encodeOp(op)}]}');
      expect(transport.calls[0].headers['content-type'], 'application/json');
    });

    test('surfaces accepted and rejected entries', () async {
      final transport = FakeTransport([
        jsonResponse({
          'accepted': [
            {'op_id': 'op-1', 'seq': 7},
          ],
          'rejected': [
            {'op_id': 'op-2', 'reason': 'invalid_operation', 'detail': 'cauce: set without fields'},
          ],
          'head': 7,
        }),
      ]);
      final client =
          SyncClient(baseUrl: 'http://cauce.test', replicaId: 'replica-a', transport: transport.call);

      final result = await client.push([op]);

      expect(result.accepted, hasLength(1));
      expect(result.accepted.single.opId, 'op-1');
      expect(result.accepted.single.seq, 7);
      expect(result.rejected, hasLength(1));
      expect(result.rejected.single.opId, 'op-2');
      expect(result.rejected.single.reason, 'invalid_operation');
      expect(result.rejected.single.detail, 'cauce: set without fields');
      expect(result.head, 7);
    });

    test('a rejected operation is data, not an error', () async {
      final transport = FakeTransport([
        jsonResponse({
          'accepted': <Object?>[],
          'rejected': [
            {'op_id': 'op-1', 'reason': 'replica_mismatch'},
          ],
          'head': 0,
        }),
      ]);
      final client =
          SyncClient(baseUrl: 'http://cauce.test', replicaId: 'replica-a', transport: transport.call);

      // The batch was answered, so the call completes and the caller decides per operation.
      await expectLater(client.push([op]), completes);
    });

    test('an error envelope becomes SyncHttpException with the server code', () async {
      final transport = FakeTransport([
        jsonResponse(
          {
            'error': {'code': 'unauthorized', 'message': 'authentication failed'},
          },
          status: 401,
        ),
      ]);
      final client =
          SyncClient(baseUrl: 'http://cauce.test', replicaId: 'replica-a', transport: transport.call);

      await expectLater(
        client.push([op]),
        throwsA(isA<SyncHttpException>()
            .having((e) => e.status, 'status', 401)
            .having((e) => e.code, 'code', 'unauthorized')
            .having((e) => e.message, 'message', 'authentication failed')),
      );
    });
  });

  group('pull', () {
    test('asks from the cursor and hands back the page the server sent', () async {
      final transport = FakeTransport([
        jsonResponse({
          'ops': [storedOpJson],
          'cursor': 7,
        }),
      ]);
      final client =
          SyncClient(baseUrl: 'http://cauce.test', replicaId: 'replica-a', transport: transport.call);

      final result = await client.pull(since: 0, limit: 2);

      expect(transport.calls[0].uri.toString(), 'http://cauce.test/v1/sync/pull?since=0&limit=2');
      expect(transport.calls[0].method, 'GET');
      expect(result.cursor, 7);
      expect(result.ops, hasLength(1));
      expect(result.ops.single.opId, 'op-1');
      expect(result.ops.single.fields, {'phone': '555-1234'});
      expect(result.ops.single.tenantId, 'salon-1');
      expect(result.ops.single.seq, 7);
    });

    test('without a limit leaves the page size to the server', () async {
      final transport = FakeTransport([
        jsonResponse({'ops': <Object?>[], 'cursor': 9}),
      ]);
      final client =
          SyncClient(baseUrl: 'http://cauce.test', replicaId: 'replica-a', transport: transport.call);

      final result = await client.pull(since: 9);

      expect(transport.calls[0].uri.toString(), 'http://cauce.test/v1/sync/pull?since=9');
      expect(result.ops, isEmpty);
      expect(result.cursor, 9);
    });

    test("never advances past the cursor the server sent", () async {
      // The server cut the page short: one operation came back though the head is far ahead. Taking
      // the head, or any local guess, would skip the rest of the log silently.
      final transport = FakeTransport([
        jsonResponse({
          'ops': [storedOpJson],
          'cursor': 7,
        }),
        jsonResponse({'ops': <Object?>[], 'cursor': 7}),
      ]);
      final client =
          SyncClient(baseUrl: 'http://cauce.test', replicaId: 'replica-a', transport: transport.call);

      final first = await client.pull(since: 0, limit: 1);
      expect(first.cursor, 7);

      final second = await client.pull(since: first.cursor);

      expect(transport.calls[1].uri.toString(), 'http://cauce.test/v1/sync/pull?since=7');
      expect(second.cursor, 7);
    });

    test('a non-2xx answer that is not an envelope still throws SyncHttpException', () async {
      // What a proxy in front of the backend answers when the backend is down.
      final transport = FakeTransport([
        const TransportResponse(status: 502, body: '<html>502 Bad Gateway</html>'),
      ]);
      final client =
          SyncClient(baseUrl: 'http://cauce.test', replicaId: 'replica-a', transport: transport.call);

      await expectLater(
        client.pull(),
        throwsA(isA<SyncHttpException>()
            .having((e) => e.status, 'status', 502)
            .having((e) => e.code, 'code', '')
            .having((e) => e.message, 'message', 'HTTP 502')),
      );
    });
  });
}

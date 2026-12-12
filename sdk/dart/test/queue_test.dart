import 'dart:async';

import 'package:cauce/cauce.dart';
import 'package:test/test.dart';

Op op(String id) => Op(
      opId: id,
      replicaId: 'replica-a',
      kind: OpKind.set,
      entityType: 'client',
      entityId: 'c-1',
      fields: const {'phone': '555-1234'},
      hlc: const HlcTimestamp(wall: 1765000000000, counter: 3, replicaId: 'replica-a'),
    );

PushResult accepted(List<String> ids) => PushResult(
      accepted: [for (final id in ids) AcceptedOp(opId: id, seq: 1)],
      rejected: const [],
      head: 1,
    );

List<String> ids(List<Op> ops) => [for (final op in ops) op.opId];

void main() {
  test('a batch the server accepted leaves the queue empty', () async {
    final sent = <List<String>>[];
    final queue = OfflineQueue((ops) async {
      sent.add(ids(ops));
      return accepted(ids(ops));
    });

    queue.enqueue(op('op-1'));
    queue.enqueue(op('op-2'));
    final result = await queue.flush();

    expect(sent, [
      ['op-1', 'op-2'],
    ]);
    expect([for (final a in result.accepted) a.opId], ['op-1', 'op-2']);
    expect(queue.pending(), isEmpty);
  });

  test('the queue keeps operations after a network failure and retries them', () async {
    final sent = <List<String>>[];
    var online = false;
    final queue = OfflineQueue((ops) async {
      sent.add(ids(ops));
      if (!online) {
        throw Exception('fetch failed');
      }
      return accepted(ids(ops));
    });

    queue.enqueue(op('op-1'));
    queue.enqueue(op('op-2'));

    await expectLater(queue.flush(), throwsA(isA<Exception>()));
    expect(ids(queue.pending()), ['op-1', 'op-2']);

    online = true;
    await queue.flush();

    expect(sent, [
      ['op-1', 'op-2'],
      ['op-1', 'op-2'],
    ]);
    expect(queue.pending(), isEmpty);
  });

  test('the queue keeps operations after a 401 and retries them', () async {
    final sent = <List<String>>[];
    var unauthorized = true;
    final queue = OfflineQueue((ops) async {
      sent.add(ids(ops));
      if (unauthorized) {
        // The session expired, not the operation: dropping the work here would lose an edit the
        // user already made on a device that is offline first.
        throw const SyncHttpException(401, 'unauthorized', 'authentication failed');
      }
      return accepted(ids(ops));
    });

    queue.enqueue(op('op-1'));

    await expectLater(queue.flush(), throwsA(isA<SyncHttpException>()));
    expect(ids(queue.pending()), ['op-1']);

    unauthorized = false;
    await queue.flush();

    expect(sent, [
      ['op-1'],
      ['op-1'],
    ]);
    expect(queue.pending(), isEmpty);
  });

  test('a rejected operation also leaves the queue, because the server answered it', () async {
    final queue = OfflineQueue((ops) async => PushResult(
          accepted: const [],
          rejected: [
            for (final op in ops)
              RejectedOp(opId: op.opId, reason: 'invalid_operation', detail: 'cauce: bad'),
          ],
          head: 0,
        ));

    queue.enqueue(op('op-1'));
    final result = await queue.flush();

    expect(result.rejected, hasLength(1));
    expect(queue.pending(), isEmpty);
  });

  test('an operation the server did not answer stays pending', () async {
    final queue = OfflineQueue((_) async => accepted(['op-1']));

    queue.enqueue(op('op-1'));
    queue.enqueue(op('op-2'));
    await queue.flush();

    expect(ids(queue.pending()), ['op-2']);
  });

  test('operations enqueued while a push is in flight are kept', () async {
    final completer = Completer<PushResult>();
    final queue = OfflineQueue((_) => completer.future);

    queue.enqueue(op('op-1'));
    final inFlight = queue.flush();
    queue.enqueue(op('op-2'));
    completer.complete(accepted(['op-1']));
    await inFlight;

    expect(ids(queue.pending()), ['op-2']);
  });

  test('pending hands out a snapshot, not the queue own list', () async {
    final queue = OfflineQueue((_) async => accepted(const []));
    queue.enqueue(op('op-1'));

    queue.pending().add(op('op-9'));

    expect(ids(queue.pending()), ['op-1']);
  });
}

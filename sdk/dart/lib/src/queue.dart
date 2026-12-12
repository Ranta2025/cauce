// OfflineQueue holds the operations this device has not managed to hand over yet.
//
// The rule it exists to enforce is the one thing the app must not get wrong: an operation leaves the
// queue only when the server answered it, accepted or rejected. A network failure and a 401 are both
// "we do not know what happened to this work", and dropping it there would discard an edit the user
// already made.

import 'client.dart';
import 'op.dart';

/// PushFn sends a batch and reports what the server did with each operation.
typedef PushFn = Future<PushResult> Function(List<Op> ops);

/// OfflineQueue is the device's record of unsent work.
class OfflineQueue {
  final List<Op> _pending = [];
  final PushFn _push;

  OfflineQueue(this._push);

  /// enqueue adds an operation to be sent by the next [flush].
  void enqueue(Op op) => _pending.add(op);

  /// flush sends everything pending and returns the server's answer.
  ///
  /// On failure it rethrows and removes nothing: the caller learns the batch is still owed work, and
  /// a retry after a lost response is safe because the log answers a known op_id with its original
  /// sequence, so nothing is stored twice.
  Future<PushResult> flush() async {
    // Send a snapshot and remove by op_id afterwards, so operations enqueued while this push is in
    // flight neither travel in a batch built before they existed nor get dropped by the cleanup.
    final batch = List<Op>.of(_pending);

    final result = await _push(batch);

    final answered = <String>{};
    for (final accepted in result.accepted) {
      answered.add(accepted.opId);
    }
    for (final rejected in result.rejected) {
      answered.add(rejected.opId);
    }

    // A rejection is an answer: the server will refuse the same bytes again, so keeping it would
    // retry forever. An operation the answer did not mention stays, because nothing happened to it.
    for (var i = _pending.length - 1; i >= 0; i--) {
      if (answered.contains(_pending[i].opId)) {
        _pending.removeAt(i);
      }
    }

    return result;
  }

  /// pending is a snapshot of what is still owed, in the order it will be sent.
  List<Op> pending() => List<Op>.of(_pending);
}

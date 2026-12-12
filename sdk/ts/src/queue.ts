// OfflineQueue holds the operations this device has not managed to hand over yet.
//
// The rule it exists to enforce is the one thing the app must not get wrong: an operation leaves the
// queue only when the server answered it, accepted or rejected. A network failure and a 401 are both
// "we do not know what happened to this work", and dropping it there would discard an edit the user
// already made.

import type { PushResult } from "./client.ts";
import type { Op } from "./op.ts";

/** PushFn sends a batch and reports what the server did with each operation. */
export type PushFn = (ops: Op[]) => Promise<PushResult>;

export class OfflineQueue {
  readonly #pending: Op[] = [];
  readonly #push: PushFn;

  constructor(push: PushFn) {
    this.#push = push;
  }

  /** enqueue adds an operation to be sent by the next flush. */
  enqueue(op: Op): void {
    this.#pending.push(op);
  }

  /**
   * flush sends everything pending and returns the server's answer.
   *
   * On failure it rethrows and removes nothing: the caller learns the batch is still owed work, and
   * a retry after a lost response is safe because the log answers a known op_id with its original
   * sequence, so nothing is stored twice.
   */
  async flush(): Promise<PushResult> {
    // Send a snapshot and remove by op_id afterwards, so operations enqueued while this push is in
    // flight neither travel in a batch built before they existed nor get dropped by the cleanup.
    const batch = this.#pending.slice();

    const result = await this.#push(batch);

    const answered = new Set<string>();
    for (const accepted of result.accepted) answered.add(accepted.op_id);
    for (const rejected of result.rejected) answered.add(rejected.op_id);

    // A rejection is an answer: the server will refuse the same bytes again, so keeping it would
    // retry forever. An operation the answer did not mention stays, because nothing happened to it.
    for (let i = this.#pending.length - 1; i >= 0; i--) {
      if (answered.has(this.#pending[i].op_id)) {
        this.#pending.splice(i, 1);
      }
    }

    return result;
  }

  /** pending is a snapshot of what is still owed, in the order it will be sent. */
  pending(): Op[] {
    // A copy, because a caller that sorted or truncated the queue's own list would be editing the
    // record of unsent work.
    return this.#pending.slice();
  }
}

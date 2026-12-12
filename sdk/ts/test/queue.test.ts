import test from "node:test";
import assert from "node:assert/strict";

import { OfflineQueue } from "../src/queue.ts";
import { SyncHttpError } from "../src/client.ts";
import type { PushResult } from "../src/client.ts";
import type { Op } from "../src/op.ts";

function op(id: string): Op {
  return {
    op_id: id,
    replica_id: "replica-a",
    kind: "set",
    entity_type: "client",
    entity_id: "c-1",
    fields: { phone: "555-1234" },
    hlc: { wall: 1765000000000, counter: 3, replica_id: "replica-a" },
  };
}

function accepted(...ids: string[]): PushResult {
  return { accepted: ids.map((id) => ({ op_id: id, seq: 1 })), rejected: [], head: 1 };
}

function ids(ops: Op[]): string[] {
  return ops.map((o) => o.op_id);
}

test("a batch the server accepted leaves the queue empty", async () => {
  const sent: string[][] = [];
  const queue = new OfflineQueue(async (ops) => {
    sent.push(ids(ops));
    return accepted(...ids(ops));
  });

  queue.enqueue(op("op-1"));
  queue.enqueue(op("op-2"));
  const result = await queue.flush();

  assert.deepEqual(sent, [["op-1", "op-2"]]);
  assert.deepEqual(ids(result.accepted), ["op-1", "op-2"]);
  assert.deepEqual(queue.pending(), []);
});

test("the queue keeps operations after a network failure and retries them", async () => {
  const sent: string[][] = [];
  let online = false;
  const queue = new OfflineQueue(async (ops) => {
    sent.push(ids(ops));
    if (!online) {
      throw new TypeError("fetch failed");
    }
    return accepted(...ids(ops));
  });

  queue.enqueue(op("op-1"));
  queue.enqueue(op("op-2"));

  await assert.rejects(() => queue.flush(), /fetch failed/);
  assert.deepEqual(ids(queue.pending()), ["op-1", "op-2"]);

  online = true;
  await queue.flush();

  assert.deepEqual(sent, [
    ["op-1", "op-2"],
    ["op-1", "op-2"],
  ]);
  assert.deepEqual(queue.pending(), []);
});

test("the queue keeps operations after a 401 and retries them", async () => {
  const sent: string[][] = [];
  let unauthorized = true;
  const queue = new OfflineQueue(async (ops) => {
    sent.push(ids(ops));
    if (unauthorized) {
      // The session expired, not the operation: dropping the work here would lose an edit the user
      // already made on a device that is offline first.
      throw new SyncHttpError(401, "unauthorized", "authentication failed");
    }
    return accepted(...ids(ops));
  });

  queue.enqueue(op("op-1"));

  await assert.rejects(() => queue.flush(), SyncHttpError);
  assert.deepEqual(ids(queue.pending()), ["op-1"]);

  unauthorized = false;
  await queue.flush();

  assert.deepEqual(sent, [["op-1"], ["op-1"]]);
  assert.deepEqual(queue.pending(), []);
});

test("a rejected operation also leaves the queue, because the server answered it", async () => {
  const queue = new OfflineQueue(async (ops) => ({
    accepted: [],
    rejected: ops.map((o) => ({ op_id: o.op_id, reason: "invalid_operation", detail: "cauce: bad" })),
    head: 0,
  }));

  queue.enqueue(op("op-1"));
  const result = await queue.flush();

  assert.equal(result.rejected.length, 1);
  assert.deepEqual(queue.pending(), []);
});

test("an operation the server did not answer stays pending", async () => {
  const queue = new OfflineQueue(async () => accepted("op-1"));

  queue.enqueue(op("op-1"));
  queue.enqueue(op("op-2"));
  await queue.flush();

  assert.deepEqual(ids(queue.pending()), ["op-2"]);
});

test("operations enqueued while a push is in flight are kept", async () => {
  let release: (result: PushResult) => void = () => {};
  const queue = new OfflineQueue(
    () =>
      new Promise<PushResult>((resolve) => {
        release = resolve;
      }),
  );

  queue.enqueue(op("op-1"));
  const inFlight = queue.flush();
  queue.enqueue(op("op-2"));
  release(accepted("op-1"));
  await inFlight;

  assert.deepEqual(ids(queue.pending()), ["op-2"]);
});

test("pending hands out a snapshot, not the queue's own list", () => {
  const queue = new OfflineQueue(async () => accepted());
  queue.enqueue(op("op-1"));

  queue.pending().push(op("op-9"));

  assert.deepEqual(ids(queue.pending()), ["op-1"]);
});

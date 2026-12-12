import test from "node:test";
import assert from "node:assert/strict";

import { SyncClient, SyncHttpError } from "../src/client.ts";
import { encodeOp } from "../src/op.ts";
import type { Op, StoredOp } from "../src/op.ts";

const op: Op = {
  op_id: "op-1",
  replica_id: "replica-a",
  kind: "set",
  entity_type: "client",
  entity_id: "c-1",
  fields: { phone: "555-1234" },
  hlc: { wall: 1765000000000, counter: 3, replica_id: "replica-a" },
};

type Call = { url: string; init: RequestInit | undefined };

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

// fakeFetch answers from a queue of responses and records what the client asked for, so each test
// can assert both sides of the exchange without a server.
function fakeFetch(...responses: Response[]): { fetch: (url: string, init?: RequestInit) => Promise<Response>; calls: Call[] } {
  const calls: Call[] = [];
  return {
    calls,
    fetch: async (url: string, init?: RequestInit) => {
      calls.push({ url, init });
      const next = responses.shift();
      if (next === undefined) {
        throw new Error("the client made more requests than the test expected");
      }
      return next;
    },
  };
}

test("push posts the replica and its operations, byte for byte", async () => {
  const { fetch, calls } = fakeFetch(
    jsonResponse({ accepted: [{ op_id: "op-1", seq: 7 }], rejected: [], head: 7 }),
  );
  const client = new SyncClient({ baseUrl: "http://cauce.test", replicaId: "replica-a", fetch });

  await client.push([op]);

  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, "http://cauce.test/v1/sync/push");
  assert.equal(calls[0].init?.method, "POST");
  assert.equal(
    calls[0].init?.body,
    `{"replica_id":"replica-a","ops":[${encodeOp(op)}]}`,
  );
  const headers = calls[0].init?.headers as Record<string, string>;
  assert.equal(headers["content-type"], "application/json");
});

test("push surfaces accepted and rejected entries", async () => {
  const { fetch } = fakeFetch(
    jsonResponse({
      accepted: [{ op_id: "op-1", seq: 7 }],
      rejected: [
        { op_id: "op-2", reason: "invalid_operation", detail: "cauce: set without fields" },
      ],
      head: 7,
    }),
  );
  const client = new SyncClient({ baseUrl: "http://cauce.test", replicaId: "replica-a", fetch });

  const result = await client.push([op]);

  assert.deepEqual(result, {
    accepted: [{ op_id: "op-1", seq: 7 }],
    rejected: [{ op_id: "op-2", reason: "invalid_operation", detail: "cauce: set without fields" }],
    head: 7,
  });
});

test("a rejected operation is data, not an error", async () => {
  const { fetch } = fakeFetch(
    jsonResponse({
      accepted: [],
      rejected: [{ op_id: "op-1", reason: "replica_mismatch" }],
      head: 0,
    }),
  );
  const client = new SyncClient({ baseUrl: "http://cauce.test", replicaId: "replica-a", fetch });

  // The batch was answered, so the call resolves and the caller decides what to do per operation.
  await assert.doesNotReject(() => client.push([op]));
});

test("push throws SyncHttpError carrying the server code when the answer is an error envelope", async () => {
  const { fetch } = fakeFetch(
    jsonResponse({ error: { code: "unauthorized", message: "authentication failed" } }, 401),
  );
  const client = new SyncClient({ baseUrl: "http://cauce.test", replicaId: "replica-a", fetch });

  const error = await client.push([op]).then(
    () => assert.fail("an error envelope must not resolve"),
    (err: unknown) => err,
  );

  assert.ok(error instanceof SyncHttpError);
  assert.equal(error.status, 401);
  assert.equal(error.code, "unauthorized");
  assert.equal(error.message, "authentication failed");
});

const storedOp: StoredOp = { ...op, tenant_id: "salon-1", seq: 7 };

test("a non-2xx answer that is not an envelope still throws SyncHttpError with its status", async () => {
  // What a proxy in front of the backend answers when the backend is down.
  const { fetch } = fakeFetch(new Response("<html>502 Bad Gateway</html>", { status: 502 }));
  const client = new SyncClient({ baseUrl: "http://cauce.test", replicaId: "replica-a", fetch });

  const error = await client.pull(0).then(
    () => assert.fail("a 502 must not resolve"),
    (err: unknown) => err,
  );

  assert.ok(error instanceof SyncHttpError);
  assert.equal(error.status, 502);
  assert.equal(error.code, "");
  assert.equal(error.message, "HTTP 502");
});

test("pull asks from the cursor and hands back the page the server sent", async () => {
  const { fetch, calls } = fakeFetch(
    jsonResponse({ ops: [storedOp], cursor: 7 }),
  );
  const client = new SyncClient({ baseUrl: "http://cauce.test", replicaId: "replica-a", fetch });

  const result = await client.pull(0, 2);

  assert.equal(calls[0].url, "http://cauce.test/v1/sync/pull?since=0&limit=2");
  assert.equal(calls[0].init?.method, "GET");
  assert.deepEqual(result, { ops: [storedOp], cursor: 7 });
});

test("pull without a limit leaves the page size to the server", async () => {
  const { fetch, calls } = fakeFetch(jsonResponse({ ops: [], cursor: 9 }));

  const client = new SyncClient({ baseUrl: "http://cauce.test", replicaId: "replica-a", fetch });
  const result = await client.pull(9);

  assert.equal(calls[0].url, "http://cauce.test/v1/sync/pull?since=9");
  assert.deepEqual(result, { ops: [], cursor: 9 });
});

test("pull never advances past the cursor the server sent", async () => {
  // The server cut the page short: one operation came back though the head is far ahead. Taking the
  // head, or any local guess, would skip the rest of the log silently.
  const { fetch, calls } = fakeFetch(
    jsonResponse({ ops: [storedOp], cursor: 7 }),
    jsonResponse({ ops: [], cursor: 7 }),
  );
  const client = new SyncClient({ baseUrl: "http://cauce.test", replicaId: "replica-a", fetch });

  const first = await client.pull(0, 1);
  assert.equal(first.cursor, 7);

  await client.pull(first.cursor);

  assert.equal(calls[1].url, "http://cauce.test/v1/sync/pull?since=7");
});

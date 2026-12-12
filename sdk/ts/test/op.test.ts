import test from "node:test";
import assert from "node:assert/strict";

import { decodeOp, decodeStoredOp, encodeOp, encodeStoredOp, validateOp } from "../src/op.ts";
import type { Op, StoredOp } from "../src/op.ts";

// These two literals are the contract shared with the Go side (op_test.go TestWireFormatIsGolden).
// They are written out by hand on purpose: if either SDK changes a key or its order, this test and
// the Go test both fail, which is the only thing keeping the two encoders from drifting apart.
const goldenOp =
  '{"op_id":"op-1","replica_id":"replica-a","kind":"set","entity_type":"client","entity_id":"c-1","fields":{"phone":"555-1234"},"hlc":{"wall":1765000000000,"counter":3,"replica_id":"replica-a"}}';

const goldenStoredOp =
  '{"op_id":"op-1","replica_id":"replica-a","kind":"set","entity_type":"client","entity_id":"c-1","fields":{"phone":"555-1234"},"hlc":{"wall":1765000000000,"counter":3,"replica_id":"replica-a"},"tenant_id":"salon-1","seq":7}';

const expectedOp: Op = {
  op_id: "op-1",
  replica_id: "replica-a",
  kind: "set",
  entity_type: "client",
  entity_id: "c-1",
  fields: { phone: "555-1234" },
  hlc: { wall: 1765000000000, counter: 3, replica_id: "replica-a" },
};

const expectedStoredOp: StoredOp = { ...expectedOp, tenant_id: "salon-1", seq: 7 };

test("decodeOp reads the golden operation", () => {
  assert.deepEqual(decodeOp(goldenOp), expectedOp);
});

test("encodeOp reproduces the golden bytes", () => {
  assert.equal(encodeOp(expectedOp), goldenOp);
});

test("an operation survives the wire round trip byte for byte", () => {
  assert.equal(encodeOp(decodeOp(goldenOp)), goldenOp);
});

test("decodeStoredOp reads the golden stored operation", () => {
  assert.deepEqual(decodeStoredOp(goldenStoredOp), expectedStoredOp);
});

test("encodeStoredOp reproduces the golden stored bytes", () => {
  assert.equal(encodeStoredOp(expectedStoredOp), goldenStoredOp);
});

test("a stored operation survives the wire round trip byte for byte", () => {
  assert.equal(encodeStoredOp(decodeStoredOp(goldenStoredOp)), goldenStoredOp);
});

test("field keys are sorted, as the Go encoder sorts map keys", () => {
  const op: Op = { ...expectedOp, fields: { phone: "555-1234", notes: "vip", address: "9 de julio" } };

  assert.equal(
    encodeOp(op),
    '{"op_id":"op-1","replica_id":"replica-a","kind":"set","entity_type":"client","entity_id":"c-1","fields":{"address":"9 de julio","notes":"vip","phone":"555-1234"},"hlc":{"wall":1765000000000,"counter":3,"replica_id":"replica-a"}}',
  );
});

test("a delete carries no fields on the wire", () => {
  const op: Op = { ...expectedOp, kind: "delete", entity_id: "c-2", fields: undefined };

  const encoded = encodeOp(op);

  assert.equal(
    encoded,
    '{"op_id":"op-1","replica_id":"replica-a","kind":"delete","entity_type":"client","entity_id":"c-2","hlc":{"wall":1765000000000,"counter":3,"replica_id":"replica-a"}}',
  );
  assert.deepEqual(decodeOp(encoded).fields, undefined);
});

test("the golden operation validates", () => {
  assert.doesNotThrow(() => validateOp(expectedOp));
});

test("a delete without fields validates", () => {
  assert.doesNotThrow(() => validateOp({ ...expectedOp, kind: "delete", fields: undefined }));
});

// The Go side rejects each of these with the message quoted here (op.go Op.Validate and
// Kind.Validate). Keeping the same text means a client can show the server's reason as is.
const rejected: Array<{ name: string; op: Op; message: string }> = [
  { name: "no op id", op: { ...expectedOp, op_id: "" }, message: "cauce: operation without op_id" },
  {
    name: "no replica",
    op: { ...expectedOp, replica_id: "" },
    message: "cauce: operation without replica_id",
  },
  {
    name: "no entity type",
    op: { ...expectedOp, entity_type: "" },
    message: "cauce: operation without entity_type",
  },
  {
    name: "no entity id",
    op: { ...expectedOp, entity_id: "" },
    message: "cauce: operation without entity_id",
  },
  {
    name: "no hlc",
    op: { ...expectedOp, hlc: { wall: 0, counter: 0, replica_id: "" } },
    message: "cauce: operation without a hybrid logical clock",
  },
  {
    name: "set without fields",
    op: { ...expectedOp, fields: undefined },
    message: "cauce: set without fields",
  },
  {
    name: "create without fields",
    op: { ...expectedOp, kind: "create", fields: {} },
    message: "cauce: create without fields",
  },
  {
    name: "delete with fields",
    op: { ...expectedOp, kind: "delete", fields: { phone: "x" } },
    message: "cauce: delete carries no fields",
  },
];

for (const { name, op, message } of rejected) {
  test(`validateOp rejects ${name}`, () => {
    assert.throws(
      () => validateOp(op),
      (err: unknown) => err instanceof Error && err.message === message,
    );
  });
}

test("validateOp rejects a kind this version does not understand", () => {
  // Decoded instead of typed by hand: an unknown kind is exactly what the wire can carry, and the
  // decoder must not hide it, so validation is what reports it.
  const unknownKind = decodeOp(
    '{"op_id":"op-1","replica_id":"replica-a","kind":"upsert","entity_type":"client","entity_id":"c-1","fields":{"phone":"555-1234"},"hlc":{"wall":1765000000000,"counter":3,"replica_id":"replica-a"}}',
  );

  assert.throws(
    () => validateOp(unknownKind),
    (err: unknown) => err instanceof Error && err.message === 'cauce: unknown operation kind: "upsert"',
  );
});

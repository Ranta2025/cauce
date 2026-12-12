// The wire format defined by the Go types in op.go. Both SDKs move the same JSON value, and the same
// bytes for ordinary text, so the
// encoding here is written by hand instead of left to JSON.stringify: a key added, renamed or
// reordered on one side must be a visible change on the other, not a silent drift.

/** Kind is what an operation does to an entity. */
export type OpKind = "create" | "set" | "delete";

/** HlcTimestamp is the hybrid logical clock: wall milliseconds plus a logical counter. */
export interface HlcTimestamp {
  wall: number;
  counter: number;
  replica_id: string;
}

/** Op is one immutable fact produced by a replica. `op_id` is the idempotency key. */
export interface Op {
  op_id: string;
  replica_id: string;
  kind: OpKind;
  entity_type: string;
  entity_id: string;
  fields?: Record<string, unknown>;
  hlc: HlcTimestamp;
}

/** StoredOp is an operation as the log keeps it: the operation fields, then tenant and sequence. */
export interface StoredOp extends Op {
  tenant_id: string;
  seq: number;
}

/**
 * validateOp rejects an operation that cannot be applied, mirroring Op.Validate in Go with the same
 * messages, so the reason the server would give and the reason the client gives read the same.
 *
 * It throws instead of returning a value because a rejected operation is a programming or protocol
 * error, not an outcome the caller branches on: a well-formed operation is the precondition for
 * every other call in this SDK.
 */
export function validateOp(op: Op): void {
  if (!op.op_id) throw new Error("cauce: operation without op_id");
  if (!op.replica_id) throw new Error("cauce: operation without replica_id");
  if (!op.entity_type) throw new Error("cauce: operation without entity_type");
  if (!op.entity_id) throw new Error("cauce: operation without entity_id");

  switch (op.kind) {
    case "create":
    case "set":
    case "delete":
      break;
    default:
      throw new Error(`cauce: unknown operation kind: ${JSON.stringify(String(op.kind))}`);
  }

  if (!op.hlc || !op.hlc.replica_id) {
    throw new Error("cauce: operation without a hybrid logical clock");
  }

  if (op.kind === "delete") {
    if (Object.keys(op.fields ?? {}).length !== 0) {
      throw new Error("cauce: delete carries no fields");
    }
  } else if (Object.keys(op.fields ?? {}).length === 0) {
    throw new Error(`cauce: ${op.kind} without fields`);
  }
}

/**
 * encodeOp renders an operation as the bytes the Go encoder produces for ordinary text.
 *
 * Go escapes <, > and & and this does not, and an object key outside the BMP can sort differently in
 * UTF-16 than in bytes. Those are different bytes for the same JSON value: the server parses the
 * value, never the bytes.
 */
export function encodeOp(op: Op): string {
  return `{${opParts(op).join(",")}}`;
}

/** decodeOp reads the operation wire format. It parses, it does not judge: use validateOp for that. */
export function decodeOp(raw: string): Op {
  const parsed = JSON.parse(raw) as Partial<Op>;
  const hlc = parsed.hlc;
  return {
    op_id: parsed.op_id as string,
    replica_id: parsed.replica_id as string,
    // The wire can carry a kind this version does not know, which is precisely why validateOp
    // exists; hiding it here would turn an understandable rejection into an unexplained crash.
    kind: parsed.kind as OpKind,
    entity_type: parsed.entity_type as string,
    entity_id: parsed.entity_id as string,
    fields: parsed.fields,
    // A body without an hlc decodes to the empty clock rather than throwing, exactly as Go leaves
    // the zero Timestamp, so validateOp gets to report it as the one reason it already has.
    hlc: { wall: hlc?.wall as number, counter: hlc?.counter as number, replica_id: hlc?.replica_id as string },
  };
}

/** encodeStoredOp renders a pulled operation: op fields first, then tenant_id and seq. */
export function encodeStoredOp(op: StoredOp): string {
  const parts = [
    ...opParts(op),
    `"tenant_id":${JSON.stringify(op.tenant_id)}`,
    `"seq":${JSON.stringify(op.seq)}`,
  ];
  return `{${parts.join(",")}}`;
}

/** decodeStoredOp reads what a pull returns: a flat operation plus its tenant and sequence. */
export function decodeStoredOp(raw: string): StoredOp {
  const parsed = JSON.parse(raw) as Partial<StoredOp>;
  return {
    ...decodeOp(raw),
    tenant_id: parsed.tenant_id as string,
    seq: parsed.seq as number,
  };
}

// opParts is the ordered key/value list both encoders build on, so a stored operation can never
// disagree with the plain one about the operation fields.
function opParts(op: Op): string[] {
  // `fields` is omitted when empty: Go's struct tags use `omitempty`, which is why a delete carries
  // no `fields` key at all instead of `"fields":null`.
  const parts = [
    `"op_id":${JSON.stringify(op.op_id)}`,
    `"replica_id":${JSON.stringify(op.replica_id)}`,
    `"kind":${JSON.stringify(op.kind)}`,
    `"entity_type":${JSON.stringify(op.entity_type)}`,
    `"entity_id":${JSON.stringify(op.entity_id)}`,
  ];
  if (op.fields !== undefined && Object.keys(op.fields).length !== 0) {
    parts.push(`"fields":${encodeValue(op.fields)}`);
  }
  parts.push(
    `"hlc":{"wall":${JSON.stringify(op.hlc.wall)},"counter":${JSON.stringify(op.hlc.counter)},"replica_id":${JSON.stringify(op.hlc.replica_id)}}`,
  );
  return parts;
}

// encodeValue sorts object keys at every level, because Go marshals maps in sorted key order and
// `fields` is the one place where the SDK does not control the shape of the value.
function encodeValue(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map(encodeValue).join(",")}]`;
  }
  if (value !== null && typeof value === "object") {
    const record = value as Record<string, unknown>;
    const entries = Object.keys(record)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${encodeValue(record[key])}`);
    return `{${entries.join(",")}}`;
  }
  const encoded = JSON.stringify(value);
  if (encoded === undefined) {
    // A field value JSON cannot carry is a caller bug, and writing it as undefined would put an
    // operation on the wire that no JSON parser would accept.
    throw new TypeError(`cauce: fields hold a value JSON cannot encode: ${String(value)}`);
  }
  return encoded;
}

# Cauce TypeScript SDK

Reference client for the sync protocol `syncapi` serves: push the operations this device made, pull
only what it missed. No dependencies and no build step — Node strips the types, so `node --test` runs
the `.ts` tests directly.

```ts
const client = new SyncClient({ baseUrl: "https://salon.example.com", replicaId: "replica-a", fetch });
const { accepted, rejected, head } = await client.push([op]);
const { ops, cursor } = await client.pull(0, 100);
```

`fetch` is injected, so the host app keeps authentication, proxies and retries it already has.

## Files

| File | Contents |
| --- | --- |
| `src/op.ts` | `Op`, `StoredOp`, `validateOp`, `encodeOp`/`decodeOp` and the stored variants |
| `src/client.ts` | `SyncClient` (`push`, `pull`) and `SyncHttpError` |
| `src/queue.ts` | `OfflineQueue`: operations this device has not handed over yet |

## Offline queue

```ts
const queue = new OfflineQueue((ops) => client.push(ops));
queue.enqueue(op);
await queue.flush(); // throws while offline; pending() still holds the work
```

An operation leaves the queue only when the server answered it, accepted or rejected. A network
failure or a `401` keeps everything, and the next `flush()` retries it — a retried `op_id` is answered
with its original sequence, so nothing is stored twice.

## The wire format is a shared contract

`encodeOp` writes the operation with the key order and shape of the Go types in `op.go`, because the
two encoders must produce the same JSON value (and the same bytes for ordinary text). `test/op.test.ts` pins the same golden literals as
`op_test.go` (`TestWireFormatIsGolden`): if one side renames or reorders a key, both suites fail.

## Not this SDK's job

Tenancy, ordering, idempotency and merge are the server's. The client never derives a cursor locally
and never uses `head` as the next `since`: a page cut short by `limit` would then skip operations
silently, which is exactly the loss the protocol exists to remove.

## Test

```sh
cd sdk/ts && node --test
```

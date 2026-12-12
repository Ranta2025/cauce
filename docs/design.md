# Cauce — design

An offline-first sync core: it lets several replicas of the same business data be edited while
disconnected and then reconcile without losing anyone's work and without silent divergence.

## 1. The problem, with evidence

Three of our apps already keep a local copy of server data, and each one solves a different slice
of the problem by hand:

| App | Today | What breaks |
| --- | --- | --- |
| `gestion-salon` | One-way pull into SQLite (`lib/data/repositories/api_client_repository.dart:19-45`). Writes stay local. | A client deleted on the server is never removed locally (`:16-18`). No queue, no idempotency yet (`odd/tasks/cliente-movil-salon.md:23-30`). |
| `salon-saas` | Real client queue with `client_op_id`, backoff 5s→300s, `retry\|drop\|pause` (`frontend/src/lib/offlineQueue.ts`). | On conflict the server answers `409` and the operation is **dropped** (`:63-70`). No tombstones, no field-level merge. Pull is HTTP cache (`frontend/src/lib/offlineData.ts:4-10`), not a delta. |
| `mipyme-os` | PWA precache and offline page only. | No client sync at all. |

Duplicated logic, in three languages, none of it shared, and no test anywhere in the repository set
proves that two replicas converge (`grep` for `Benchmark|Fuzz|gopter|k6|chaos` returns nothing).

## 2. What this is and is not

**Is:** a Go package you embed in an existing backend, plus a thin client SDK. It owns the
operation log, the delta protocol and the merge rules. It is not a separate service you deploy, and
it does not replace your database, your auth or your architecture.

**Is not:**

- A database, a backend-as-a-service, or an auth system. The host app authenticates; the caller
  supplies `tenant_id`.
- A general CRDT library. Only the two shapes our data needs: a last-writer-wins register per field
  and an existence flag with tombstones.
- A business-identity resolver. Two offline devices that *create* what a human considers "the same
  customer" keep two ids; only the host app knows what identifies a customer. Documented as a
  non-goal, not hidden.
- A UI product. The demo is a CLI that flips a fake network.

## 3. Data model

- **Replica** — a device, identified by `replica_id` (32 hex chars, generated once per install).
- **Operation** — one immutable fact produced by a replica:

  ```
  op {
    op_id       string      // unique per tenant; the idempotency key
    replica_id  string
    tenant_id   string
    kind        create | set | delete
    entity_type string      // "client", "appointment", ...
    entity_id   string      // UUID generated on the device
    fields      map[string]any
    hlc         HLC         // see §4
  }
  ```

- **Entity state** — a materialised row: `fields map[string]{value, hlc, via}` plus the newest create
  and the newest delete. `deleted` is derived from those two registers, never assigned on the fly.

## 4. Ordering: hybrid logical clock

Wall clocks on cheap Android devices drift, and Lamport counters alone cannot compare replicas that
never met. `HLC = (wall_ms, counter, replica_id)`, compared lexicographically:

- `Send()`: `wall = max(prev.wall, now)`; if `wall == prev.wall` then `counter++` else `counter = 0`.
- `Receive(remote)`: `wall = max(prev.wall, remote.wall, now)`; `counter` becomes `max(prev, remote)+1`
  when the wall did not advance, `0` otherwise.
- `replica_id` breaks exact ties, so the total order is deterministic across devices.

This is what makes "the same result on every device" achievable without vector clocks.

## 5. Merge rules

Applied by a pure function — no I/O, no clock reads. Deterministic and total:

1. `create` — if the entity does not exist, insert it with `fields` at `op.hlc`. If it exists, it is
   treated exactly as `set` (idempotent upsert, so a retried `create` cannot duplicate).
2. `set` — each field applies independently when `op.hlc > current_field.hlc`. Two replicas editing
   different fields of the same row therefore both survive.
3. `delete` — records the tombstone at `op.hlc` and **keeps the fields** (tombstone), so a later
   edit can be classified instead of resurrecting the row by accident.
4. `delete` versus edit — the tombstone wins: a row deleted at `t` stays deleted even if an edit
   arrives with an older clock, and `Conflicts()` reports that edit as `superseded_by_delete`.
   Note what this rule does *not* do: it never inspects transient state to decide. Deciding "reject
   this edit because the row is currently deleted" would make the outcome depend on arrival order
   and destroy convergence, so the edit is always merged into its field register and the *report* is
   derived afterwards from the final state. Resurrection requires an explicit `create` strictly
   newer than the tombstone.
5. Nothing is discarded: the operation stays in the log, and `Conflicts()` names the field, the
   losing clock and the tombstone that beat it. Only operations the engine cannot understand
   (malformed, unknown kind, wrong tenant) are stored as `rejected` with a reason.

Every rule is per-field or per-flag on a last-writer-wins register, which is what makes the whole
thing convergent: the result depends on the *set* of operations, never on their arrival order.

## 6. Protocol

- `POST /v1/sync/push` — `{replica_id, ops[]}` → the server appends each op to the tenant log,
  assigns a per-tenant monotonic `seq`, and answers `{accepted[], rejected[], head}`.
  Re-pushing an `op_id` already stored is a no-op that returns the original `seq`. `head` is
  informational: a client that pulls from it would skip whatever another replica stored first.
- `GET /v1/sync/pull?since=<seq>&limit=<n>` — returns the operations with `seq > since`, in order,
  plus `cursor`: where to continue, meaning the sequence of the last operation in the page, or
  `since` when the page is empty. Not the head, because a page cut short by `limit` would otherwise
  hand back a cursor past everything it did not send, and those operations would be lost without an
  error.
- `tenant_id` arrives in the request context from the host app's own auth. Cross-tenant reads and
  writes are rejected, not filtered quietly.

## 7. Storage

The library owns two tables it will not share: the per-tenant sequence and the operation log.
Sequence allocation and the insert share one transaction, because a sequence consumed without an
operation would open a hole in the cursor a replica follows.

```sql
create table sync_tenants (
  tenant_id text   primary key,
  next_seq  bigint not null default 1   -- the cursor a replica holds is next_seq - 1
);

create table sync_ops (
  tenant_id   text   not null,
  seq         bigint not null,
  op_id       text   not null,
  replica_id  text   not null,
  kind        text   not null,
  entity_type text   not null,
  entity_id   text   not null,
  hlc_wall    bigint not null,
  hlc_counter integer not null,
  fields      jsonb  not null default '{}'::jsonb,
  received_at timestamptz not null default now(),
  primary key (tenant_id, seq),
  unique (tenant_id, op_id)   -- the idempotency guarantee, enforced by the database
);
```

Writing the *business* tables is not the library's job. The host supplies an `Applier` that receives
the resolved change and writes it with its own schema, in its own transaction. That is what lets this
be adopted by `salon-saas` and `mipyme-os` without redesigning their tables.

## 8. Stack, and why

| Choice | Why |
| --- | --- |
| Go 1.26, stdlib first | Matches `salon-saas` (`backend/go.mod`), embeds as a package, one static binary for the demo server. |
| Pure merge function, no I/O | The property that matters (order independence) is only testable if the merge cannot read a clock or a database. |
| `database/sql` + `pgx` at the adapter edge only | Postgres is what both apps already run; the port keeps an in-memory store for tests and the demo. |
| `testing/quick` + a seeded generator | Property tests need shrinking; stdlib gives it without adding a dependency. `gopter` is a fallback only if shrinking proves insufficient. |
| TypeScript SDK on `node --test` | The reference client and the two-device demo must run headless in CI — no emulator, no browser. Matches `salon-saas` frontend already using `node --test`. |
| Dart SDK afterwards | `gestion-salon` is the first real consumer and already has the written spec for it. |

## 9. How it is proven

1. **Unit** — HLC monotonicity and merge, table-driven.
2. **Property** (`testing/quick`, seeded) — for any set of entities and operations, replicas that
   applied the same set agree on a digest of their state, under random permutations, duplicated
   deliveries and injected partitions. Also: applying an operation twice equals applying it once.
3. **Partition simulator** — a deterministic scheduler that delivers operations to `N` replicas
   through drops, reorders and duplicate sends, then reconciles them all through the log. Seeded, so
   a failure is reproducible.
4. **Benchmarks** — `testing.B` for merge throughput and log append; measured bytes per operation
   and sync latency for a 200-op/6-hour offline scenario.
5. **Numbers are published** in `docs/results.md`, with the machine and the command that produced
   them.

## 10. Risks and open decisions

- **Scope.** The value is phases 1–2 (core + convergence proof). SDK adoption in `gestion-salon` and
  `salon-saas` is a separate work unit, and it is the one that produces the case study.
- **Competition.** ElectricSQL, PowerSync and Replicache exist. The answer is not that this is
  better; it is that the constraint here is different — low-end Android, metered mobile data, SQLite
  already in place, and conflict policy that must be a business decision. That answer goes in the
  README, because a reviewer will ask it in the first minute.
- **Business identity** stays outside the library, by design. If the demo makes it look solved, the
  demo is lying.

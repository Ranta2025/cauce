# Cauce — offline-first sync core

Feature: a reusable sync core (Go package + TypeScript SDK) that reconciles replicas edited while
disconnected. Design: `docs/design.md`. Phases 1–2 are in scope; SDK adoption in the apps is not.

## Specs

- **S1** Delta sync by cursor. A replica pushes its pending operations and pulls only what it missed:
  `GET /v1/sync/pull?since=<seq>` returns operations with `seq > since` in order. No full downloads,
  no HTTP cache standing in for a delta. *(Derived from the approved plan, Log L2.)*

- **S2** No duplicates. The user's words: «esa herramienta va a evitar datos duplicados ?». Pushing
  the same `op_id` twice stores it once and returns the original `seq`; a retried `create` on an
  existing entity applies as `set`, so it cannot duplicate a row. Restating what `salon-saas` already
  does (`offlineQueue.ts:37-47`), and it must not regress.

- **S3** Field-level merge. Two replicas editing different fields of the same entity both survive:
  each field is a register applied only when `op.hlc > field.hlc`.

- **S4** Nothing discarded silently. The user's words: «cuando los dos lados no coinciden, sin perder
  trabajo de nadie». An edit that loses stays in the log, and `Conflicts()` reports the field, the
  losing clock and what beat it (`superseded_by_delete`). Only an operation the engine cannot
  understand — malformed, unknown kind, wrong replica — is rejected: it comes back in the push
  response with its reason and is not stored, because storing an operation the engine cannot parse
  would mean storing bytes it cannot interpret. This is the difference from today's `409`-and-drop
  (`frontend/src/lib/offlineQueue.ts:63-70`).

- **S5** Delete versus edit. A `delete` records a tombstone (its `hlc`, fields kept). The tombstone
  wins over older edits, and an edit newer than the tombstone does not resurrect the row: only an
  explicit `create` strictly newer does. The winner is computed from the two registers, never from
  transient state, because deciding on "is the row currently deleted" would make the result depend
  on arrival order and break S6.

- **S6** Convergence. For any two replicas that applied the same set of operations, the materialised
  state is identical, whatever the order, duplication or partition. Asserted by seeded property tests
  over `testing/quick`, not by example tests alone.

- **S7** Measured numbers. Benchmarks for merge throughput and log append, plus measured bytes per
  operation and reconcile latency for a 200-operation offline scenario, published in
  `docs/results.md` with the command that produced them.

- **S8** Tenant isolation. Every operation is scoped to a `tenant_id` supplied by the host app; a
  cross-tenant operation is rejected, never applied.

- **S9** Reusable without redesign. Embeds as a Go package in an existing backend: the library owns the
  operation log and the merge, the host supplies an `Applier` that writes its own business tables with
  its own schema. No requirement to change `salon-saas` or `mipyme-os` architecture.

- **S10** Replicas exchange operations over a wire format both SDKs implement: one JSON shape defined
  by the Go types, round-tripped by the TypeScript client.

## Tasks

| ID | Spec | What | Route | Commit |
| --- | --- | --- | --- | --- |
| T1 | S6 | HLC: `Send`/`Receive`, total order, monotonicity under clock regression | inline | `cb3887c` |
| T2 | S1,S2 | Operation model + in-memory log with per-tenant `seq` and `op_id` idempotency | inline | `9bbc6e6`, `6ef9799` |
| T3 | S3,S4,S5 | Merge engine: per-field LWW, tombstone policy, conflict records | inline | `f204cac` |
| T4 | S6 | Seeded property tests: permutation, duplicate delivery, convergence digest | inline | `61168bf` |
| T5 | S6 | Partition simulator: N replicas, drops, reorders, reconcile through the log | inline | `d7baef7` |
| T6 | S1,S8 | HTTP server: `push`/`pull` with cursors, tenant scoping, explicit rejections | worker | `69fbf05` |
| T7 | S9 | `Applier` port + Postgres adapter + migration for `sync_ops` | worker + inline | `e6a1ed8`, `8cd4730` |
| T8 | S7 | Benchmarks and `docs/results.md` with measured numbers | inline | _(pending this commit)_ |
| T9 | S10 | TypeScript SDK: same wire format, `node --test` | worker | `f63d866` |
| T10 | S7 | Two-device demo: CLI that cuts the network, edits both sides, reconnects | worker | _(this commit)_ |
| T11a | S10 | Dart client at parity with TypeScript, same golden bytes | worker | _(this commit)_ |
| T11b | — | Adopt in `gestion-salon`, replacing the pending T4/T5 of `cliente-movil-salon.md`. Blocked on two decisions: 187 uncommitted lines in that app, and Cauce endpoints on the `salon-saas` backend it syncs against (production) | _later_ | _(pending)_ |
| T12 | — | Replace the `409`-drop path in `salon-saas` | _later_ | _(pending)_ |
| T13 | S7 | Batch `Append`: one durable commit per push instead of one per operation (measured at ~2 ms each, 490 ops/s) | inline | _(pending)_ |

## Log

- **L1** — Rafael, original request: «perfecto vamos a realizar ese proyecto, crea una carpeta y empieza
  a planificar todo bien , el stack , la tecnologia que se va a usar todas las tareas, y cuando este
  todo amarrado empieza»
- **L2** — Approval of the proposed direction, after three clarifying rounds. Rafael's own words:
  «quiero hacer algo muy completo que desmuestre habilidades», «no quiero repetir la misma plantilla»,
  «ya creo que entendi lo que sugieres es una herramienta que como varias dispositivos andan agregando
  datos constantemente esa herramienta va a evitar datos duplicados ?». Correction recorded in the same
  thread: duplicates are the solved part (S2); the project is divergence (S3–S6).
- **L3** — Evidence read before planning (2026-12-12): `gestion-salon` one-way pull with no tombstone
  propagation; `salon-saas` client queue with idempotency but `409`-and-drop on conflict; `mipyme-os`
  no client sync; zero benchmarks, fuzz, load tests or metrics across the four repositories inspected.
  `inventario-mipyme` unavailable on disk: unverified.
- **L4** — Decisions taken while implementing, each recorded where it happened because the documents
  had to change to match the code:
  - Delete versus edit. The first design rejected an edit on a deleted row. That reads transient
    state to decide, which makes the outcome depend on arrival order and breaks S6. Changed: the
    edit always merges into its field register, the tombstone wins regardless, and `Conflicts()`
    reports the loss afterwards (design §5, `merge.go`).
  - The pull cursor. The first implementation answered the tenant head. With a page cut short by
    `limit`, that hands the client a cursor past every operation it did not receive, and those are
    lost without an error. Changed: `cursor` is where to continue, `head` is informational on push
    (`syncapi/api.go`, design §6). A test follows the cursor over a clamped page: all 600 operations
    arrive, where the old behaviour saw 200.
  - T13 added after measuring: the server commits once per operation while pushing a batch, at
    ~2 ms each. Recorded, not silently accepted (`docs/results.md`).
  - `StoredOp.Status`/`RejectWhy` removed: nothing wrote them, and a malformed operation is answered
    in the push response rather than stored as bytes the engine cannot interpret.

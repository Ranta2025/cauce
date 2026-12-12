# Cauce

Offline-first sync core for apps whose data lives on several devices and keeps being edited while
the network is gone.

You keep your database, your auth and your architecture. Cauce owns the part that is genuinely hard:
deciding what happens when two devices disagree, without losing anyone's work and without silent
divergence.

```text
phone A ──► local SQLite ──┐
                           ├── Cauce push/pull ──► operation log ──► your tables
phone B ──► local SQLite ──┘        (delta, by cursor)
```

Status: in development. Design in [`docs/design.md`](docs/design.md), measured numbers in
[`docs/results.md`](docs/results.md), work breakdown in [`odd/tasks/cauce-core.md`](odd/tasks/cauce-core.md).

**560 bytes per operation on the wire, and a 200-operation offline day reconciles across five
devices in under 2 ms of CPU.** Every number in that document comes with the command that produced
it.

## Why not ElectricSQL, PowerSync or Replicache

Those are good and you should reach for them when the constraint is bandwidth on a modern phone.
Cauce exists because the constraint here is different: low-end Android devices, metered mobile data
where a sync round trip costs money, SQLite already in place, and a conflict rule that has to be a
business decision rather than a generic merge. It is the consolidation of three hand-written
implementations into one with tests that prove convergence.

## Non-goals

Not a database, not a backend-as-a-service, not an auth system, not a general CRDT library, and it
does not guess business identity: two devices that create "the same customer" keep two ids unless
your app says what identifies a customer.

## Layout

| Path | Contents |
| --- | --- |
| `docs/design.md` | Problem, data model, HLC, merge rules, protocol, stack |
| `odd/tasks/` | Specs and tasks |
| `internal/` | HLC, operation log, merge engine |
| `sdk/ts/` | TypeScript client |

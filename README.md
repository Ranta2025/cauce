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

## Demo

```bash
go run ./cmd/cauce-demo
```

Two devices sync one client over the real HTTP endpoints, the network is cut while each edits her
differently, and the program prints what the merge decides — this is its exact recorded output.

```text
Cauce demo: two devices, one shared log, and the network cut in between.

setup     server      syncapi over cauce.MemoryLog, one tenant "demo", real HTTP
setup     device A    replica "A", wall clock 12:00:00 UTC
setup     device B    replica "B", wall clock 11:58:00 UTC, two minutes behind A
setup     clock       hybrid logical clock, shown as wall+counter+replica: 12:00:00.000+1 B

[1] online: A creates the client, then both devices sync

A         write       create client/maria  name="María" phone="555-0100"  hlc 12:00:00.000+0 A
A         sync        pushed 1, pulled 1, cursor 1
B         sync        pushed 0, pulled 1, cursor 1
A         state       client/maria  name="María" phone="555-0100"  deleted=false
B         state       client/maria  name="María" phone="555-0100"  deleted=false
both      agree       state digest d444b1ad9b89 is identical on A and B

[2] offline: the link is cut and both devices keep editing

link      cut         every request fails in the transport, so nothing reaches the log
A         write       delete client/maria  hlc 12:00:02.000+0 A
B         write       set client/maria  phone="555-0199"  hlc 12:00:00.000+2 B
A         sync        unreachable, 1 operation still queued
B         sync        unreachable, 1 operation still queued
A         state       client/maria  name="María" phone="555-0100"  deleted=true
B         state       client/maria  name="María" phone="555-0199"  deleted=false
both      differ      A believes the client is deleted, B believes she still exists

[3] online again: sync both devices until nothing is pending

round 1   A           pushed 1, pulled 1, cursor 2
round 1   B           pushed 1, pulled 2, cursor 3
round 2   A           pushed 0, pulled 1, cursor 3
round 2   B           pushed 0, pulled 0, cursor 3
both      idle        no pending operations, both cursors = the log cursor 3
A         state       client/maria  name="María" phone="555-0199"  deleted=true
B         state       client/maria  name="María" phone="555-0199"  deleted=true
both      agree       state digest 481430bd0481 is identical on A and B

[4] conflict report: the work that lost

A         conflict    client/maria  field=phone  reason=superseded_by_delete
A         timestamps  lost 12:00:00.000+2 B  to 12:00:02.000+0 A

Both devices now hold exactly the same state. B's phone edit was not discarded: it is still
in the log and reported above as the edit that lost, because A's delete carries the newer
timestamp — B's clock runs behind, and the merge compares clocks, never the order the edits
arrived in. That is the point: devices disagree while offline, reconnect in any order, and
still end up with one shared version of the truth, without losing anyone's work.
```

## Layout

| Path | Contents |
| --- | --- |
| `docs/design.md` | Problem, data model, HLC, merge rules, protocol, stack |
| `odd/tasks/` | Specs and tasks |
| `internal/` | HLC, operation log, merge engine |
| `sdk/ts/` | TypeScript client |
| `sdk/dart/` | Dart client (same wire format, for the Flutter app) |

# Measured results

Every number here was produced by a command in this file, on the machine below, on 2026-12-12.
Reproduce them rather than trusting them.

```
go version go1.27.4 linux/amd64
8 threads · AMD Ryzen 3 7320U with Radeon Graphics
module github.com/Ranta2025/cauce, go 1.26.0
```

## Command

```bash
go test -run '^$' -bench . -benchmem -benchtime 200ms ./...
```

## Merge engine

| Benchmark | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| `ApplyUniqueEntities` (each write its own row) | 2,120 | 1,221 | 6 |
| `ApplyContendedField` (every write, same row and field) | 526 | 64 | 3 |
| `ClockSend` (the hybrid logical clock alone) | 84 | 0 | 0 |

The contended case is **faster** than the unique one, which is the opposite of intuition and worth
reading carefully: when a write loses, it only compares clocks, so a replica that is far behind
costs almost nothing to catch up. The expensive path is a write that wins and has to allocate.

`ClockSend` at 84 ns with zero allocations is what makes it usable per operation instead of once per
batch.

## Cost of one operation on the wire

```bash
go test -run '^$' -bench 'BenchmarkOpEncode' -benchmem ./...
```

| Benchmark | ns/op | B/op |
| --- | ---: | ---: |
| `OpEncode` (JSON) | 3,321 | **560** |

**560 bytes per operation.** That is the number this project exists for: a seller who edits all day
on a metered connection pays 560 bytes per edit, not a full row re-download and not a page reload.
Two hundred edits made during an offline day are about **112 KB** to push when the network returns.

JSON at 3.3 µs/op is the slowest thing measured here, and it is the obvious first target if the byte
count ever becomes the constraint. It is not the constraint today.

## Log, in memory

| Benchmark | ns/op | B/op |
| --- | ---: | ---: |
| `LogAppend` (`MemoryLog`) | 1,107 | 870 |

The floor. Everything below adds the driver, the network and the commit on top.

## Log, in PostgreSQL 16

```bash
docker run -d --rm --name cauce-bench -e POSTGRES_PASSWORD=cauce \
  -e POSTGRES_DB=cauce -p 55435:5432 postgres:16
CAUCE_PG_DSN='postgres://postgres:cauce@127.0.0.1:55435/cauce?sslmode=disable' \
  go test -run '^$' -bench 'BenchmarkAppend' -benchmem -benchtime 200ms ./store/postgres/
```

| Benchmark | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| `Append` (one operation, one transaction) | 2,044,537 | 4,367 | 76 |

**About 2 ms per operation, roughly 490 operations per second**, against a container on the same
machine over loopback — so no network latency is included and this is the *optimistic* case.

Where it goes: each `Append` is a read to answer a retry, then one transaction that allocates the
sequence, inserts, and commits. The commit is durable, which means an fsync, and the fsync is
almost the whole 2 ms. That is the price of the guarantee that an acknowledged operation survives a
crash — and it is the correct price to pay for the first version.

**It is also a known, measured inefficiency, stated rather than hidden:** the HTTP layer pushes a
*batch* of operations but calls `Append` once per operation, so a 200-operation push does 200
durable commits instead of one. A batch `Append` would collapse that to a single fsync. It is
recorded as follow-up work, not quietly tolerated.

## Reconciling an offline day

```bash
go test -run '^$' -bench 'BenchmarkReconcile' -benchmem ./...
```

| Benchmark | ms/op | B/op |
| --- | ---: | ---: |
| 200 operations, 2 replicas, faulty link | 0.86 | 654,544 |
| 200 operations, 5 replicas, faulty link | 1.73 | 1,131,989 |

One full reconciliation of a 200-operation backlog across five devices takes **under 2 ms of CPU**,
with the link dropping, duplicating and reordering messages until every replica converges. The cost
grows with the number of replicas because every replica pulls the whole log: at this scale the
reconcile is free, and the number that will matter later is not the merge but the bytes each replica
downloads.

## What these numbers do not prove

- **Single machine.** Everything ran on one Ryzen 3 over loopback. Real mobile data has latency, and
  a bad network is what the sync has to survive.
- **No concurrent load.** The server numbers are one client pushing in a loop, not many devices at
  once.
- **Small log.** The benchmarks write hundreds of operations, not millions. `Since` is indexed on
  `(tenant_id, seq)`, but an index that is fast at 600 rows can stop being fast.
- **No battery or memory measurement.** The offline story is about cheap phones; nothing here says
  how it behaves on a 2 GB Android device, which is the next thing worth measuring.

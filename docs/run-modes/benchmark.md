# Run Modes — Benchmark: standalone against one-replica raft

> **Status: INFORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-08
> Measurements to inform the default run mode (#1779). The default stays
> `mode: raft`; nothing here changes it.

<!--
Copyright 2026 Jeremy Hahn
Licensed under the Apache License, Version 2.0
-->

## What is compared

The same `qrdbd` binary (tags `codec_json raft qrdb_sql qrdb_mysql
qrdb_vector`), started once with `--mode standalone` and once with
`--mode raft` as a one-replica group (`--discovery static --peers 1=<addr>
--shard-id 1 --replica-id 1`). Everything else is identical: the config file
(a pebble `default` database), `--sm mvcc`, the gRPC and MySQL listeners, mTLS,
and the work directory on the same disk. KV writes use the client's default
write option, `Sync`, in both modes.

Each run starts a fresh node on an empty data directory, and measures:

- **First boot**: process start, the first-boot init (the `qrdb init`
  ceremony with fixed test PINs, as the integration harness runs it), up to
  the first answered KV read. The harness's own setup in that span, the
  bench tenant and its operator user (see below), is timed apart and
  taken out of the first boot.
- **Workloads**, each at 1, 8 and 64 concurrent clients sharing one cell's
  operations: `kv-put`, `kv-get`, `kv-range` (a prefix scan over ten
  consecutive keys) over gRPC; `sql-insert`, `sql-select` (by primary key)
  over the MySQL protocol; `vector-upsert`, `vector-search` (32 dimensions,
  cosine, HNSW) over gRPC. The dimension is fixed by the harness's
  `DefaultConfig`; the results below were recorded at 32 dimensions.
- **Peak RSS** (`VmHWM`) and the **data-directory size** after the workloads.
- **Warm restart**: a clean stop, then a second boot on the same data
  directory up to the first answered read.
- **Crash recovery**: 500 synced writes, `SIGKILL`, restart, up to the read
  of the last write.

Modes alternate their order between runs so neither one always runs second.

The KV and vector workloads, and the startup probe, run as a certificate-only
user holding the built-in operator role in a tenant of its own (the bench
tenant), not as the bootstrap admin: on a FIPS 140-only node the bootstrap
admin is no data principal and the system tenant holds no vector namespace,
so every posture uses the same principal. On first boot the bootstrap admin
creates that tenant, its first admin creates the user, and the user's
certificate binding is enrolled. The SQL workloads run as the first admin of
the SQL tenant.

## How to run it

```bash
make bench-run-modes                                  # full defaults
make bench-run-modes RUNMODES_ARGS=-smoke             # 1 client, 1 run, KV only
make bench-run-modes RUNMODES_ARGS="-work /data/bench -clients 1,8,64 -runs 3 -ops 1000 -keys 500"
```

The command is `test/performance/runmodes/cmd/benchrunmodes`; it builds
without a build tag of its own and refuses a `-qrdbd` that is not an
executable file. The SQL workloads' tenant, database and MySQL protocol are
provisioned through the Go SDK admin client, so the harness starts no process
besides `qrdbd`; `-commit` records the commit the binaries were built from
(`make bench-run-modes` passes `HEAD`). Each invocation runs in a new `invocation-*` directory beneath
`-work`, so repeating a command on the same `-work` never reuses a node
directory an earlier one initialized (a node directory that is not empty is
refused). It writes JSON to `<work>/invocation-*/runmodes.json` and the tables
below to stdout. `go test ./test/performance/runmodes/` runs in the root unit
target: an in-process smoke of the same workload code in both modes, and a
real `qrdbd` in both modes through first boot, warm restart and recovery
after `SIGKILL`.

## Results (reduced scale)

**Recorded with an earlier harness.** These results predate the bench
tenant: the KV and vector workloads ran as the bootstrap admin in the system
tenant, and the first boot had no principal creation to exclude. They have
not been re-run with the current harness.

Run on 2026-12-08 (13:50–13:55 UTC) at commit `bb535f069`, go1.27.4
linux/amd64, 112 CPUs (`nproc`, Intel Xeon Gold 6258R @ 2.70GHz), in a lane
container with the work directory on its overlay root filesystem (`df -T`:
`overlay`). Arguments: `-clients 1,8,64 -runs 3 -ops 1000 -keys 500`. Each
cell is the mean over 3 runs, with the range and the coefficient of variation
in parentheses.

**The host was heavily shared**: the load average (`/proc/loadavg`, 1/5/15
min) was 178.8/146.4/108.3 before the run and 109.7/133.7/114.0 after it, on
112 CPUs. Many throughput cells vary 20–70% between runs, so a difference
smaller than the ranges below is noise, not a mode effect. A quiet-host run at
full scale is still needed before any throughput claim.

| workload | clients | mode | ops/s | p50 ms | p99 ms |
|---|---:|---|---:|---:|---:|
| kv-put | 1 | standalone | 526 (403-598, cv 20.5%) | 1.62 (1.41-1.92, cv 16.5%) | 6.24 (4.88-8.20, cv 27.9%) |
| kv-put | 1 | raft | 370 (255-441, cv 27.1%) | 2.27 (1.91-2.82, cv 21.5%) | 10.16 (7.55-12.26, cv 23.6%) |
| kv-put | 8 | standalone | 2752 (1929-3419, cv 27.5%) | 2.41 (1.86-3.36, cv 34.6%) | 8.51 (6.88-10.94, cv 25.2%) |
| kv-put | 8 | raft | 1471 (749-1981, cv 43.7%) | 4.90 (3.21-7.65, cv 49.2%) | 22.08 (14.61-35.60, cv 53.2%) |
| kv-put | 64 | standalone | 4462 (3572-5082, cv 17.7%) | 12.95 (11.57-14.94, cv 13.6%) | 27.55 (20.45-36.87, cv 30.6%) |
| kv-put | 64 | raft | 3042 (1812-3938, cv 36.2%) | 18.37 (13.34-26.96, cv 40.7%) | 63.34 (35.26-108.16, cv 61.9%) |
| kv-get | 1 | standalone | 499 (299-602, cv 34.7%) | 1.45 (1.26-1.81, cv 21.7%) | 13.81 (5.41-28.64, cv 93.3%) |
| kv-get | 1 | raft | 476 (352-563, cv 23.2%) | 1.66 (1.25-2.13, cv 26.7%) | 8.36 (7.69-8.81, cv 7.0%) |
| kv-get | 8 | standalone | 1383 (769-1824, cv 39.7%) | 3.30 (2.15-5.41, cv 55.5%) | 60.55 (28.91-80.42, cv 45.7%) |
| kv-get | 8 | raft | 3048 (1426-4805, cv 55.6%) | 2.06 (1.44-2.68, cv 29.9%) | 11.61 (6.64-17.46, cv 47.1%) |
| kv-get | 64 | standalone | 3042 (2580-3809, cv 22.0%) | 17.77 (12.76-24.11, cv 32.6%) | 82.60 (37.87-142.76, cv 65.5%) |
| kv-get | 64 | raft | 3966 (3259-5359, cv 30.4%) | 13.28 (10.96-14.82, cv 15.4%) | 47.57 (27.03-59.70, cv 37.6%) |
| kv-range | 1 | standalone | 557 (431-700, cv 24.4%) | 1.36 (1.19-1.49, cv 11.4%) | 5.34 (2.27-7.12, cv 50.0%) |
| kv-range | 1 | raft | 411 (356-492, cv 17.5%) | 1.77 (1.45-1.99, cv 16.0%) | 13.36 (10.61-15.28, cv 18.3%) |
| kv-range | 8 | standalone | 3517 (3382-3779, cv 6.5%) | 1.92 (1.81-2.00, cv 5.0%) | 7.85 (6.44-8.66, cv 15.6%) |
| kv-range | 8 | raft | 2157 (1288-3492, cv 54.4%) | 3.04 (1.75-4.25, cv 41.0%) | 19.44 (10.12-29.81, cv 50.8%) |
| kv-range | 64 | standalone | 4941 (3233-6459, cv 32.8%) | 12.21 (9.52-15.55, cv 25.1%) | 30.41 (18.77-50.80, cv 58.3%) |
| kv-range | 64 | raft | 3450 (2504-5290, cv 46.2%) | 16.80 (9.75-23.49, cv 41.0%) | 57.42 (29.97-98.01, cv 62.5%) |
| sql-insert | 1 | standalone | 263 (216-322, cv 20.6%) | 3.21 (2.67-3.77, cv 17.1%) | 12.90 (6.68-18.21, cv 45.1%) |
| sql-insert | 1 | raft | 168 (122-196, cv 23.7%) | 5.19 (4.41-6.46, cv 21.4%) | 27.23 (16.71-45.77, cv 59.1%) |
| sql-insert | 8 | standalone | 1586 (1256-2155, cv 31.2%) | 4.03 (2.86-5.18, cv 28.8%) | 27.79 (9.17-56.01, cv 89.4%) |
| sql-insert | 8 | raft | 565 (359-757, cv 35.3%) | 13.09 (8.90-18.34, cv 36.8%) | 57.81 (28.60-107.17, cv 74.4%) |
| sql-insert | 64 | standalone | 1705 (1433-2021, cv 17.4%) | 29.32 (22.17-33.61, cv 21.3%) | 145.17 (120.19-192.14, cv 28.0%) |
| sql-insert | 64 | raft | 690 (462-926, cv 33.7%) | 92.78 (66.79-123.81, cv 31.1%) | 187.99 (116.75-273.85, cv 42.3%) |
| sql-select | 1 | standalone | 449 (372-529, cv 17.4%) | 2.22 (1.77-2.63, cv 19.5%) | 5.19 (4.08-6.78, cv 27.3%) |
| sql-select | 1 | raft | 267 (235-314, cv 15.6%) | 3.67 (3.04-4.11, cv 15.2%) | 7.53 (6.05-8.82, cv 18.5%) |
| sql-select | 8 | standalone | 1901 (1593-2240, cv 17.1%) | 3.48 (2.86-4.10, cv 17.8%) | 12.56 (10.72-15.26, cv 19.1%) |
| sql-select | 8 | raft | 1201 (988-1551, cv 25.4%) | 5.86 (4.77-6.55, cv 16.3%) | 17.26 (10.97-21.76, cv 32.5%) |
| sql-select | 64 | standalone | 1933 (1761-2065, cv 8.1%) | 26.31 (23.09-30.52, cv 14.5%) | 91.47 (83.88-95.63, cv 7.2%) |
| sql-select | 64 | raft | 1495 (1210-1803, cv 19.9%) | 41.72 (33.93-48.66, cv 17.7%) | 63.34 (52.47-81.73, cv 25.3%) |
| vector-upsert | 1 | standalone | 346 (230-431, cv 30.1%) | 2.64 (2.02-3.42, cv 26.9%) | 11.07 (5.66-20.51, cv 74.1%) |
| vector-upsert | 1 | raft | 326 (209-453, cv 37.4%) | 2.86 (2.06-3.66, cv 28.0%) | 11.41 (4.54-22.40, cv 84.3%) |
| vector-upsert | 8 | standalone | 1130 (742-1499, cv 33.5%) | 6.55 (5.20-8.39, cv 25.2%) | 23.86 (8.99-40.62, cv 66.6%) |
| vector-upsert | 8 | raft | 1214 (767-1799, cv 43.6%) | 6.01 (4.09-7.34, cv 28.4%) | 58.21 (8.35-144.48, cv 128.9%) |
| vector-upsert | 64 | standalone | 1477 (614-2312, cv 57.5%) | 41.80 (25.00-65.66, cv 50.8%) | 211.55 (40.63-455.45, cv 102.5%) |
| vector-upsert | 64 | raft | 2115 (1757-2558, cv 19.2%) | 29.20 (22.73-36.30, cv 23.3%) | 41.71 (34.67-45.85, cv 14.7%) |
| vector-search | 1 | standalone | 503 (362-591, cv 24.5%) | 1.72 (1.31-2.25, cv 28.0%) | 6.53 (4.04-9.78, cv 45.2%) |
| vector-search | 1 | raft | 517 (446-572, cv 12.5%) | 1.73 (1.55-1.99, cv 13.2%) | 4.47 (3.18-5.51, cv 26.5%) |
| vector-search | 8 | standalone | 2146 (855-3766, cv 69.1%) | 4.01 (1.78-6.75, cv 62.9%) | 25.96 (6.99-54.63, cv 97.3%) |
| vector-search | 8 | raft | 3123 (1568-4212, cv 44.3%) | 2.29 (1.65-3.36, cv 40.7%) | 11.50 (6.08-21.54, cv 75.7%) |
| vector-search | 64 | standalone | 3251 (1429-5564, cv 64.9%) | 22.26 (10.61-37.12, cv 60.8%) | 70.34 (22.22-121.11, cv 70.4%) |
| vector-search | 64 | raft | 4556 (2997-5753, cv 31.0%) | 13.86 (9.79-20.10, cv 39.6%) | 31.66 (29.89-34.30, cv 7.4%) |

| mode | first boot s | warm restart s | crash recovery s | peak RSS MiB | disk MiB |
|---|---:|---:|---:|---:|---:|
| standalone | 0.957 (0.608-1.645, cv 62.3%) | 1.604 (1.343-1.910, cv 17.9%) | 1.467 (1.351-1.652, cv 11.0%) | 250.9 (248.5-254.7, cv 1.3%) | 7.9 (7.9-7.9, cv 0.1%) |
| raft | 0.915 (0.776-1.005, cv 13.4%) | 1.363 (1.183-1.613, cv 16.4%) | 1.287 (1.133-1.387, cv 10.5%) | 249.8 (246.9-251.2, cv 1.0%) | 72.1 (72.1-72.2, cv 0.0%) |

## What the numbers support

Only results whose ranges across the three runs do not overlap are read here.
The default stays `mode: raft`; these numbers inform that decision and do not
make it.

- **SQL writes favour standalone.** `sql-insert` is faster in standalone at
  every client count, with the ranges apart at 1, 8 and 64 clients: about
  1.6× at 1 client (263 against 168 ops/s), 2.8× at 8 (1586 against 565) and
  2.5× at 64 (1705 against 690), with a lower p50 at each count.
- **SQL reads favour standalone at 1 and 8 clients**: `sql-select` is about
  1.7× (449 against 267 ops/s) and 1.6× (1901 against 1201) faster, ranges
  apart. At 64 clients the throughput ranges overlap; there raft's p99 sits
  wholly below standalone's (52–82 ms against 84–96 ms).
- **Multi-client synced KV writes**: at 8 clients the standalone `kv-put`
  p99 (6.9–10.9 ms) sits wholly below raft's (14.6–35.6 ms), consistent
  with the extra raft log append per write; the throughput ranges touch
  (1929–3419 against 749–1981 ops/s) and are not read.
- **Memory is the same**: peak RSS is about 250 MiB in both modes (ranges
  overlap, CV at most 1.3%).
- **Disk**: raft's data directory carries a fixed cost of about 64 MiB
  (`wal/`, `nodehost/`) that standalone does not have: 72.1 MiB against
  7.9 MiB.
- **First boot, warm restart and crash recovery**: the ranges overlap in all
  three. The earlier run's slower standalone warm restart did not reproduce
  (1.3–1.9 s against 1.2–1.6 s).

Not supported by this run: any claim about KV reads, ranges or vectors, KV
write throughput, or SQL read throughput at 64 clients. Those ranges overlap
on this host, some by a factor of three between runs.

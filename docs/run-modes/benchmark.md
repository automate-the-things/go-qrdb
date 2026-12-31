# Run Modes — Benchmark: standalone against one-replica raft

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-23
> Measurements to inform the default run mode. The default stays
> `mode: raft`; nothing here changes it.

<!--
Copyright (c) 2026 Jeremy Hahn
Copyright (c) 2026 Automate The Things, LLC

This file is part of go-qrdb.

go-qrdb is dual-licensed:

1. GNU Affero General Public License v3.0 (AGPL-3.0)
   See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html

2. Commercial License
   Contact licensing@automatethethings.com for commercial licensing options.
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

| Flag | Default |
|---|---|
| `-qrdbd` | `bin/runmodes/qrdbd` |
| `-commit` | empty |
| `-work` | a new temporary directory |
| `-clients` | `1,8,64` |
| `-runs` | `3` |
| `-ops` (per workload cell, shared by the clients) | `2000` |
| `-duration` (upper bound of one cell) | `0`, meaning run every operation |
| `-keys` | `1000` |
| `-workloads` | `kv,sql,vector` |
| `-modes` | `standalone,raft` |
| `-out` | `<work>/invocation-*/runmodes.json` |
| `-smoke` | off |
| `-timeout` | `2h` |

Without `RUNMODES_ARGS` the defaults apply, so the first example runs 2000
operations per cell.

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

Run on 2026-12-11 (11:53–11:59 UTC) at commit `a4861df57`, go1.27.4
linux/amd64, 112 CPUs (`nproc`, Intel Xeon Gold 6258R @ 2.70GHz), in a
container with the work directory on an `xfs` disk (`df -T`).
Arguments: `-clients 1,8,64 -runs 3 -ops 1000 -keys 500`. Each cell is the
mean over 3 runs, with the range and the coefficient of variation in
parentheses. The KV and vector workloads ran as the bench tenant's operator
user, and the first boot excludes that principal's creation.

**The host was heavily shared**: the load average (`/proc/loadavg`, 1/5/15
min) was 112.8/136.8/151.1 before the run and 92.1/114.0/137.8 after it, on
112 CPUs. Throughput cells vary by up to 35% CV between runs, so a difference
smaller than the ranges below is noise, not a mode effect. A quiet-host run at
full scale is still needed before any throughput claim.

| workload | clients | mode | ops/s | p50 ms | p99 ms |
|---|---:|---|---:|---:|---:|
| kv-put | 1 | standalone | 512 (448-546, cv 10.9%) | 1.75 (1.63-1.89, cv 7.6%) | 5.88 (4.54-7.49, cv 25.4%) |
| kv-put | 1 | raft | 372 (296-443, cv 19.8%) | 2.38 (2.05-2.73, cv 14.3%) | 8.22 (6.15-10.51, cv 26.6%) |
| kv-put | 8 | standalone | 3201 (2154-3747, cv 28.4%) | 2.13 (1.78-2.71, cv 23.7%) | 8.60 (6.15-13.19, cv 46.3%) |
| kv-put | 8 | raft | 2201 (2112-2261, cv 3.6%) | 3.29 (3.25-3.35, cv 1.6%) | 8.87 (7.35-9.68, cv 14.8%) |
| kv-put | 64 | standalone | 4645 (3991-5196, cv 13.1%) | 12.30 (10.32-14.44, cv 16.8%) | 31.22 (28.83-35.08, cv 10.8%) |
| kv-put | 64 | raft | 2872 (2631-3144, cv 9.0%) | 19.38 (18.31-20.19, cv 5.0%) | 48.25 (41.78-54.60, cv 13.3%) |
| kv-get | 1 | standalone | 660 (520-791, cv 20.6%) | 1.40 (1.12-1.75, cv 23.1%) | 4.33 (2.88-5.75, cv 33.2%) |
| kv-get | 1 | raft | 599 (587-606, cv 1.7%) | 1.55 (1.54-1.56, cv 0.4%) | 3.76 (3.31-4.43, cv 15.8%) |
| kv-get | 8 | standalone | 3406 (2397-4385, cv 29.2%) | 1.84 (1.38-2.29, cv 24.5%) | 9.49 (7.10-12.36, cv 28.1%) |
| kv-get | 8 | raft | 3969 (3869-4093, cv 2.9%) | 1.73 (1.62-1.88, cv 7.9%) | 6.63 (5.56-8.18, cv 20.8%) |
| kv-get | 64 | standalone | 5451 (5032-6147, cv 11.1%) | 10.12 (9.26-10.60, cv 7.3%) | 27.91 (26.81-29.67, cv 5.5%) |
| kv-get | 64 | raft | 4833 (3839-5595, cv 18.6%) | 11.97 (9.34-15.12, cv 24.4%) | 30.34 (24.27-39.75, cv 27.2%) |
| kv-range | 1 | standalone | 593 (491-702, cv 17.8%) | 1.59 (1.32-1.83, cv 15.9%) | 4.37 (3.16-6.03, cv 34.0%) |
| kv-range | 1 | raft | 493 (425-556, cv 13.3%) | 1.84 (1.65-1.99, cv 9.5%) | 4.37 (3.77-5.35, cv 19.6%) |
| kv-range | 8 | standalone | 3419 (2794-4137, cv 19.8%) | 1.86 (1.65-2.02, cv 10.1%) | 9.56 (5.42-16.23, cv 60.9%) |
| kv-range | 8 | raft | 3633 (3455-3968, cv 8.0%) | 1.92 (1.84-2.06, cv 6.2%) | 6.43 (4.64-8.52, cv 30.5%) |
| kv-range | 64 | standalone | 4224 (3662-4750, cv 12.9%) | 13.47 (12.09-14.71, cv 9.8%) | 31.83 (26.70-34.83, cv 14.0%) |
| kv-range | 64 | raft | 4201 (3588-4586, cv 12.8%) | 13.39 (12.18-15.58, cv 14.2%) | 33.05 (30.21-36.04, cv 8.8%) |
| sql-insert | 1 | standalone | 336 (288-403, cv 17.8%) | 2.59 (2.34-2.87, cv 10.4%) | 9.33 (6.21-13.54, cv 40.5%) |
| sql-insert | 1 | raft | 218 (206-236, cv 7.4%) | 4.18 (3.90-4.54, cv 7.8%) | 9.63 (9.03-10.64, cv 9.2%) |
| sql-insert | 8 | standalone | 1707 (1013-2095, cv 35.3%) | 4.21 (3.18-6.20, cv 40.9%) | 17.92 (9.77-34.02, cv 77.8%) |
| sql-insert | 8 | raft | 868 (753-1012, cv 15.2%) | 8.48 (7.29-9.34, cv 12.6%) | 19.85 (13.49-27.59, cv 36.0%) |
| sql-insert | 64 | standalone | 1876 (1681-2116, cv 11.8%) | 26.57 (22.29-29.23, cv 14.1%) | 115.44 (87.15-161.08, cv 34.6%) |
| sql-insert | 64 | raft | 896 (622-1053, cv 26.6%) | 69.71 (56.43-93.81, cv 30.0%) | 140.62 (114.05-191.25, cv 31.2%) |
| sql-select | 1 | standalone | 472 (460-495, cv 4.3%) | 2.05 (2.01-2.10, cv 2.3%) | 5.11 (4.39-5.79, cv 13.7%) |
| sql-select | 1 | raft | 249 (208-272, cv 14.4%) | 3.90 (3.45-4.67, cv 17.0%) | 7.33 (6.59-8.65, cv 15.6%) |
| sql-select | 8 | standalone | 1743 (1369-2373, cv 31.5%) | 3.87 (2.76-4.82, cv 27.0%) | 15.18 (8.82-19.47, cv 37.0%) |
| sql-select | 8 | raft | 1174 (927-1340, cv 18.6%) | 6.41 (5.58-7.71, cv 17.8%) | 14.62 (12.12-18.73, cv 24.5%) |
| sql-select | 64 | standalone | 1895 (1643-2251, cv 16.7%) | 26.19 (19.27-31.19, cv 23.6%) | 99.89 (84.34-115.38, cv 15.5%) |
| sql-select | 64 | raft | 1428 (1149-1571, cv 16.9%) | 43.98 (39.04-52.67, cv 17.2%) | 63.64 (54.02-77.11, cv 18.9%) |
| vector-upsert | 1 | standalone | 342 (277-405, cv 18.8%) | 2.81 (2.35-3.33, cv 17.4%) | 6.95 (5.19-8.26, cv 22.8%) |
| vector-upsert | 1 | raft | 347 (291-400, cv 15.7%) | 2.75 (2.35-3.15, cv 14.5%) | 6.03 (5.02-7.00, cv 16.5%) |
| vector-upsert | 8 | standalone | 1247 (975-1553, cv 23.3%) | 6.15 (4.70-7.42, cv 22.3%) | 14.46 (11.35-19.19, cv 28.8%) |
| vector-upsert | 8 | raft | 1530 (1327-1647, cv 11.5%) | 4.91 (4.41-5.72, cv 14.4%) | 10.89 (10.29-12.05, cv 9.2%) |
| vector-upsert | 64 | standalone | 1983 (1881-2050, cv 4.6%) | 30.93 (29.98-31.45, cv 2.6%) | 45.21 (43.99-46.10, cv 2.4%) |
| vector-upsert | 64 | raft | 2076 (1942-2318, cv 10.1%) | 29.13 (25.73-31.33, cv 10.3%) | 45.78 (38.91-49.61, cv 13.0%) |
| vector-search | 1 | standalone | 530 (491-584, cv 9.1%) | 1.78 (1.59-1.99, cv 11.1%) | 5.06 (4.19-5.67, cv 15.3%) |
| vector-search | 1 | raft | 410 (300-536, cv 29.0%) | 2.36 (1.69-2.98, cv 27.3%) | 6.16 (4.11-7.97, cv 31.5%) |
| vector-search | 8 | standalone | 3009 (2082-3640, cv 27.2%) | 2.31 (1.91-3.01, cv 26.5%) | 8.07 (4.99-12.68, cv 50.5%) |
| vector-search | 8 | raft | 2755 (1806-3669, cv 33.8%) | 2.57 (1.85-3.45, cv 31.5%) | 10.42 (6.60-13.35, cv 33.2%) |
| vector-search | 64 | standalone | 4408 (4205-4605, cv 4.5%) | 11.91 (10.76-12.59, cv 8.4%) | 38.79 (34.09-41.94, cv 10.7%) |
| vector-search | 64 | raft | 3575 (2635-4653, cv 28.4%) | 17.23 (12.18-21.86, cv 28.2%) | 38.98 (28.27-52.59, cv 31.8%) |

| mode | first boot s | warm restart s | crash recovery s | peak RSS MiB | disk MiB |
|---|---:|---:|---:|---:|---:|
| standalone | 0.659 (0.615-0.744, cv 11.2%) | 1.252 (1.145-1.359, cv 8.5%) | 1.160 (1.090-1.291, cv 9.8%) | 251.1 (248.4-253.8, cv 1.1%) | 8.3 (8.3-8.4, cv 0.5%) |
| raft | 0.882 (0.827-0.968, cv 8.6%) | 1.241 (1.032-1.348, cv 14.5%) | 1.274 (1.129-1.504, cv 15.8%) | 252.8 (252.1-253.5, cv 0.3%) | 71.6 (71.6-71.6, cv 0.0%) |

## What the numbers support

Only results whose ranges across the three runs do not overlap are read here.
The default stays `mode: raft`; these numbers inform that decision and do not
make it.

- **SQL writes favour standalone.** `sql-insert` throughput is higher in
  standalone at every client count, ranges apart: about 1.5× at 1 client (288–403
  against 206–236 ops/s), 2.0× at 8 (1013–2095 against 753–1012; the ranges
  are apart by 1 op/s) and 2.1× at 64 (1681–2116 against 622–1053). The p50
  ranges are apart at each count (2.3–2.9 against 3.9–4.5 ms, 3.2–6.2 against
  7.3–9.3 ms, 22–29 against 56–94 ms); the p99 ranges overlap at each count.
- **SQL reads favour standalone in throughput and p50.** `sql-select` is
  about 1.9× at 1 client (460–495 against 208–272 ops/s), 1.5× at 8
  (1369–2373 against 927–1340) and 1.3× at 64 (1643–2251 against 1149–1571),
  with the p50 ranges apart at each count. The p99 favours standalone at 1
  client (4.4–5.8 against 6.6–8.7 ms), overlaps at 8, and favours raft at 64
  (54–77 ms against 84–115 ms).
- **KV writes**: at 1 client the standalone `kv-put` throughput (448–546
  against 296–443 ops/s) and p50 (1.6–1.9 against 2.1–2.7 ms) are ahead,
  ranges apart. At 8 clients only the p50 is apart (1.8–2.7 against
  3.25–3.35 ms); throughput and p99 overlap. At 64 clients throughput
  (3991–5196 against 2631–3144 ops/s), p50 (10.3–14.4 against 18.3–20.2 ms)
  and p99 (28.8–35.1 against 41.8–54.6 ms) all favour standalone, ranges
  apart, consistent with the extra raft log append per synced write.
- **First boot is shorter in standalone**: 0.62–0.74 s against 0.83–0.97 s,
  ranges apart, with the bench principal's creation excluded.
- **Memory is the same**: peak RSS is about 250 MiB in both modes (ranges
  overlap, CV at most 1.1%).
- **Disk**: raft's data directory carries a fixed cost of about 63 MiB
  (`wal/`, `nodehost/`) that standalone does not have: 71.6 MiB against
  8.3 MiB.

Not supported by this run: any claim about KV reads (`kv-get`), ranges
(`kv-range`) or vectors (`vector-upsert`, `vector-search`) at any client
count, KV write throughput or p99 at 8 clients, SQL write p99, SQL read p99
at 8 clients, or warm restart and crash recovery, whose ranges
overlap. The host was heavily shared; none of this is a full-scale or
quiet-host result.

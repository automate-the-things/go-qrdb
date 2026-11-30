# Run Modes — Benchmark: standalone against one-replica raft

> **Status: INFORMATIVE** · Scope: go-qrdb · Last verified: 2026-11-28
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
  the first answered KV read.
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

## How to run it

```bash
make bench-run-modes                                  # full defaults
make bench-run-modes RUNMODES_ARGS=-smoke             # 1 client, 1 run, KV only
make bench-run-modes RUNMODES_ARGS="-work /data/bench -clients 1,8,64 -runs 3 -ops 1000 -keys 500"
```

The command is `test/performance/runmodes/cmd/benchrunmodes` (build tag
`benchmark`). Each invocation runs in a new `invocation-*` directory beneath
`-work`, so repeating a command on the same `-work` never reuses a node
directory an earlier one initialized (a node directory that is not empty is
refused). It writes JSON to `<work>/invocation-*/runmodes.json` and the tables
below to stdout. `go test ./test/performance/runmodes/` runs in the root unit
target: an in-process smoke of the same workload code in both modes, and a
real `qrdbd` in both modes through first boot, warm restart and recovery
after `SIGKILL`.

## Results (reduced scale)

Run on 2026-11-28 at commit `8447a37fc`, go1.27.4 linux/amd64, 64 CPUs, work
directory on xfs over md RAID. Arguments: `-clients 1,8,64 -runs 3 -ops 1000
-keys 500`. Each cell is the mean over 3 runs, with the range and the
coefficient of variation in parentheses.

**The host was heavily shared**: the load average was 96–123 on 64 CPUs for
the whole run. Most throughput cells vary 40–100% between runs, so a
difference smaller than the ranges below is noise, not a mode effect. A
quiet-host run at full scale is still needed before any throughput claim.

| workload | clients | mode | ops/s | p50 ms | p99 ms |
|---|---:|---|---:|---:|---:|
| kv-put | 1 | standalone | 394 (168-756, cv 80.2%) | 1.70 (1.01-2.96, cv 64.2%) | 38.13 (4.87-87.49, cv 114.4%) |
| kv-put | 1 | raft | 90 (52-127, cv 42.3%) | 3.32 (2.53-4.29, cv 26.9%) | 138.03 (67.77-188.13, cv 45.4%) |
| kv-put | 8 | standalone | 857 (226-1281, cv 65.0%) | 6.65 (3.62-11.89, cv 68.5%) | 338.87 (17.18-981.60, cv 164.3%) |
| kv-put | 8 | raft | 642 (356-788, cv 38.6%) | 10.39 (7.94-15.21, cv 40.2%) | 83.25 (31.19-186.19, cv 107.1%) |
| kv-put | 64 | standalone | 961 (110-1710, cv 83.8%) | 64.66 (25.61-133.00, cv 91.8%) | 1903.98 (68.94-5324.26, cv 155.7%) |
| kv-put | 64 | raft | 1515 (770-2107, cv 45.0%) | 34.99 (25.47-47.19, cv 31.7%) | 209.91 (69.69-478.36, cv 110.8%) |
| kv-get | 1 | standalone | 281 (252-306, cv 9.6%) | 1.27 (0.97-1.70, cv 29.9%) | 14.52 (7.51-23.09, cv 54.4%) |
| kv-get | 1 | raft | 316 (253-402, cv 24.3%) | 1.54 (1.35-1.89, cv 19.4%) | 29.43 (7.29-46.36, cv 68.1%) |
| kv-get | 8 | standalone | 1083 (567-1564, cv 46.2%) | 4.47 (3.49-5.31, cv 20.5%) | 27.72 (24.26-34.10, cv 20.0%) |
| kv-get | 8 | raft | 963 (804-1090, cv 15.2%) | 4.53 (2.67-5.79, cv 36.4%) | 31.59 (14.30-47.30, cv 52.4%) |
| kv-get | 64 | standalone | 1057 (304-2233, cv 97.5%) | 24.23 (18.11-28.91, cv 22.9%) | 1134.76 (65.94-2271.09, cv 97.3%) |
| kv-get | 64 | raft | 2055 (1403-2910, cv 37.7%) | 28.77 (17.07-40.24, cv 40.3%) | 93.18 (49.95-126.25, cv 42.0%) |
| kv-range | 1 | standalone | 426 (238-545, cv 38.7%) | 1.33 (1.25-1.47, cv 8.9%) | 10.73 (6.79-17.92, cv 58.2%) |
| kv-range | 1 | raft | 313 (90-475, cv 63.9%) | 1.49 (1.10-1.77, cv 23.2%) | 14.17 (6.09-28.76, cv 89.3%) |
| kv-range | 8 | standalone | 1581 (843-2300, cv 46.1%) | 3.91 (2.64-5.49, cv 37.1%) | 51.11 (16.65-109.88, cv 100.1%) |
| kv-range | 8 | raft | 880 (543-1485, cv 59.8%) | 3.94 (2.83-5.61, cv 37.3%) | 132.59 (20.23-303.58, cv 113.5%) |
| kv-range | 64 | standalone | 1918 (615-3589, cv 79.3%) | 22.38 (15.21-34.04, cv 45.5%) | 510.20 (51.46-1124.56, cv 108.4%) |
| kv-range | 64 | raft | 1467 (778-2044, cv 43.7%) | 28.56 (25.12-34.01, cv 16.7%) | 216.06 (68.86-483.54, cv 107.4%) |
| sql-insert | 1 | standalone | 204 (189-231, cv 11.5%) | 2.93 (2.57-3.50, cv 17.0%) | 35.80 (14.92-71.05, cv 85.7%) |
| sql-insert | 1 | raft | 109 (66-162, cv 44.5%) | 4.08 (3.43-4.87, cv 17.8%) | 83.64 (24.30-122.48, cv 62.4%) |
| sql-insert | 8 | standalone | 480 (244-707, cv 48.2%) | 8.78 (6.57-12.82, cv 39.8%) | 205.12 (194.78-212.08, cv 4.5%) |
| sql-insert | 8 | raft | 229 (146-350, cv 46.9%) | 21.73 (16.52-27.31, cv 24.9%) | 413.88 (112.66-763.18, cv 79.2%) |
| sql-insert | 64 | standalone | 1337 (1249-1468, cv 8.6%) | 38.79 (33.89-43.00, cv 11.8%) | 165.44 (144.72-193.90, cv 15.4%) |
| sql-insert | 64 | raft | 286 (143-421, cv 48.6%) | 128.58 (113.98-147.77, cv 13.5%) | 1990.29 (395.31-4452.34, cv 108.7%) |
| sql-select | 1 | standalone | 473 (406-588, cv 21.2%) | 1.96 (1.47-2.26, cv 21.8%) | 6.16 (4.96-7.26, cv 18.8%) |
| sql-select | 1 | raft | 340 (310-370, cv 8.8%) | 2.65 (2.40-2.98, cv 11.1%) | 7.12 (6.30-7.65, cv 10.0%) |
| sql-select | 8 | standalone | 1630 (1304-2207, cv 30.7%) | 4.24 (3.06-5.01, cv 24.4%) | 15.40 (9.85-19.50, cv 32.4%) |
| sql-select | 8 | raft | 797 (551-1026, cv 29.9%) | 9.06 (6.75-13.15, cv 39.2%) | 25.07 (18.43-37.88, cv 44.3%) |
| sql-select | 64 | standalone | 1761 (1407-1992, cv 17.7%) | 31.68 (27.37-39.39, cv 21.1%) | 84.36 (75.27-95.26, cv 12.0%) |
| sql-select | 64 | raft | 1212 (1171-1293, cv 5.7%) | 51.31 (48.44-53.00, cv 4.9%) | 81.16 (76.78-86.47, cv 6.1%) |
| vector-upsert | 1 | standalone | 268 (201-358, cv 30.1%) | 2.28 (1.23-3.04, cv 41.0%) | 19.08 (13.81-29.15, cv 45.7%) |
| vector-upsert | 1 | raft | 311 (230-420, cv 31.5%) | 1.97 (1.40-2.63, cv 31.4%) | 18.00 (11.44-28.43, cv 50.7%) |
| vector-upsert | 8 | standalone | 452 (268-669, cv 44.8%) | 6.58 (4.65-8.42, cv 28.7%) | 260.31 (134.19-400.73, cv 51.4%) |
| vector-upsert | 8 | raft | 773 (514-1268, cv 55.4%) | 5.00 (4.88-5.12, cv 2.4%) | 109.20 (27.68-267.12, cv 125.3%) |
| vector-upsert | 64 | standalone | 1303 (789-1762, cv 37.5%) | 37.90 (33.26-41.16, cv 10.9%) | 198.46 (69.04-412.48, cv 94.1%) |
| vector-upsert | 64 | raft | 1257 (574-1620, cv 47.1%) | 30.72 (27.84-33.01, cv 8.6%) | 523.65 (103.89-1317.89, cv 131.4%) |
| vector-search | 1 | standalone | 493 (232-881, cv 69.5%) | 1.40 (0.94-1.81, cv 31.0%) | 18.60 (3.58-40.22, cv 103.2%) |
| vector-search | 1 | raft | 496 (325-696, cv 37.7%) | 1.26 (1.03-1.68, cv 28.3%) | 8.65 (7.12-11.67, cv 30.2%) |
| vector-search | 8 | standalone | 1394 (250-2094, cv 71.6%) | 4.66 (2.95-7.81, cv 58.7%) | 272.22 (17.22-781.92, cv 162.2%) |
| vector-search | 8 | raft | 1007 (883-1111, cv 11.4%) | 3.67 (2.42-5.91, cv 52.9%) | 14.77 (6.38-29.91, cv 89.0%) |
| vector-search | 64 | standalone | 1440 (309-3150, cv 104.6%) | 32.98 (17.23-41.84, cv 41.5%) | 671.05 (52.58-1557.53, cv 117.3%) |
| vector-search | 64 | raft | 1641 (961-2662, cv 54.9%) | 23.99 (18.98-33.19, cv 33.3%) | 253.30 (53.86-568.22, cv 108.9%) |

| mode | first boot s | warm restart s | crash recovery s | peak RSS MiB | disk MiB |
|---|---:|---:|---:|---:|---:|
| standalone | 0.966 (0.731-1.163, cv 22.6%) | 2.715 (1.914-4.010, cv 41.7%) | 1.844 (1.000-2.495, cv 41.5%) | 261.1 (260.4-261.8, cv 0.3%) | 7.9 (7.9-7.9, cv 0.1%) |
| raft | 1.392 (1.298-1.499, cv 7.3%) | 1.640 (1.520-1.834, cv 10.4%) | 1.367 (0.993-2.014, cv 41.2%) | 260.6 (260.1-260.9, cv 0.2%) | 72.2 (72.2-72.2, cv 0.0%) |

## What the numbers support

Only results whose ranges across the three runs do not overlap are read here.

- **SQL favours standalone.** `sql-select` is faster in standalone at every
  client count, 1.4–2×, with the ranges apart at 1, 8 and 64 clients; and `sql-insert` at 64 clients is about 4.7× faster (1337 against
  286 ops/s, standalone CV 8.6%, ranges apart), with a far lower p99.
- **Single-client synced KV writes favour standalone**: the raft range
  (52–127 ops/s) sits wholly below the standalone range (168–756 ops/s),
  consistent with the extra raft log append per write.
- **Memory is the same**: peak RSS is about 261 MiB in both modes (CV
  below 0.5%).
- **Disk**: raft's data directory carries a fixed cost of about 64 MiB
  (`wal/`, `nodehost/`) that standalone does not have. The smoke run with
  40 keys already showed 64.1 MiB against 0.1 MiB; here 72.2 MiB against
  7.9 MiB.
- **First boot**: standalone is about 0.4 s faster (0.97 s against 1.39 s;
  the ranges do not overlap). Both include the same init ceremony.
- **Warm restart** was slower in standalone in all three runs (1.9–4.0 s
  against 1.5–1.8 s). This is the opposite of what the no-consensus path
  suggests and is worth a quiet-host re-run before it is read as a property
  of the mode.

Not supported by this run: any claim about KV reads, ranges, vectors or
multi-client KV writes. Those cells swing by up to an order of magnitude
between runs on this host.

## Findings outside the benchmark

- `CREATE TABLE IF NOT EXISTS` on a table that exists is refused over the
  MySQL protocol with `table already exists`. It was seen on a standalone
  node; the harness now probes the table first, so raft mode was not tried.

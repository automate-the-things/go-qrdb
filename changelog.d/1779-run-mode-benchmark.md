Added:

- **`make bench-run-modes`: standalone against one-replica raft (#1779).** The same `qrdbd` binary, flags and disk in both modes: first boot (through the first-boot init) and warm restart to the first read, KV, SQL (MySQL protocol) and vector workloads at 1, 8 and 64 clients, peak RSS, data-directory size and crash recovery, as JSON and Markdown (`RUNMODES_ARGS`, `-smoke`). The reduced-scale results are in [docs/run-modes/benchmark.md](docs/run-modes/benchmark.md). The default run mode stays raft.

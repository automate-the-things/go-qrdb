# Coordination — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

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

**There is no `qrdb coordination` command group.** The coordination surface is
reachable only by importing `github.com/jeremyhahn/go-qrdb/sdk/go` and calling
`Client.Coordination()` or `sdk.NewCoordinator(...)`. It adds no wire verbs: it
composes `Get`, `Put`, `CompareAndSwap`, `AcquireLease` and `Watch`.

## Why there is no command group

Coordination is a long-lived in-process relationship. A command invocation is
the wrong shape for every part of it that matters:

- **A lease belongs to a process, not to a command.** `AcquireLease` returns a
  handle whose value is `Done()`, a channel a running program selects on in
  order to fence. A command exits, and the thing that should hear about losing
  the key is gone.
- **Renewal is a loop with a deadline, not a verb.** The contract in
  [engineering.md](engineering.md) is about when an acknowledgement arrives
  relative to a deadline the client tracks. A shell loop cannot track that
  deadline, and a late acknowledgement (the case that returns `LeaseLostError`)
  would arrive as a successful exit status.
- **A watch's terminal reason is the point.** `WatchStream.Err()` tells apart
  "you cancelled", "the server closed cleanly" and "you fell behind and missed
  changes". An exit code loses that distinction.

## Where the underlying verbs are

| To do this from a shell | Use |
|---|---|
| Grant, keep alive, inspect, revoke or list leases | `qrdb lease grant --ttl <seconds>`, `qrdb lease keep-alive <id>`, `qrdb lease ttl <id>`, `qrdb lease revoke <id>`, `qrdb lease list` — [../leases/cli.md](../leases/cli.md) |
| Attach a key to a lease on write | `qrdb kv put <key> <value> --lease-id <id>` — [../leases/cli.md](../leases/cli.md) |
| Stream changes for a key or prefix | `qrdb watch <key>`, with `--prefix`, `--start-revision` and `--prev-kv` — [../watch/cli.md](../watch/cli.md) |
| Take a lock **with a fencing token**, extend or release it | `qrdb lock ...` — [../distributed-locks/cli.md](../distributed-locks/cli.md) |
| Run a compare-and-swap transaction | `qrdb tx execute ...` — [../transactions/cli.md](../transactions/cli.md) |

These verbs are the primitives. Using them from a shell script does not
reproduce this surface. The exclusivity of `AcquireLease` is one transaction
that binds the key to the grant, and the ownership deadline is client-side state
that only a running program can hold.

## The one CLI-visible thing

Before you write a consumer, check which parts of the surface the target node
serves:

```bash
qrdb admin capabilities --output json
```

Read `mode`, `mvcc`, `lease` and `watch` from the result. A standalone node
serves every verb. A raft node serves every verb with `raft.sm_type: mvcc`. With
any other type, the default `pebble` included, `mvcc` reads false and the node
refuses `CompareAndSwap` and `AcquireLease`. `mvcc.enabled: false`,
`lease.enabled: false` and `watch.enabled: false` also make the report read
false. See
[api.md](api.md) and [../run-modes/cli.md](../run-modes/cli.md).

The CLI picks its transport from the global flags:

- `--transport unix` is the default and uses the local socket.
- `--server https://127.0.0.1:63002` selects REST. REST listens on the admin
  port, `63002` by default.
- `--transport grpc --server 127.0.0.1:63003` or `--server
  grpcs://127.0.0.1:63003` selects gRPC. gRPC listens on `63003` by default. A
  bare `host:port` without `--transport` does not select it.

For a first run with real commands, see
[user.md](user.md#first-run-from-a-shell).

## Parity

There are no verbs, so there is no per-protocol CLI test. `make
integration-test-coordination` runs `coordination_sdk_test.go`, which drives
`Client.Coordination()` over a multi-protocol node.
`TestCoordinator_SameOnEveryTransport` (`sdk/go/conformance`) covers the surface
on every transport and backend. The `coordination` row of
[`test/integration/COVERAGE.md`](../../test/integration/COVERAGE.md) is the
accounting.

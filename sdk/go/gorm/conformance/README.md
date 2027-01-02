# GORM conformance suite

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-27
> How the upstream GORM suite is run against QRDB; the suite is the contract.

This directory runs [go-gorm/gorm](https://github.com/go-gorm/gorm)'s own
upstream test suite against qrdb, over three surfaces:

- **node** — the stock [`gorm.io/driver/mysql`](https://gorm.io/driver/mysql)
  dialector, configured by `sdk/go/gorm`'s `NewConfig`, over a complete
  in-process qrdb node (`node://`, registered by `sdk/go/driver/node`):
  Raft state machine, service registry, relational table catalog, interactive
  transactions, every protocol server disabled. No `qrdbd` subprocess.
  It is deliberately **not** `embedded://`, which is qrdb's KV-only
  in-process path: that scheme has no `service.Registry`, so `CREATE TABLE`
  fails with `pkg/sql/provider.RelationalCatalogUnavailableError` and this
  suite has no tables to run against at all.
- **mysql** — [`gorm.io/driver/mysql`](https://gorm.io/driver/mysql) over
  qrdb's MySQL wire protocol server, mTLS-authenticated.
- **pgsql** — [`gorm.io/driver/postgres`](https://gorm.io/driver/postgres)
  over qrdb's PostgreSQL wire protocol server, mTLS-authenticated.

**This is infrastructure, not a gate.** Only the GORM `make` targets below run
it. Every upstream test that is expected to fail is listed by name, target and deadline —
see [Observed results](#observed-results) and [The ratchet](#the-ratchet).

## Why a separate module

`sdk/go/gorm/conformance` is its own Go module
(`github.com/jeremyhahn/go-qrdb/sdk/go/gorm/conformance`), nested under but
independent from `sdk/go`. It needs `gorm.io/driver/{mysql,postgres,gaussdb}`,
`github.com/lib/pq`, `github.com/go-sql-driver/mysql`, and the upstream GORM
test fixtures purely to run GORM's suite — none of that belongs in `sdk/go`'s
own dependency graph, which every SDK consumer inherits. Being a separate
module also means:

- `go test ./...` at the repository root never touches it.
- `make test-sdk` never touches it.
- `make test`, `make integration-test`, and `make all` never touch it (see
  the Makefile's "GORM Conformance Suite" section) — a red run here can
  never fail a build that isn't explicitly asking for it.

### Module resolution

This module resolves `sdk/go` and the root `go-qrdb` module through local
`replace` directives in its own `go.mod`, mirroring what those two modules
already do for each other:

```
replace (
	github.com/jeremyhahn/go-qrdb         => ../../../..
	github.com/jeremyhahn/go-qrdb/sdk/go  => ../..
)
```

Both are required. This module exists only to run the upstream GORM suite
against the working tree, so resolving either to a published version would
test something other than the code under development. The module builds with or
without a Go workspace.

The materialized upstream tests import packages that nothing else in this
module uses, such as `gorm.io/driver/gaussdb`. The committed `go.mod` does not
list all of them, so every command below that compiles the suite stops with
`updates to go.mod needed`.
Run `make gorm-suite-sync`, then `go mod tidy` in this directory. Without the
materialized files, `go mod tidy` drops these requirements again.

## Layout

```
sdk/go/gorm/conformance/
  go.mod, go.sum          # nested module — see "Why a separate module"
  .gitignore              # excludes materialized upstream *_test.go
  GORM_SUITE.lock         # pinned tag, hashes, exclusions, budgets
  sync.go                 # go run sync.go [-clean] — fetch/verify/materialize
  runner.go               # go run runner.go -target=... — ratchet reconciler
  qrdb_tests_test.go      # substitute for upstream tests_test.go
  qrdb_harness_test.go    # qrdbd subprocess lifecycle for mysql/pgsql targets
  qrdb_allowlist_test.go  # typed, compiled ratchet table
  qrdb_allowlist_wire_test.go  # tests of the table and its JSON dump
  qrdb_sqllog_test.go     # GORM_QRDB_SQL_LOG=<file>: append each statement and its status
  README.md               # this file
  *_test.go               # materialized by `make gorm-suite-sync`, gitignored
```

## Running it

```sh
make gorm-suite-sync             # fetch + verify + materialize (idempotent, offline after first run)
make conformance-test-gorm-node
make conformance-test-gorm-mysql   # builds and spawns its own qrdbd; see Observed results
make conformance-test-gorm-pgsql   # likewise
make conformance-test-gorm         # all three
make test-gorm                     # compile-check only: go vet with the suite's build tags
make coverage-gorm                 # coverage for the node target (not COVER_MIN-gated)
make gorm-suite-clean              # remove the materialized upstream files
make bench-gorm                    # upstream's own Benchmark* functions, node target
```

Each `conformance-test-gorm-*` target prints a per-target summary:

```
gorm-conformance[node]: ran=400 passed=382 expected-fail=0 unexpected-fail=0 skipped=18 abort-skipped=0 unstable-passed=0 stale=0 budget=0/0

gorm-conformance: ratchet holds (this does not mean the suite is green — see expected-fail count)
```

and writes a machine-readable copy to
`coverage/gorm-conformance-<target>.json`. Exit code is non-zero if the
ratchet finds a violation — see [The ratchet](#the-ratchet).

`GORM_QRDB_TARGET` has **no default**. Running `go test -tags
"gormconformance qrdb_sql" ./...` directly without setting it is a fatal error by
design, so a bare invocation can never be silently mistaken for having
exercised a specific target.

## The pinned tag

`GORM_SUITE.lock` pins `v1.31.2` — the latest `gorm.io/gorm` tag at the time
this harness was built, and deliberately the *exact* version `sdk/go/go.mod`
already requires for `sdk/go/gorm`, which configures the stock dialector.
Testing against any other gorm version would exercise a combination no qrdb
consumer actually runs.

`gorm.io/gorm/tests` is not a resolvable Go module path (it nests its own
`go.mod`, so `go get`/`go list -m` 404 on it) and the `gorm.io/gorm` module
zip excludes the `tests/` directory entirely (same reason). The only way to
obtain it is a pinned-tag GitHub tarball — `sync.go` fetches
`https://codeload.github.com/go-gorm/gorm/tar.gz/refs/tags/v1.31.2`, verifies
its whole-tarball sha256 against `GORM_SUITE.lock`, then verifies every
individual file it writes against its own per-file sha256 in the same lock
file. Any mismatch is a hard failure. The tarball is cached under
`$(go env GOCACHE)/qrdb-gormsuite/`, so repeat syncs are fully offline.

## Substitutes and exclusions

| File | Disposition | Reason |
|---|---|---|
| `tests_test.go` | **substituted** by `qrdb_tests_test.go` | Upstream hard-codes `switch os.Getenv("GORM_DIALECT")` over mysql/postgres/gaussdb/sqlserver/tidb/sqlite with no extension point, and connects in `init()` rather than `TestMain`. The substitute supplies the same symbols (`DB`, `OpenTestConnection`, `postgresDSN`, `gaussdbDSN`) dispatched over `GORM_QRDB_TARGET` instead, and moves the connect+migrate sequence into `TestMain`. |
| `lru_test.go` | **excluded** | Imports `gorm.io/gorm/internal/lru`, only importable from within `gorm.io/gorm`'s own module tree. Tests gorm's own LRU cache — zero qrdb surface. |

Upstream tests also open connections of their own with `postgresDSN` and
`gaussdbDSN`. On the `pgsql` target `TestMain` points `postgresDSN` at the
running `qrdbd`, because `migrate_test.go`'s
`TestInvalidCachedPlanSimpleProtocol` sends queries over it. `gaussdbDSN` stays
the upstream literal: the code that uses it runs only when
`DB.Dialector.Name()` is `"gaussdb"`, which no target reports.

## Deviations from upstream in `RunMigrations`

`qrdb_tests_test.go`'s `RunMigrations` is upstream's function with two
intentional changes, documented in full at its declaration:

1. **Deterministic model order.** Upstream `rand.Shuffle`s the model list
   before migrating. A fixed order keeps a failure reproducible between runs.
2. **Non-fatal on migration failure.** Upstream calls `os.Exit(1)` the
   instant `AutoMigrate` errors, which would abort the *entire* suite before
   a single `Test*` function ran. `RunMigrations` logs the failure, warns about
   each model whose table is missing, and lets `m.Run()` proceed, so every
   upstream test reports its own real pass or fail.

## The ratchet

`qrdb_allowlist_test.go` holds a **typed, compiled** table of
`expectedFailure` entries (`Test`, `Targets`, `Reason`, `Issue`, `Retire`,
`AbortsRun`, `Unstable`) — ordinary Go, so it cannot rot into unparseable JSON the way a hand-maintained
skip list can. `runner.go` is a separate process (`go run runner.go
-target=...`) that reruns the suite under `go test -json`, reads the
compiled table out of the same test binary via a `GORM_QRDB_DUMP_ALLOWLIST=1`
JSON dump, and reconciles the two. It exits non-zero on:

1. **An unexpected failure** — a test not in the allowlist for this target
   failed.
2. **A stale pass** — a test *in* the allowlist for this target passed. The
   entry is now a lie and must be deleted from `qrdb_allowlist_test.go`.
   This is what makes the table a ratchet instead of a skip list: nothing in
   it can silently keep excusing a test that was actually fixed.
3. **An expired entry** — any allowlist entry for this target whose
   `Retire` date is today or earlier, regardless of whether the test still
   fails. An entry is a promise to come back and look, not a permanent exemption.
4. **A budget overrun** — the target's entry count exceeds
   `GORM_SUITE.lock`'s `budgets.<target>.maxexpected`. The budget is edited
   downward only; a raised ceiling is a code-review-visible red flag, never
   a routine change.
5. **An entry for a test the suite does not declare** — renamed or removed
   upstream, or a typo. It counts as stale.
6. **A truncated run** — a test the suite declares has no result, because the
   test process ended before reaching it.

Two fields change how an entry is treated. `AbortsRun` marks a test that ends
the test process: the runner excludes it with `-skip` and counts it as
`abort-skipped`. `Unstable` marks a test whose result depends on what ran
before it: a pass counts as `unstable-passed`, not as stale.

## Observed results

| target | result | allowlist entries |
|---|---|---|
| **node** | 382 passed, 0 failed, 18 skipped of 400 | none |
| **mysql** | does not start | none |
| **pgsql** | does not start | `TestMigrateArrayTypeModel` |

The wire targets stop before the first test. A new `qrdbd` stays sealed until
its barrier is initialized, and `startWireServer` in `qrdb_harness_test.go` does
not initialize it. The harness times out in `WaitForNodeHost` and the runner
exits non-zero with `list tests: go test -list: exit status 1`.

`TestMigrateArrayTypeModel` is listed because `text[]` columns store and return
arrays, but introspection reports the type as `text`, and the test compares the
type name.

### Concurrency mode

Every target runs in pessimistic SQL concurrency (`sqlConcurrency` in
`qrdb_tests_test.go`): the node target through its DSN, the wire targets by
creating the `gorm` database with `--sql-concurrency pessimistic`.
`TestConcurrentMany2ManyAssociation` appends to one user's many2many
association from several goroutines, and each Append rewrites that user's row.
Under optimistic concurrency all but one can lose their commit with MySQL 1213,
which GORM's Append does not retry.

### Timing-sensitive tests

`TestSelectWithUpdate`, `TestBelongsToAssociation`, `TestHasManyAssociation`,
`TestPolymorphicHasManyAssociation` and `TestUpdateMany2ManyAssociations` can
fail on a slow or busy host. `utils.AssertEqual` accepts two `time.Time` values
only if both round, or both truncate, to the same second. One value is stamped
before a sequence of writes and one after, so a slow sequence fails. They have
no allowlist entry: such a failure is reported as unexpected. Run the test alone
before treating it as a defect.

## How the node target connects

`sdk/go/driver/node` makes one node per connector, so a plain `sql.Open` per
connection would give each caller a new, empty node. `openNode` therefore shares
one **node** and opens one `*sql.DB` **per connection**, through a connector
wrapper that `database/sql` cannot close. Sharing one `*sql.DB` would be wrong
too: upstream tests call `SetMaxOpenConns` on the connection they were handed
(`TestPreparedStmtDeadlock` sets it to 1) and never restore it, which starves
every later test.

## Harness limitations

**A panicking test leaks the `qrdbd` subprocess** on the wire targets.
`TestMain`'s teardown runs after `m.Run()`, and a panic in a test goroutine ends
the process before that, so the daemon survives.
`pkill -f qrdb-gorm-conformance-data` clears it.

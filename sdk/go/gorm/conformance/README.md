# GORM conformance suite

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-27
> How the upstream GORM suite is run against QRDB; the suite is the contract.

This directory runs the upstream test suite of
[go-gorm/gorm](https://github.com/go-gorm/gorm) against QRDB, over three
targets:

| Target | Dialector | Reaches |
|---|---|---|
| `node` | `gorm.io/driver/mysql`, configured by `NewConfig` of `sdk/go/gorm` | A complete in-process node through `node://`, registered by `sdk/go/driver/node`. No `qrdbd` process. |
| `mysql` | `gorm.io/driver/mysql` | The MySQL wire server of a `qrdbd` subprocess, over mTLS. |
| `pgsql` | `gorm.io/driver/postgres` | The PostgreSQL wire server of a `qrdbd` subprocess, over mTLS. |

The `node` target does not use `embedded://`: that scheme has no table catalog,
so `CREATE TABLE` fails with `RelationalCatalogUnavailableError`.

Every target runs in pessimistic SQL concurrency. The suite appends to one
row's association from several goroutines, and GORM does not retry the write
conflict that optimistic concurrency reports.

## Module

The suite is its own Go module,
`github.com/jeremyhahn/go-qrdb/sdk/go/gorm/conformance`. It keeps the GORM
drivers and test fixtures out of the dependencies every SDK user inherits, and
it keeps the suite out of `go test ./...` elsewhere in the repository.

Its `go.mod` resolves the SDK and the root module to the working tree:

```
replace (
	github.com/jeremyhahn/go-qrdb         => ../../../..
	github.com/jeremyhahn/go-qrdb/sdk/go  => ../..
)
```

The module builds with or without a Go workspace.

The materialized upstream tests import packages that nothing else in this module
uses, such as `gorm.io/driver/gaussdb`. The committed `go.mod` does not list all
of them, so every command below that compiles the suite stops with `updates to
go.mod needed`. Run `make gorm-suite-sync`, then `go mod tidy` in this
directory. Without the materialized files, `go mod tidy` drops these
requirements again.

## Files

| File | Purpose |
|---|---|
| `GORM_SUITE.lock` | Pinned tag, hashes, substitutes, exclusions, budgets. |
| `sync.go` | Fetches, verifies and writes the upstream test files. |
| `runner.go` | Runs one target and checks the result against the allowlist. |
| `qrdb_tests_test.go` | Replaces upstream's `tests_test.go`. |
| `qrdb_harness_test.go` | Starts and stops `qrdbd` for the wire targets. |
| `qrdb_allowlist_test.go` | The allowlist of expected failures. |
| `qrdb_allowlist_wire_test.go` | Tests the allowlist format that `runner.go` reads. |
| `qrdb_sqllog_test.go` | The optional statement log. |

The upstream `*_test.go` files are written here by `make gorm-suite-sync` and
ignored by git.

## Running it

| Command | Effect |
|---|---|
| `make gorm-suite-sync` | Fetch, verify and write the upstream files. |
| `make gorm-suite-clean` | Remove them. |
| `make conformance-test-gorm-node` | Run and check the `node` target. |
| `make conformance-test-gorm-mysql` | Build the server, then run and check the `mysql` target. |
| `make conformance-test-gorm-pgsql` | Build the server, then run and check the `pgsql` target. |
| `make conformance-test-gorm` | All three targets. |
| `make test-gorm` | `go vet` only; the suite does not run. |
| `make coverage-gorm` | Coverage of the `node` target. No minimum applies. |
| `make bench-gorm` | Upstream's benchmarks on the `node` target. |

A direct `go test` needs the build tags in the Makefile's `GORM_TAGS`:
`gormconformance,codec_json,raft,qrdb_sql,qrdb_embedded`.

| Variable | Effect |
|---|---|
| `GORM_QRDB_TARGET` | `node`, `mysql` or `pgsql`. There is no default; the run stops when it is unset. |
| `GORM_QRDB_DUMP_ALLOWLIST` | `1` prints the target's allowlist as JSON instead of running the suite. |
| `GORM_QRDB_SQL_LOG` | A file that gets one line for each statement, with its error if any. The run empties the file first. Unset means no log. |

`runner.go` takes `-target` and `-timeout` (default 20 minutes). It prints one
summary line per target:

```
gorm-conformance[<target>]: ran= passed= expected-fail= unexpected-fail= skipped= abort-skipped= unstable-passed= stale= budget=<used>/<max>
```

It writes the same result to `coverage/gorm-conformance-<target>.json` and
exits non-zero when a check below fails.

## The pinned suite

`GORM_SUITE.lock` pins GORM `v1.31.2`, the version `sdk/go/go.mod` requires, so
the suite tests the combination SDK users run.

GORM's `tests` directory cannot be fetched as a Go module. `sync.go` downloads
the tag's source archive from `codeload.github.com` and checks its SHA-256,
then the SHA-256 of each file it writes, against the lock file. A mismatch is
an error. The archive is cached in `$(go env GOCACHE)/qrdb-gormsuite/`, so
later runs need no network.

| Upstream file | Handling | Reason |
|---|---|---|
| `tests_test.go` | Replaced by `qrdb_tests_test.go` | Upstream selects its database from a fixed list and offers no extension point. |
| `lru_test.go` | Excluded | It tests a GORM internal package that only GORM's own module can import. |

`RunMigrations` in the replacement differs from upstream in two ways:

- It migrates the models in a fixed order, so that runs are comparable.
- It logs a migration error and continues, so that every test reports its own
  result. It warns about each model whose table is missing.

Upstream tests also open connections of their own with `postgresDSN` and
`gaussdbDSN`. On the `pgsql` target `TestMain` points `postgresDSN` at the
running `qrdbd`. `gaussdbDSN` stays the upstream literal: the code that uses it
runs only for a dialector named `gaussdb`, which no target reports.

## The allowlist

`qrdb_allowlist_test.go` lists the tests that are expected to fail.

| Field | Meaning |
|---|---|
| `Test` | The upstream test name. |
| `Targets` | The targets the entry applies to. |
| `Reason`, `Issue` | A short category, and a reference, such as an issue number, to where the fix is tracked. |
| `Retire` | The date the entry expires. |
| `AbortsRun` | The test ends the whole process, so the run skips it. |
| `Unstable` | The result depends on earlier tests, so a pass is not stale. |

`runner.go` fails a target on any of these:

1. **Unexpected failure.** A test failed and has no entry for the target.
2. **Stale entry.** A listed test passed and is not `Unstable`, or the suite no
   longer declares it. Delete the entry.
3. **Expired entry.** The `Retire` date is today or earlier, whatever the test did.
4. **Budget exceeded.** The target has more entries than its budget in
   `GORM_SUITE.lock` allows. Budgets only go down.
5. **Incomplete run.** A declared test that was not skipped as `AbortsRun`
   produced no result.

| Target | Budget | Entries |
|---|---|---|
| `node` | 0 | none |
| `mysql` | 0 | none |
| `pgsql` | 1 | `TestMigrateArrayTypeModel`: an array column is reported with its storage type, `text`, instead of the array type. |

## Observed results

| Target | Result |
|---|---|
| `node` | 382 passed, 0 failed, 18 skipped of 400 |
| `mysql` | does not start |
| `pgsql` | does not start |

The wire targets stop before the first test. A new `qrdbd` stays sealed until
its barrier is initialized, and `startWireServer` in `qrdb_harness_test.go` does
not initialize it. The harness times out in `WaitForNodeHost` and the runner
exits non-zero with `list tests: go test -list: exit status 1`.

## How the node target connects

`sdk/go/driver/node` makes one node per connector, so a plain `sql.Open` per
connection would give each caller a new, empty node. `openNode` therefore shares
one node and opens one `*sql.DB` per connection, through a connector wrapper
that `database/sql` cannot close. One shared `*sql.DB` would be wrong too:
upstream tests call `SetMaxOpenConns` on the connection they were handed and
never restore it, which starves every later test.

## Limits

- `TestSelectWithUpdate`, `TestBelongsToAssociation`, `TestHasManyAssociation`,
  `TestPolymorphicHasManyAssociation` and `TestUpdateMany2ManyAssociations` can
  fail on a slow or busy host. They compare two times rounded or truncated to
  the second, one stamped before a sequence of writes and one after. They have
  no allowlist entry, so such a failure is reported as unexpected. Run the test
  alone before treating it as a defect.
- A panic in a test skips the teardown and leaves the `qrdbd` subprocess
  running. `pkill -f qrdb-gorm-conformance-data` stops it.

# GORM

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-23
> Companion reference; the feature folders under `docs/` are the contract and win on any disagreement.

QRDB runs under [GORM](https://gorm.io) through the **stock**
`gorm.io/driver/mysql` dialector. QRDB ships no dialector of its own. Its SQL
surface is go-mysql-server, which speaks MySQL, and `sdk/go/driver`, QRDB's
`database/sql` driver (registered as `qrdb`), returns the same
`*mysql.MySQLError` a MySQL wire client gets. So the stock dialector's clause
rewriting, migrator and error translation apply unchanged, in-process and over
the wire port alike.

`sdk/go/gorm` holds only the QRDB half of the stock dialector's configuration:

- the `qrdb` driver name;
- a DSN check that refuses the transports GORM cannot run over;
- the string-size and datetime-precision defaults QRDB is measured against.

```
GORM ──▶ gorm.io/driver/mysql ──▶ sdk/go/driver ("qrdb")
         (configured by                 │
          sdk/go/gorm)  node:// ────────┴──────── embedded://
                     full in-process stack      KV-only stack
                     (MVCC, registry,           (no relational
                      relational tables,         catalog)
                      transactions)
```

Everything in [architecture.md](architecture.md) is what GORM is driving: the
relational table catalog, DML, secondary indexes, foreign keys and interactive
transactions. Read that document for the engine's semantics. This one covers
running GORM on top of it.

## Getting started

```go
package main

import (
	"log"

	"gorm.io/gorm"

	qrdbgorm "github.com/jeremyhahn/go-qrdb/sdk/go/gorm"
	_ "github.com/jeremyhahn/go-qrdb/sdk/go/driver/node" // registers node://
)

type User struct {
	ID    uint64 `gorm:"primaryKey;autoIncrement"`
	Email string `gorm:"size:255;uniqueIndex"`
	Name  string `gorm:"size:255"`
}

func main() {
	dialector, err := qrdbgorm.Open("node://memory?database=app")
	if err != nil {
		log.Fatal(err)
	}
	db, err := gorm.Open(dialector, &gorm.Config{TranslateError: true})
	if err != nil {
		log.Fatal(err)
	}

	if err := db.AutoMigrate(&User{}); err != nil {
		log.Fatal(err)
	}

	if err := db.Create(&User{Email: "alice@example.com", Name: "Alice"}).Error; err != nil {
		log.Fatal(err)
	}

	var u User
	if err := db.Where("email = ?", "alice@example.com").First(&u).Error; err != nil {
		log.Fatal(err)
	}
	log.Printf("id=%d name=%s", u.ID, u.Name)
}
```

`qrdbgorm.Open` returns gorm.io/driver/mysql's `*mysql.Dialector`. Its `Config`
belongs to you, so you can adjust it before `gorm.Open`. The import is aliased
because the package name (`gorm`) collides with `gorm.io/gorm`.

The blank import of `sdk/go/driver/node` registers the `node://` scheme.
`sdk/go/gorm` imports `sdk/go/driver` itself, so `embedded://` needs no separate
import.

`TranslateError: true` is what turns engine errors into GORM sentinels. GORM
calls the dialector's translator only when that option is set. See
[Error handling](#error-handling).

## DSN forms — and which one you want

`sdk/go/driver` deliberately exposes **two** in-process schemes. They are not the
same database, and choosing the wrong one is the single most common way to see
"this doesn't work with GORM".

| DSN | Backed by | `CREATE TABLE` / DML / transactions | Use it when |
|---|---|---|---|
| `node://memory?database=app` | A complete in-process QRDB node (`sdk/go/node.NewStandaloneNode`) with every protocol server disabled: the MVCC engine (no Raft state machine), service registry, relational catalog, sequences | **Yes** | Almost always. This is the GORM path. |
| `node:///var/lib/qrdb?backend=pebble&database=app` | Same, persisted to disk | **Yes** | A durable single-process application. |
| `embedded://memory?database=app` | A storage backend plus the KV / entity / collection tables. No Raft, no `service.Registry` | **No** — `CREATE TABLE` fails with `*provider.RelationalCatalogUnavailableError` | You want only the KV surface and the fastest possible open. |
| `rest://host:port/db`, `grpc://host:port/db` | The network SQL API | **Refused by `qrdbgorm.Open`** | Never, for GORM. |

`embedded://` failing `CREATE TABLE` is **by design**, not a gap: it has no
`TransactionServicer`/`MVCCKVServicer`, which the catalog and sequences require,
and those come from the node's service registry. A test pins that behaviour. If a
relational feature "doesn't work embedded", the answer is the wrong scheme, not
a missing feature. See `sdk/go/driver/node/node.go`'s package comment.

`node://` is a separate, side-effect-imported package because `sdk/go/node`
pulls in far more packages than `sdk/go/driver` alone: Raft, Pebble, the seal subsystem, the volume-pool subsystem, the whole service
graph. Making every `embedded://` and `rest://` user link all of that to reach a
scheme they will never open would be an unreasonable tax.

`qrdbgorm.Open` parses the DSN before it builds the dialector. It refuses
`rest://` and `grpc://` with `*qrdbgorm.UnsupportedTransportError`, and reports
a malformed DSN or an unregistered scheme with the driver's own
`*driver.DSNParseError` or `*driver.UnsupportedSchemeError`. The network SQL
API accepts one statement per request. It has no field for bind parameters, no
session affinity for transactions and no typed result metadata. So the DSN is
refused rather than opened and left to fail on the first parameterized query.

### DSN parameters

Both in-process schemes share one grammar (`driver.ParseEmbeddedDSN`):

| Parameter | Meaning |
|---|---|
| `database` | **Required.** Target database name. |
| `backend` | `memory`, `file`, `pebble`. Defaults to the host component, then to `memory`. |
| `tenant` | Scopes every statement on the connection to a tenant namespace. Empty means the system tenant. |
| `user` | Subject recorded on the session identity, and the session's SQL user (informational for in-process connections, which the driver does not authenticate). An identity passed with `WithIdentity` that names an account uses that account's name as the SQL user. |
| `loc` | IANA time zone (or `Local`) used to render `time.Time` arguments as SQL datetime literals. Empty means UTC. |
| `concurrency` | `optimistic` or `pessimistic`: sets `qrdb_concurrency` on every connection. Empty leaves the database's own setting in force. See [../row-locking/](../row-locking/). |

The path component is the data directory: `node:///var/lib/qrdb?...`. A
`node://` DSN that names no data directory gets a temporary one, removed when
the connector is closed — a memory-backed node still needs a directory because
the vector store and the database catalog are file-backed regardless of the KV
backend.

One connector is one node. Two `*gorm.DB` values opened on the same memory DSN
are two independent databases; two opened on the same on-disk directory contend
for the same storage locks, exactly as two processes would.

### Over the wire instead

To reach a running `qrdbd` over its MySQL wire port, use
`gorm.io/driver/mysql`'s own `mysql.Open` with a go-sql-driver DSN and mTLS,
not `qrdbgorm.Open`, which serves only the in-process schemes. It is the same
dialector either way. QRDB's MySQL listener
speaks MySQL, and it authenticates by client certificate (CN maps to the username, OU
to the tenant); see [architecture.md](architecture.md#trust-boundaries). The same applies to
`gorm.io/driver/postgres` against the PostgreSQL listener.

## Configuration

`qrdbgorm.Open(dsn)` builds the stock dialector from `qrdbgorm.NewConfig()`
with the DSN filled in. `NewConfig` returns a `gorm.io/driver/mysql` `Config`
with three fields set:

| Field | Value | Why |
|---|---|---|
| `DriverName` | `"qrdb"` | The `database/sql` driver the dialector opens the DSN with. |
| `DefaultStringSize` | `256` | Width for a `string` field with no `gorm:"size:N"` tag. Without it the stock dialector maps such a field to `longtext`, which cannot be indexed or given a default. |
| `DefaultDatetimePrecision` | `6` | Microseconds, the most `DATETIME` offers and what QRDB stores at that width. It also sets the precision of the `NowFunc` the dialector installs. The stock default of 3 lets two writes close together round to the same instant, so a caller asking whether `UpdatedAt` changed is told no. |

Every other field is gorm.io/driver/mysql's and keeps its stock meaning. When
you open the pool yourself, for example from a shared `driver.Connector`, set
`Conn` on a `NewConfig()` value and pass it to `mysql.New`:

```go
cfg := qrdbgorm.NewConfig()
cfg.Conn = sql.OpenDB(connector)
db, err := gorm.Open(mysql.New(cfg), &gorm.Config{TranslateError: true})
```

A `Conn` bypasses `qrdbgorm.Open`'s DSN check, so choosing a transport GORM
can use is then up to you.

During `Initialize` the stock dialector reads `SELECT VERSION()` and switches
features off for 5.x and MariaDB servers. QRDB reports an 8.0 version, so
`RENAME COLUMN`, `RENAME INDEX`, `FOR SHARE` and `DATETIME` precision all stay
on. A test pins that.

`Name()` reports `"mysql"`, because the dialector *is* gorm.io/driver/mysql's.
GORM, its own test suite and third-party plugins such as
`gorm.io/plugin/dbresolver` take their MySQL code paths. Those paths match
QRDB's actual SQL dialect.

## Column types and migrations

Column types, `AutoMigrate` and the rest of `gorm.Migrator` are the stock
dialector's. QRDB accepts the SQL it emits.

```go
type Company struct {
	ID   uint64 `gorm:"primaryKey;autoIncrement"`
	Name string `gorm:"size:64;index"`
}

type Employee struct {
	ID        uint64 `gorm:"primaryKey;autoIncrement"`
	Email     string `gorm:"size:255;uniqueIndex"`
	CompanyID uint64
	Company   Company // AutoMigrate emits the FOREIGN KEY for this relationship
}

err := db.AutoMigrate(&Company{}, &Employee{})
```

Worth knowing:

- **Foreign keys need no special handling.** QRDB's relational tables
  implement `sql.ForeignKeyTable`, so `ADD` and `DROP FOREIGN KEY` are ordinary
  statements the engine resolves and enforces. Leave
  `gorm.Config.DisableForeignKeyConstraintWhenMigrating` at its default
  (`false`), and relationship-derived constraints are created.
- **`RenameIndex` is real** (`ALTER TABLE ... RENAME INDEX`).
- **`DropTable` turns foreign key checks off for the drop.** It issues
  `SET FOREIGN_KEY_CHECKS = 0` on a pinned connection, drops the tables, then
  turns the checks back on. If a drop fails, the stock migrator returns before
  it turns them back on -- but the driver's own `ResetSession` restores every
  session variable a caller changed, FOREIGN_KEY_CHECKS included, when that
  connection goes back to the pool and is checked out again, so the setting
  never reaches a later caller. If the driver cannot restore a variable, it
  discards the connection rather than reuse it. See
  [engineering.md](engineering.md).
- **A `decimal` field declared with `precision`/`scale` tags is re-`MODIFY`d
  on every `AutoMigrate`.** For `gorm:"precision:10;scale:2"` the stock
  dialector writes the type as `decimal(10, 2)`, with a space. GORM's
  migrator then checks the column's reported precision against the prefix
  `decimal(10,2)`, without one, so the check never matches and the column is
  altered again on each run. QRDB reports the column exactly as MySQL 8 does
  (`column_type` `decimal(10,2)`, `numeric_precision` 10, `numeric_scale` 2,
  `datetime_precision` NULL), and the same tag re-alters on a real MySQL
  server. The redundant statement is accepted. To make `AutoMigrate`
  idempotent, declare the type instead: `gorm:"type:decimal(10,2)"` issues no
  `ALTER` on a second run, and a test pins that.

## Transactions

```go
err := db.Transaction(func(tx *gorm.DB) error {
	if err := tx.Create(&Company{Name: "Acme"}).Error; err != nil {
		return err // rolls back
	}
	return tx.Create(&Employee{Email: "bob@example.com"}).Error
})
```

The whole transaction is buffered and committed as **one** MVCC compare-and-swap
against the database's store (its Raft group on a raft-mode node). Reads inside it are served from a pinned snapshot
overlaid with the transaction's own writes; conflicts are resolved
first-committer-wins. The full model, including savepoint semantics and the
write-set size ceilings, is in [engineering.md](engineering.md#transaction-control).

**Nested transactions use savepoints.** The stock dialector implements
`gorm.SavePointerDialectorInterface`, so a nested `db.Transaction(...)` issues
`SAVEPOINT` and `ROLLBACK TO SAVEPOINT`. GORM generates the savepoint names
itself, as `sp` followed by digits.

**Never pass an untrusted string to `SavePoint` or `RollbackTo`.** The stock
dialector concatenates the name into the statement text without checking it,
and these statements have no bind parameter for the name. A name you supply
must be a plain identifier you chose, such as `^[A-Za-z_][A-Za-z0-9_]*$`.
A crafted name cannot add a second statement. The in-process driver refuses
text holding more than one statement, and a MySQL wire connection accepts
it only when the client sets `CLIENT_MULTI_STATEMENTS`, which go-sql-driver
does only for `multiStatements=true`. Leave that option off. Tests pin both
refusals. A crafted name can still change the one statement it is part of.

**GORM wraps every single write in a transaction by default.** That means each
`Create`/`Update`/`Delete` is an explicit transaction (a snapshot read, then
the commit). If you do not need that, set
`gorm.Config{SkipDefaultTransaction: true}`: a single statement is then its own
implicit transaction — still all-or-nothing, but one proposal with no snapshot
read.

Do **not** issue DDL inside a transaction and expect it to roll back: DDL
implicitly commits any pending write-set first, exactly as in MySQL.

## Error handling

With `gorm.Config{TranslateError: true}`, the stock dialector's translator
turns these engine errors into GORM sentinels you can compare with
`errors.Is`:

| MySQL error | GORM sentinel |
|---|---|
| 1062 duplicate entry | `gorm.ErrDuplicatedKey` |
| 1451 `ER_ROW_IS_REFERENCED_2` | `gorm.ErrForeignKeyViolated` |
| 1452 `ER_NO_REFERENCED_ROW_2` | `gorm.ErrForeignKeyViolated` |

```go
if err := db.Create(&User{Email: "alice@example.com"}).Error; err != nil {
	switch {
	case errors.Is(err, gorm.ErrDuplicatedKey):
		// UNIQUE or PRIMARY collision — nothing was written, not even the row.
	case errors.Is(err, gorm.ErrForeignKeyViolated):
		// Parent row missing, or a parent still has children.
	default:
		return err
	}
}
```

The translator recognises an error only when the error *is* a go-sql-driver
`*mysql.MySQLError`; it uses a type assertion, not `errors.As`. `sdk/go/driver`
returns exactly that type for every engine error go-mysql-server classifies,
so the in-process connection and the MySQL wire port translate identically.
Any other classified error passes through as the `*mysql.MySQLError` itself.
See
[engineering.md](engineering.md#what-the-in-process-driver-returns-for-an-engine-error)
for which failures are classified.

**3819 (check constraint violated) is not translated.** The stock dialector
does not map it to `gorm.ErrCheckConstraintViolated`. It surfaces as a `*mysql.MySQLError` with `Number == 3819`, and you match
on the number. It rarely matters in practice: QRDB's relational tables refuse
`ADD CONSTRAINT ... CHECK`, so a relational table has no CHECK constraint to
violate.

**1146 (unknown table) is not translated either.** GORM produces
`gorm.ErrRecordNotFound` from a zero-row `First`. Mapping a missing table onto
that sentinel would hide a real bug, such as a typo or a migration that never
ran, behind the error a caller expects for "no rows matched".

### Retrying a conflicted transaction (1213)

A transaction that loses its commit-time compare-and-swap surfaces as **MySQL
1213 / SQLSTATE 40001** (`ER_LOCK_DEADLOCK`). GORM has no sentinel for it, so it
passes through untranslated and you match on the code. It arrives as
go-sql-driver/mysql's `*mysql.MySQLError` with `Number == 1213`, in-process and
over the MySQL wire port alike (see
[engineering.md](engineering.md#what-the-in-process-driver-returns-for-an-engine-error)).

```go
import gomysql "github.com/go-sql-driver/mysql"

// retryable reports whether err is a serialization conflict worth retrying.
func retryable(err error) bool {
	var mysqlErr *gomysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1213
}

func transfer(db *gorm.DB, from, to uint64, amount int64) error {
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		err = db.Transaction(func(tx *gorm.DB) error {
			if e := tx.Model(&Account{}).Where("id = ?", from).
				Update("balance", gorm.Expr("balance - ?", amount)).Error; e != nil {
				return e
			}
			return tx.Model(&Account{}).Where("id = ?", to).
				Update("balance", gorm.Expr("balance + ?", amount)).Error
		})
		if !retryable(err) {
			return err
		}
	}
	return err
}
```

The conflicted transaction is already rolled back by the time you see the error
— its write-set is cleared, matching InnoDB — so a retry starts clean.

### Avoiding the retry: pessimistic mode

Add `concurrency=pessimistic` to the DSN (or, over a wire protocol, set the
database's `sql.concurrency`) and concurrent writers of the same row **wait** for
each other instead of one failing at commit. The scenario of GORM's own
`TestConcurrentMany2ManyAssociation` — concurrent
`Association("Languages").Append` calls on one user — passes that way
(`sdk/go/gorm/concurrent_association_test.go`). `clause.Locking{Strength: "UPDATE"}` (`SELECT ... FOR UPDATE`) and
`clause.Locking{Strength: "SHARE"}` lock in either mode. See
[../row-locking/](../row-locking/).

## Known limitations

Every item here is a property of the engine or of the stock dialector,
confirmed in code, not a list of "not tested yet".

| Limitation | Detail |
|---|---|
| `embedded://` cannot create tables | By design; use `node://`. See above. |
| `rest://` / `grpc://` cannot back a GORM connection | Refused by `qrdbgorm.Open` with `*UnsupportedTransportError`. |
| `UPDATE ... JOIN` on a table with no primary key | Rejected by go-mysql-server itself (`sql/analyzer/assign_update_join.go`, gated on `sql.IsKeyless`), not by QRDB. `DELETE ... JOIN` is unaffected. Give the model a primary key if you need it. |
| CHECK constraints | QRDB's relational tables implement no `sql.CheckAlterableTable`, so the engine refuses `ADD CONSTRAINT ... CHECK`. A 3819 is therefore not expected from a relational table, and the stock dialector would not translate one. |
| Caller-supplied savepoint names are not validated | The stock `SavePoint` and `RollbackTo` concatenate the name into the statement. GORM's own generated names are safe; never pass an untrusted name. See [Transactions](#transactions). |
| Schema-qualified and cross-database foreign keys | Refused at store time with a typed error, never persisted. Every catalog, row and index key is scoped to one database, so there is no read path a parent-row check in another database could use. |
| Cross-database transactions | A single CAS commit targets one Raft shard; a write to a second database inside an open transaction is refused (`CrossDatabaseTransactionError`). |
| Generated (virtual / stored-expression) columns | Rejected at DDL time — the persisted `TableDef` has no way to represent the generation expression, and silently dropping it would leave an unpopulatable column. |
| Spatial types (`GEOMETRY`, `POINT`, ...) | Rejected at `CREATE`/`ALTER TABLE` time rather than discovered as a decode failure later. |
| `ADD COLUMN` cannot honour `FIRST` / `AFTER` | Columns are always appended; that append-only invariant is what keeps `ADD COLUMN` metadata-only, with no row rewrite. |
| `ALTER TABLE ... AUTO_INCREMENT = N` cannot lower the counter | The underlying sequence only advances. Unlike InnoDB, a lower value is a silent no-op rather than a validated change. |
| `AUTO_INCREMENT` values can have gaps | Raft-committed block allocation, equivalent to `innodb_autoinc_lock_mode=2`. Duplicates are impossible; consecutive values within one multi-row `INSERT` are not guaranteed. |
| The `kv`, entity, and collection tables are autocommit-only | A write to one of them inside an open transaction fails with `NonTransactionalTableError` rather than silently escaping the transaction. Ordinary GORM models are relational tables and are unaffected. |
| A collection table's upsert is two statements, not one | Claiming a taken `_id` returns `gorm.ErrDuplicatedKey` like any other duplicate, and that claim **does** hold under concurrent writers — `CollectionService.InsertDocument` writes with a guarded write. What does not hold is `clause.OnConflict` and `Save` on a collection table: each is an insert, a refusal and a second write with no lock across the three, and a collection table is autocommit-only so neither can be wrapped in a transaction. Ordinary GORM models are relational tables and are unaffected. |
| Mixed-case `IlIkE` is not rewritten (PostgreSQL wire) | Only the exact-case `ILIKE`/`ilike` spellings are normalized. |
| `UPDATE ... RETURNING`, `DELETE ... RETURNING` outside the PostgreSQL wire | The vitess grammar carries `RETURNING` on the `INSERT` production only. The PostgreSQL wire reattaches the clause to the parsed statement, so both forms work there; any other path that translates PostgreSQL syntax refuses them with `*engine.UnsupportedSyntaxError`. See [upstream-gaps.md](upstream-gaps.md). |

## Conformance

`sdk/go/gorm/conformance` runs **GORM's own upstream test suite** against QRDB
over three surfaces: `gorm.io/driver/mysql` on `node://` in process, the same
dialector over the MySQL wire port, and `gorm.io/driver/postgres` over the PostgreSQL wire
port. It is a separate Go module, so `go test ./...` at the repository root and
`make test` never touch it.

Its README documents the `make gorm-suite-sync` (fetch, verify, materialize)
and `make conformance-test-gorm-*` targets, one per surface.

The upstream suite is pinned by tag and verified by whole-tarball **and**
per-file SHA-256 against `GORM_SUITE.lock`. Expected failures live in a typed,
compiled allowlist that **ratchets**: a test in the allowlist that starts
passing fails the run, so no entry can silently keep excusing a test that was
actually fixed.

Two allowlist fields exist because a run has to be able to finish and to mean
something:

- **`AbortsRun`** — the test ends the `go test` process rather than failing
  (most nil-deref after a call they did not expect to fail; one hangs). The
  runner excludes these with `-skip`, because one of them truncates the suite
  and turns a partial measurement into a reported result. The runner also
  compares its results against `go test -list`, so a truncated run is reported
  as **RUN TRUNCATED** rather than as a pile of missing entries.
- **`Unstable`** — the outcome tracks what an earlier test left behind rather
  than anything about this test. The upstream suite shares one set of models,
  its migration tests drop and re-create them, and when a re-creation partially
  fails the shared tables stay dropped. These are exempt from the stale-pass
  check because a passing run says nothing about them either.

The harness runs every target in pessimistic SQL concurrency
([row locking](../row-locking/)): the node target through its DSN
(`concurrency=pessimistic`), the wire targets by creating their database with
`--sql-concurrency pessimistic`. Under it `TestConcurrentMany2ManyAssociation`
passes on all three and is not allowlisted.

The go-mysql-server defects the suite exposes are registered in
[upstream-gaps.md](upstream-gaps.md).

**This harness is infrastructure, not a gate**, and a tracked fraction of the
suite is expected to fail. For the current numbers, the tracked failure list,
and the qrdb-side bugs it has found, read
[`sdk/go/gorm/conformance/README.md`](../../sdk/go/gorm/conformance/README.md) —
that file is the source of truth and is updated with each measurement.

## Reference

| Topic | Source |
|---|---|
| `Open`, `NewConfig`, the defaults | `sdk/go/gorm/qrdb.go` |
| The error type the driver returns | `sdk/go/driver/engine_errors.go` |
| Dialector, migrator, error translation | `gorm.io/driver/mysql` |
| DSN grammar and schemes | `sdk/go/driver/dsn.go`, `sdk/go/driver/driver.go` |
| `node://` connector | `sdk/go/driver/node/node.go` |
| Engine semantics | [architecture.md](architecture.md) |

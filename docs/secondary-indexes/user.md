# Secondary Indexes — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26
> Conflicts with this document are defects. Fix them here first.

An index turns "find every user whose email is X" from a full scan into a
lookup. Most of the time you do not create one by hand: you tag the field on
your Go type and the DAO registers the index for you.

## Prerequisites

A reachable server, client certificates, an unsealed barrier, and the `index:*`
permissions for the verbs you use.

## First run

`qrdbd` serves REST on port `63002` and gRPC on `63003` by default, and
requires client certificates (`--tls-client-auth` defaults to
`require_and_verify`). The `qrdb` CLI defaults to the Unix socket transport,
which is off unless the server was started with `--enable-unix`. To reach a
default server, name the REST transport and your certificates:

```bash
qrdb --transport rest --server https://localhost:63002 \
  --ca-file ca.pem --cert-file client.pem --key-file client-key.pem \
  index list
```

The same call with curl:

```bash
curl --cacert ca.pem --cert client.pem --key client-key.pem \
  https://localhost:63002/index/list
```

Create your first index and look a value up:

```bash
qrdb --transport rest --server https://localhost:63002 \
  --ca-file ca.pem --cert-file client.pem --key-file client-key.pem \
  index create qrdb.User.Email --field Email --unique

qrdb --transport rest --server https://localhost:63002 \
  --ca-file ca.pem --cert-file client.pem --key-file client-key.pem \
  index query qrdb.User.Email --value alice@example.com
```

The examples below leave out the connection flags. Add them, or use the
transport your setup already has.

## The usual path: tag the field

```go
type User struct {
	ID       uint64 `json:"id"`
	Email    string `json:"email"    index:"unique"`
	Status   string `json:"status"   index:"true"`
	Username string `json:"username" index:"unique,case_insensitive"`
	Name     string `json:"name"`
}
```

The options in an `index` tag are `true` (or `normal`), `unique`,
`case_insensitive` (or `ci`), `case_sensitive` (or `cs`), `sparse` and
`fulltext` (or `fts`). Separate several with commas. An empty tag is an error.

Build a DAO for `User` and the indexes exist. No `index create` call, no
migration step. Then query by intent and let the planner pick the access path:

```go
users, err := dao.Find(ctx).Where("Email = ?", "alice@example.com").Execute()
```

A tagged field whose Go type is an integer or a float gets a **numeric** index,
so range queries over it compare numbers, not text:

```go
type Member struct {
	ID  uint64 `json:"id"`
	Age int    `json:"age" index:"true"`
}

// Members aged 2 and 10 both match: 10 is not "less than" 2 here.
adults, err := dao.Find(ctx).Where("Age >= ?", 2).Execute()
```

`>`, `>=`, `<`, `<=`, `BETWEEN` and `=` all use the index. `PREFIX` on a number
does not — it asks about the digits, so it scans and filters instead. A numeric
type with its own `MarshalJSON` or `MarshalText` is indexed as text, and a query
on it scans every record.

## Query with the fluent API

`Find(ctx)` builds a query; `Where` calls combine with AND; `Execute`,
`ExecutePage`, `First` or `Count` runs it. In `Where`, name a field by its Go name
or its JSON name; in `OrderBy`, by its Go name. The
operators are `=`, `!=`, `>`, `>=`, `<`, `<=`, `IN`, `BETWEEN` and `PREFIX`.
Numbers compare by value, whatever their Go types. For any other type, pass a
value of the field's type.

```go
user, err := userDAO.Find(ctx).
    Where("Email = ?", "alice@example.com").
    First()

users, err := userDAO.Find(ctx).
    Where("Age > ?", 30).
    OrderBy("Name").
    Execute()

products, err := productDAO.Find(ctx).
    Where("Price BETWEEN ? AND ?", 10.0, 100.0).
    Execute()

mods, err := userDAO.Find(ctx).
    Where("Role IN ?", []string{"admin", "moderator"}).
    Execute()

matches, err := userDAO.Find(ctx).
    Where("Username PREFIX ?", "alice").
    Execute()

page, err := userDAO.Find(ctx).
    Where("Status = ?", "active").
    OrderBy("CreatedAt", dao.SortDescending).
    Page(2, 20). // page 2, 20 items per page
    ExecutePage()
// PageResult{Entities, Total, Page, PageSize, HasMore}

n, err := userDAO.Find(ctx).
    Where("Status = ?", "active").
    Count()
```

`SortDirection` is `dao.SortAscending` (the default) or `dao.SortDescending`.
`OrderBy` sorts in memory: numbers by value, `time.Time` in time order, and every
other type by its text form.

To group and aggregate:

```go
result, err := orderDAO.Find(ctx).
	GroupBy("CustomerID").
	Aggregate(dao.Count(), dao.Sum("Amount"), dao.Avg("Amount"),
		dao.Min("Amount"), dao.Max("Amount"))
```

See [engineering.md](engineering.md#dao-aggregations) for the result types and
limits.

## Creating an index by hand

Use the CLI when the data has no Go entity type behind it.

```bash
qrdb index create qrdb.User.Email --field Email --unique
```

Index names are `{database}.{entityType}.{FieldName}` — the scoping is what lets
`myapp.User.Email` and `qrdb.User.Email` coexist.

## Common tasks

**Index a collection.** Declare the indexes when you create it. The create
fails, leaving nothing behind, if any of them cannot be built.

```go
info, err := collectionService.CreateCollection(ctx, &service.CreateCollectionRequest{
    Name:     "users",
    Database: "myapp",
    Indexes: []service.IndexDefinition{
        {FieldName: "Email", Unique: true},
        {FieldName: "Status"},
        {FieldName: "Department", Sparse: true},
    },
})
```

**Look up entities by an exact value.**

```bash
qrdb index query qrdb.User.Email --value alice@example.com
```

**Scan a value range.** The range is `[start, end)` — start included, end
excluded.

```bash
qrdb index scan qrdb.Order.Total --start 100 --end 500
```

For a field holding numbers, create the index with `--numeric`. A text index
orders `"10"` before `"2"`, so on a text index the scan above also returns
totals of `2` and `1000`, which sort between `"100"` and `"500"` as text. On a
numeric index each bound must be a number.

```bash
qrdb index create qrdb.Order.Total --field Total --numeric
```

**See what indexes exist.**

```bash
qrdb index list
qrdb --database billing index list
```

**Drop one you no longer need.** Each index costs a write on every entity
change, so unused indexes are not free.

```bash
qrdb index drop qrdb.Order.Status
```

**Index a field that most records do not have.** Every index already leaves out
records missing the field. `--sparse` records that intent on the definition; the
in-process memory store also leaves out empty values.

```bash
qrdb index create qrdb.User.Nickname --field Nickname --sparse
```

**Speed up a query that filters on two fields.** Declare a compound index on the
entity type. Field order matters — put the field you always filter on first.

```go
func (m Message) CompoundIndexes() []index.CompoundIndexDef {
	return []index.CompoundIndexDef{
		{Fields: []string{"ConversationID", "Timestamp"}},
	}
}
```

With it, `ConversationID = ? AND Timestamp > ?` uses one index instead of
one index plus a post-filter, when `Timestamp` is a string. The planner does not
use a compound index with a numeric member.

Only the in-process store `sdk.NewEmbeddedKVStore` builds compound indexes. On
every other store the same query gives the same answer through a single-field
index or a full scan, so tag the leading field as well.

## Query your entities with SQL

A DAO built in the same process as the SQL provider, such as on an embedded
node, makes its entity type a SQL table over the same data and indexes. A DAO in
a client process registers nothing on a remote server.

```go
type User struct {
    ID    uint64 `json:"id" index:"unique"`
    Name  string `json:"name" index:"true"`
    Email string `json:"email" index:"unique"`
    Age   int64  `json:"age"`
}

func (u *User) EntityID() uint64      { return u.ID }
func (u *User) SetEntityID(id uint64) { u.ID = id }
```

```go
userDAO, _ := dao.New[*User](kvStore, "users", func() *User { return &User{} })
```

```sql
-- Read data written by DAO
SELECT * FROM users WHERE email = 'alice@example.com';
-- Uses the same index registered by the DAO

-- Write data readable by DAO
INSERT INTO users (_id, name, email, age) VALUES (456, 'Bob', 'bob@example.com', 25);
-- Stored in same format, visible to both DAO and SQL
```

`_id` is the entity's ID; the other columns are named by the fields' JSON
names. `dao.WithDatabase("myapp")` scopes the table to that database: only
that database lists it and opens it. See
[engineering.md](engineering.md#entity-to-sql-bridge) for types, codecs and
scoping.

## Store a secret key in an entity

Declare the field as `dao.SecretBytes` and build the DAO
with the MessagePack codec. The key stays in locked, protected memory, and you destroy it when you are done with it.

```go
type Credential struct {
	ID    uint64          `msgpack:"id"`
	Label string          `msgpack:"label"`
	Key   dao.SecretBytes `msgpack:"key"`
}

func (c *Credential) EntityID() uint64      { return c.ID }
func (c *Credential) SetEntityID(id uint64) { c.ID = id }

credDAO, err := dao.New[*Credential](store, "creds", newCredential,
	dao.WithCodec(dao.CodecMsgPack))

key, err := dao.NewSecretBytes(raw) // raw is wiped
err = credDAO.Save(ctx, &Credential{Label: "signing", Key: key})
key.Destroy()

got, err := credDAO.Get(ctx, id)
defer got.Key.Destroy()
err = got.Key.WithBytes(func(k []byte) error { return sign(k) })
```

Only MessagePack can carry the field. Every other codec, including the default
JSON, refuses the entity type when the DAO is built. You also cannot index the
field or query it through SQL. At rest the record is encrypted by the
database's barrier, the same as any other value.

See [engineering.md](engineering.md#secret-entity-fields) for the full
contract.

## Troubleshooting

**A compound index is not being used.** Check the leading field. An index on
`(A, B)` helps `A = ? AND B = ?`, but does nothing for `A = ?` or `B = ?` on
its own: the query must match at least the first two fields, in order. Tag `A`
as well if you filter on it alone.

**`A = ? AND C = ?` is still slow with an index on `(A, B, C)`.** There is a gap
at `B`, so the compound index is not used at all. Add an index on `(A, C)`, or
tag `A` or `C`.

**A query on an indexed time field is still slow.** A `time.Time` field is not
served from its index: the index holds the time as text, which is not in time
order. The query reads the records and filters them. Filter on another indexed
field as well, or store the time as an integer, such as Unix seconds, and index
that.

**Creating a unique index failed.** The existing data already violates
uniqueness. Find and fix the duplicates first — the index refuses to be created
over data it could not enforce. A refused create leaves an index of the same
name, its entries and its definition as they were. In a Pebble-backed cluster
mid-upgrade, until every member has the cluster feature `index-unique-strict`,
the create instead succeeds and leaves the later duplicate out of the index,
as the release before does. Such an index is not checked against the record it
left out: a write that repeats that record's value is not refused because of
it, and a lookup of the value does not return that record. To repair it, once
every member runs a release with `index-unique-strict` enabled, fix the
duplicates and issue the same create again: the first create carrying the
strict flag over an index built without it re-reads the records and rebuilds
the index with every record in it, or is refused, leaving the index as it was,
if duplicates remain.

A numeric index is not checked this way: a new unique `--numeric` index over
duplicates is created and leaves the later record out. Look for duplicates
yourself first.

**A write was rejected with a uniqueness error.** That is the unique index doing
its job. It refuses the write rather than overwriting the other record.

**A query against an index name returns "not found".** The name is wrong — most
often the database or entity prefix is missing. It is a hard error rather than a
silent full scan on purpose, so a typo shows up immediately instead of as a
mysterious slowdown in production.

**An `index query` with an empty `--value` is refused.** REST and MCP require a
non-empty value for an exact match.

**Writes got slower after adding indexes.** Expected: every index adds one
storage write per entity `Put` or `Delete`. Faster reads are bought with slower
writes. Drop the indexes you are not querying.

**A range scan over numbers returns the wrong records.** The index was created
without `--numeric`, so it compares text. Run `index create` for it again with
`--numeric`: asked for a different value type, the existing index is rebuilt
from the stored records. An index the DAO
registers from a tag switches to numeric terms by itself.

**A lookup of `a` also returns records holding `a:b`, or a text range is off
at its edges.** The text index was built before entries were stored in value
order. Run `index create` for it again once every node in the group runs a
release with the `index-key-order` cluster feature: the index is rebuilt from
its records in value order. No record changes.

**`rebuilding index "a" would clear entries of index "a:b"`.** One index's name
is the other's followed by `:`, so their entries are stored in one range and
rebuilding either would delete entries of the other. Drop both, then create
them under names where neither is the other followed by `:`, such as `a` and
`a_b`. Drop both rather than one: a drop also clears entries of the index you
keep. No record changes.

**A numeric scan fails with an invalid bound.** A bound on a numeric index must
be a number. `NaN` has no place in the order, so it is refused rather than
treated as empty, and records holding `NaN` are never in the index.

**You want `WHERE LOWER(name) = ?` or an index over only active rows.**
Expression indexes and partial indexes do not exist. Use a
`case_insensitive` tag for the first case; for the second, index the status
field and let the planner combine.

**You want text search, not exact match.** Indexes do exact and range matching.
Free-text search is a separate feature — see
[../full-text-search/user.md](../full-text-search/user.md).

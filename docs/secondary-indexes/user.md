# Secondary Indexes — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26
> Conflicts with this document are defects. Fix them here first.

An index turns "find every user whose email is X" from a full scan into a
lookup. Most of the time you do not create one by hand: you tag the field on
your Go type and the DAO registers the index for you.

## Prerequisites

A reachable server, client certificates, an unsealed barrier, and the `index:*`
permissions for the verbs you use.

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

Build a DAO for `User` and the indexes exist. No `index create` call, no
migration step. Then query by intent and let the planner pick the access path:

```go
users, err := dao.Find(ctx).Where("Email = ?", "alice@example.com").Execute()
```

In a tenant's own store, open the DAO with `sdk.OpenTenantDAO`, on every
request if you like: it registers the indexes once and proposes nothing after
that. An index keeps the definition it was first registered with: an open whose
struct tags say something else, such as `unique` on a field first indexed
without it, is refused. `sdk.DAOWithDatabase` with a new name registers another
index over the same records.

The DAO's records are kept apart from the tenant's databases, so read them back
through `sdk.OpenTenantDAO` too. The tenant's store needs an atomic
compare-and-swap, which every store a qrdb node serves has; the open refuses a
store without one with `sdk.ErrKVAtomicWriteUnsupported`.

```go
users, err := sdk.OpenTenantDAO(ctx, node.Services().StoreResolver, "acme", "user",
	func() *User { return &User{} }, sdk.WithIDGenerator(gen))
if errors.Is(err, sdk.ErrTenantStoreSealed) {
	// sealed, or its home cannot be reached: no other store answered
}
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
type with its own `MarshalJSON` or `MarshalText` is indexed as text.

## Creating an index by hand

Use the CLI when the data has no Go entity type behind it.

```bash
qrdb index create qrdb.User.Email --field Email --unique
```

Index names are `{database}.{entityType}.{FieldName}` — the scoping is what lets
`myapp.User.Email` and `qrdb.User.Email` coexist.

## Common tasks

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

**Index a field that most records do not have.** Use `--sparse`, so records
missing the field are left out rather than all bunched under an empty value.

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

With it, `ConversationID = ? AND Timestamp > ?` uses one index instead of one index
plus a post-filter.

**A secret field cannot be indexed.** A `dao.SecretBytes` field is refused as
an index field and cannot be queried through SQL; storing one is the DAO's
business, described in
[../17-entity-sql-bridge.md](../17-entity-sql-bridge.md#secret-fields).

## Troubleshooting

**A compound index is not being used.** Check the leading field. An index on
`(A, B)` helps `A = ?` and `A = ? AND B = ?`, but does nothing for `B = ?` on
its own — the query must match a contiguous prefix starting at the first field.

**`A = ? AND C = ?` is still slow with an index on `(A, B, C)`.** There is a gap
at `B`, so only the `A` prefix is used and `C` is filtered afterwards. Either
add an index on `(A, C)` or accept the post-filter.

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

**A write was rejected with a uniqueness error.** That is the unique index doing
its job. It refuses the write rather than overwriting the other record.

**A query against an index name returns "not found".** The name is wrong — most
often the database or entity prefix is missing. It is a hard error rather than a
silent full scan on purpose, so a typo shows up immediately instead of as a
mysterious slowdown in production.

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

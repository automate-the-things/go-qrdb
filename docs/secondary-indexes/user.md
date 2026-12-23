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

Name the Go field in `Where` (`Age`, not the JSON name `age`).

`>`, `>=`, `<`, `<=`, `BETWEEN` and `=` all use the index. `PREFIX` on a number
does not — it asks about the digits, so it scans and filters instead. A numeric
type with its own `MarshalJSON` or `MarshalText` is indexed as text, and a query
on it scans every record.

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

**Index a field that most records do not have.** Records missing the field are
left out of every index. `--sparse` records that you expect this; it does not
change what is indexed.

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
plus a post-filter. A compound index holding an integer or float field is not
used by the planner, so give it text fields.

**A secret field cannot be indexed.** A `dao.SecretBytes` field is refused as
an index field and cannot be queried through SQL; storing one is the DAO's
business, described in
[../17-entity-sql-bridge.md](../17-entity-sql-bridge.md#secret-fields).

## Troubleshooting

**A compound index is not being used.** Check the leading field. An index on
`(A, B)` helps `A = ? AND B = ?`, but does nothing for `A = ?` or `B = ?` on
its own: the query must match at least the first two fields, in order. Tag `A`
as well if you filter on it alone.

**`A = ? AND C = ?` is still slow with an index on `(A, B, C)`.** There is a gap
at `B`, so the compound index is not used at all. Add an index on `(A, C)`, or
tag `A` or `C`.

**An `IN` filter on an indexed field returns nothing.** The planner sends `IN`
to the index without its list of values. Run one `=` query per value instead.

**Creating a unique index failed.** Existing records already share a value. Find
and fix the duplicates first. Check a numeric field yourself before creating a
unique `--numeric` index: that create succeeds and leaves the second record of a
shared value out of the index.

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

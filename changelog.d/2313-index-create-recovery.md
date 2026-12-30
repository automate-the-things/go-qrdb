Fixed:

- **Index re-creates give every replica the same index (#2313).** While a group
  cannot yet use the key-order create form, a re-create that changes an
  index's value type is refused as unavailable instead of being built from
  storage that misses earlier writes of the same batch. So is a numeric create
  of a new name: numeric indexes cannot be created in a group until its
  `index-catalog` and `index-key-order` features are active. A unique index is
  moved to another key scope only when its duplicate check sees those writes
  too; otherwise, and for every unique numeric index, the existing index is
  kept.
- **A failed snapshot recovery no longer serves an empty store (#2313).** Reads,
  writes, snapshots and state hashes are refused until a recovery succeeds or
  the store is reopened. Reopening the same store also moves indexes that have
  no catalog record to the reopened database, and a successful recovery ends
  the refusal a failed rollback left behind.

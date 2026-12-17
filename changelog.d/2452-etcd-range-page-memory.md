Changed:

- **A limited etcd `Range` loads the values of its page alone (#2452).** The
  count, `more`, the mod- and create-revision bounds and a sort by key,
  version, create revision or mod revision are answered from key metadata,
  so paging a range of N keys in pages of L holds the values of L keys per
  page, not of N. A sort by value still reads the range's values. The answer
  is unchanged: one read at one revision.

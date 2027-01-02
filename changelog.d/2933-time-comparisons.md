Fixed:

- **DAO queries compare times and defined string types by value (#2933).**
  On a `time.Time` field `>=`, `<=` and `BETWEEN` matched every record, `>`
  and `<` matched none, and `=` missed the same instant at another offset.
  Two times are now equal when they are the same instant, and a type such as
  `type Status string` compares like a plain string. Two values without an
  order, such as text against a time field or a `NaN`, match nothing under
  the range operators.
- **A query on an indexed time field returns the right records (#2933).** The
  index holds the time as text, so lookups found nothing and ranges were
  wrong. Such a predicate, and `QueryByIndex`, `ScanByIndex`, `PageByIndex`
  and `CountByIndex` given a time value, now read the records and filter them.
  Nothing changes on disk.

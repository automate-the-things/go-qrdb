Fixed:

- **A DAO `Where` that names a field by its JSON name selects records
  (#2901).** `Where("email = ?", x)` on a field `Email` tagged `json:"email"`
  passed validation and matched nothing; it now selects what `Email` does,
  with or without an index. A Go name wins over another field's equal JSON
  name.
- **DAO queries compare numbers by value (#2901).** `=`, `!=` and `IN`
  compared Go types, so `Where("Age = ?", 30)` never matched an `int64` field
  and `!=` matched every record. The comparison of every operator is now
  exact, so integers above 2^53 that differ are never equal.
- **`IN` works on an indexed field and with a slice of any type (#2901).** On
  an indexed field its values never reached the index and no record matched;
  a slice such as `[]int` was compared as one value.
- **`OrderBy` sorts numbers by value and times in time order (#2901).** Both
  were sorted as text, so 10 came before 2. `PageQuery.SortField` sorts the
  same way.

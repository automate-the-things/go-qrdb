Fixed:

- **Several DAO aggregates in one call no longer share a total (#2927).**
  `Aggregate(Sum("A"), Sum("B"))` returned A+B for both, `Sum` with `Avg` of
  one field returned double of each, and `Min` or `Max` of two fields returned
  one value for both. Each function now returns what it returns when asked
  alone, with and without `GroupBy`.
- **A DAO query on two indexed fields returns exactly the matching records
  (#2927).** The records each index selected were matched by their printed
  text, so a record holding a nested pointer was left out, and an entity type
  with its own `String()` method could return a record that matched only one of
  the predicates. They are now matched by record key.

Fixed:

- **A query with equality on every field before the time member of a compound index returns its records (#3799).** Such a query was answered with no records and no error, because it was planned as an exact lookup in an index whose keys also hold the time.

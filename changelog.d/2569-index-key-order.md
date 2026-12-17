Fixed:

- **Text index entries are stored in value order (#2569).** A text value containing `:` is a value like any other: a lookup of `a` no longer returns records holding `a:b`, a unique index refuses only an equal value, and a range honours an exclusive start and an inclusive end. Numeric entries do not change. The encoding version, `index.TextEncodingVersion`, is recorded in the index definition, and a replicated group uses the new encoding only once every member has the cluster feature `index-key-order`.

  Operator note: each text index is rebuilt from its records when it is next created, keeping its definition (field, uniqueness, case folding); no record changes. Until then it keeps serving in its old encoding, and a create sent before the feature was active never moves an index back. Embedded entity indexes are built in value order at once.

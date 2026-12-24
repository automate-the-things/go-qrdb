Changed:

- **The vector metrics carry no namespace name (#2729).**
  `qrdb_vector_vector_count` and `qrdb_vector_index_size_bytes` have one
  label, `tenant`: the count is the tenant's total over all its namespaces. A
  namespace name is the tenant's data and is no longer on `/metrics`.

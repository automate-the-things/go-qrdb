Fixed:

- **Vectors written during an index rebuild are searchable after it (#2924).** An upsert or a delete that runs beside `RebuildIndex`, or beside the first search of a namespace without an index, is now in the index that goes live, and a namespace deleted meanwhile gets no index. A rebuild that cannot insert a stored vector now ends as failed with the error in its progress answer, and keeps the old index. Before, such a write could stay out of search results until the next rebuild.
- **A search that cannot reach its namespace is refused (#2924).** Similarity and hybrid search on an unknown namespace, or on one of another tenant, now answer not-found (404, `NOT_FOUND`) on every transport, and a storage failure is an error. Before, both answered success with no results.

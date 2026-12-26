Fixed:

- **A vector just added to an HNSW index can be found (#2783).** Adding a vector could push its neighbours over their connection limit, and pruning them dropped their links to the new vector, because the index did not hold it yet. When every neighbour was pruned, no search found the vector until a later insert linked to it. The index now holds the vector before it links it.

Fixed:

- **An HNSW index finds every vector inserted into it (#3099).** A vector inserted where its neighbours were already at their connection limit could end with no link to it: it was stored and counted, but no similarity search returned it. An index built before this release keeps such gaps while it is in memory; `RebuildIndex` builds it again without them.

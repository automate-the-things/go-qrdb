Changed:

- **Vector search options do what the documentation says, on every transport (#2937).** `min_score` and `ef_search` are options of similarity search, search by ID and hybrid search over REST, gRPC, the unix socket, QUIC, MCP, the Go SDK and the CLI.
  - `score` is higher for more similar vectors under every metric: the cosine similarity, the dot product, and 1 / (1 + distance) for `euclidean` and `manhattan`. Earlier releases returned the distance as the score.
  - `min_score` is a lower bound on the score. Earlier releases read it as the greatest distance allowed, so check a value you already use. Absent is no bound; 0 and negative values are bounds. In the Go SDK `MinScore` is a `*float32`, nil for no bound.
  - `ef_search` holds for the one request on an `hnsw` index and no longer changes the width other searches use.
  - A search with a metadata filter returns `k` results whenever a `flat` or `ivf_flat` namespace holds that many matches. The hybrid response carries `total_candidates` and `total_filtered` on every transport; on `hnsw` they show when a match may have been missed.
  - `vector_weight`, `metadata_weight`, `reranking_algorithm` and a `filter_operator` other than `AND` are refused instead of ignored.
  - `min_score`, `vector_weight` and `metadata_weight` have presence in the protobuf messages. The encoded bytes are the same, the generated Go types are not, so `capabilities.WireVersion` rises from 2 to 3.

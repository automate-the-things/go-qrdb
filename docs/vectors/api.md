# Vector Database — API

> **Status: NORMATIVE for shipped behaviour; APPROVED, not yet implemented, for the target design** ·
> Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.
>
> "Target" notes describe the vector half of the multi-model database program
> ([architecture.md](architecture.md)).

gRPC service `qrdb.v1.QRDBService`. The Unix socket transport serves the same
gRPC wire over a UDS, so its methods match the gRPC column. Every capability
here requires a `qrdb_vector` build; without it the handlers are not registered
and `admin capabilities` omits `vector`.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded (`Client.Vector()`) | `scp` permission |
|---|---|---|---|---|---|---|
| Create namespace | `POST /vector/namespace` | `VectorCreateNamespace` | `vector.CreateNamespace` | `qrdb_vector_create_namespace` | `CreateNamespace` | `vector:namespace_create` |
| Delete namespace | `POST /vector/namespace/delete` | `VectorDeleteNamespace` | `vector.DeleteNamespace` | `qrdb_vector_delete_namespace` | `DeleteNamespace` | `vector:namespace_delete` |
| List namespaces | `GET /vector/namespaces` | `VectorListNamespaces` | `vector.ListNamespaces` | `qrdb_vector_list_namespaces` | `ListNamespaces` | `vector:namespace_list` |
| Namespace info | `GET /vector/namespace/info` | `VectorGetNamespaceInfo` | `vector.GetNamespaceInfo` | `qrdb_vector_get_namespace_info` | `GetNamespaceInfo` | `vector:namespace_info` |
| Update namespace | `POST /vector/namespace/update` | `VectorUpdateNamespace` | `vector.UpdateNamespace` | `qrdb_vector_update_namespace` | `UpdateNamespace` | `vector:namespace_update` |
| Upsert | `POST /vector/upsert` | `VectorUpsert` | `vector.Upsert` | `qrdb_vector_upsert` | `UpsertVector` | `vector:upsert` |
| Get | `GET /vector/get` | `VectorGet` | `vector.Get` | `qrdb_vector_get` | `GetVector` | `vector:get` |
| Delete | `POST /vector/delete` | `VectorDelete` | `vector.Delete` | `qrdb_vector_delete` | `DeleteVector` | `vector:delete` |
| Batch upsert | `POST /vector/batch/upsert` | `VectorBatchUpsert` | `vector.BatchUpsert` | `qrdb_vector_batch_upsert` | `BatchUpsert` | `vector:batch_upsert` |
| Batch delete | `POST /vector/batch/delete` | `VectorBatchDelete` | `vector.BatchDelete` | `qrdb_vector_batch_delete` | `BatchDeleteVectors` | `vector:batch_delete` |
| List vectors | `GET /vector/list` | `VectorList` | `vector.List` | `qrdb_vector_list` | `ListVectors` | `vector:list` |
| Update metadata | `POST /vector/metadata` | `VectorUpdateMetadata` | `vector.UpdateMetadata` | `qrdb_vector_update_metadata` | `UpdateMetadata` | `vector:update_metadata` |
| Search similar (k-NN) | `POST /vector/search/similar` | `VectorSearchSimilar` | `vector.SearchSimilar` | `qrdb_vector_search_similar` | `SearchSimilar` | `vector:search_similar` |
| Search by metadata | `POST /vector/search/metadata` | `VectorSearchByMetadata` | `vector.SearchByMetadata` | `qrdb_vector_search_by_metadata` | `SearchByMetadata` | `vector:search_by_metadata` |
| Hybrid search | `POST /vector/search/hybrid` | `VectorHybridSearch` | `vector.HybridSearch` | `qrdb_vector_hybrid_search` | `HybridSearch` | `vector:hybrid_search` |
| Search by ID | `POST /vector/search/by-id` | `VectorSearchByID` | `vector.SearchByID` | `qrdb_vector_search_by_id` | `SearchByID` | `vector:search_by_id` |
| Rebuild index | `POST /vector/index/rebuild` | `VectorRebuildIndex` | `vector.RebuildIndex` | `qrdb_vector_rebuild_index` | `RebuildIndex` | `vector:rebuild_index` |
| Rebuild progress | `GET /vector/index/rebuild/progress` | `VectorGetRebuildProgress` | `vector.GetRebuildProgress` | `qrdb_vector_get_rebuild_progress` | `GetRebuildProgress` | `vector:get_rebuild_progress` |
| Index stats | `GET /vector/index/stats` | `VectorGetIndexStats` | `vector.GetIndexStats` | `qrdb_vector_get_index_stats` | `GetIndexStats` | `vector:get_index_stats` |
| Compact namespace | `POST /vector/compact` | `VectorCompactNamespace` | `vector.CompactNamespace` | `qrdb_vector_compact_namespace` | `CompactNamespace` | `vector:compact` |
| Compaction progress | `GET /vector/compact/progress` | `VectorGetCompactionProgress` | `vector.GetCompactionProgress` | `qrdb_vector_get_compaction_progress` | `GetCompactionProgress` | `vector:get_compaction_progress` |

Twenty-one capabilities, all present on all six transports. The SDK method names
drop the `Vector` prefix the gRPC RPCs carry; the mapping above is the
authority.

## Schemas

The examples are REST bodies. Namespace creation:

```json
{ "namespace": "docs", "dimension": 768,
  "distance_metric": "cosine", "index_type": "hnsw", "shard_id": 0 }
```

`distance_metric`: `cosine` · `euclidean` (alias `l2`) · `dot_product` ·
`manhattan`, in any case; the server uses `euclidean` when it is omitted and
refuses any other name with 400 (`INVALID_ARGUMENT` over gRPC). Over gRPC,
Unix and QUIC the metric is the `DistanceMetric` enum: `DISTANCE_COSINE` (0,
the default), `DISTANCE_EUCLIDEAN` (1), `DISTANCE_DOT_PRODUCT` (2),
`DISTANCE_MANHATTAN` (3); any other value is refused with `INVALID_ARGUMENT`,
never read as cosine. `index_type`: `hnsw` · `flat` ·
`ivf_flat` (alias `ivf`), in any case; the server uses `hnsw` when it is omitted
and refuses any other name with 400. Both are immutable after
creation. A `manhattan` namespace of any index type needs the
`vector-manhattan` cluster feature; until it is active the create is refused
with 409 (`FAILED_PRECONDITION` over gRPC). The MCP tool has no defaults: it
requires both `distance_metric` and `index_type`.

Upsert:

```json
{ "namespace": "docs", "id": 1,
  "vector": [0.12, 0.98, -0.44],
  "metadata": { "source": "manual.pdf", "page": 3 },
  "shard_id": 0 }
```

Vector IDs are `uint64` JSON numbers. `vector` length must equal the namespace `dimension`.

**`shard_id` selects nothing today** (see architecture.md "Current state").
Target: it is removed from all twenty-one requests on every transport; the
database named by the request's database scope decides where the namespace
lives. Every capability is then served for every database on every backend,
including volume- and raft-isolated tenants, where it is refused as not
implemented today.

Similarity search:

```json
{ "namespace": "docs", "query_vector": [0.1, 0.2, 0.3],
  "k": 10, "min_score": 0.75, "ef_search": 200, "shard_id": 0 }
```

`min_score` and `ef_search` are options of similarity search, search by ID and
hybrid search on every transport. `min_score` is a lower bound on `score`: 0 and
negative values are bounds, absent means no bound. `score` is higher for more
similar vectors, whatever the metric ([engineering.md](engineering.md), "Search
modes"). `ef_search` is the search width of an `hnsw` index for this request
only; absent or 0 keeps the namespace's value, and other index types ignore it.
gRPC and MCP name the query vector `vector`.

Hybrid search adds `metadata_filter` (a JSON metadata filter object). Its
response carries `total_candidates`, how many vectors the index offered, and
`total_filtered`, how many results passed. Fewer than `k` results with
`total_candidates` below the namespace's vector count mean that an `hnsw` index
may have missed a match. `vector_weight`, `metadata_weight` and
`reranking_algorithm` are refused with 400 (`INVALID_ARGUMENT`), and so is a
`filter_operator` other than `AND`.

Metadata search
takes `filters` plus `limit`/`offset` and no vector.

**Open, for the owner:** whether hybrid search ranks by weights and a reranking
method (`vector_weight`, `metadata_weight`, `reranking_algorithm`), or the three
options are removed.

Asynchronous maintenance: `RebuildIndex` returns a job ID, `CompactNamespace`
an operation ID; the corresponding progress calls take that handle and return
progress state.

## Pagination

- **`ListVectors`** — cursor-based: `limit` plus an opaque `cursor`; follow the
  returned cursor until it is empty. A `limit` of 0 or less means 100; the
  largest page is 1000.
- **`SearchByMetadata`** — offset-based: `limit` and `offset`. A `limit` of 0 or
  less means 100; the largest page is 1000. `total_count` counts the results in
  the page, not all matches.
- **Searches with `k`** are bounded by `k` and are not paginated.
- **`ListNamespaces`** returns at most 100 namespaces of the caller over a
  network transport, which takes no limit or offset. The embedded transport
  takes both, with a limit of at most 1000. The REST reply's `total_count` is
  the full count.

## Status and error mapping

Every vector error is one of the service layer's typed errors, and every
transport classifies it through the one table in `pkg/api/errclass`, so the
answer below is the same on REST, gRPC, the unix socket, QUIC and MCP; the
embedded transport returns the typed error itself.

| Condition | REST | gRPC / Unix | Typed error |
|---|---|---|---|
| Success | 200 | `OK` | — |
| Namespace exists | 409 | `ALREADY_EXISTS` | `service.NamespaceExistsError` |
| Unknown namespace | 404 | `NOT_FOUND` | `service.NamespaceNotFoundError` |
| Vector length ≠ dimension | 400 | `INVALID_ARGUMENT` | `service.DimensionMismatchError` |
| Missing field, non-positive `k`, negative `ef_search`, unsupported search option, zero ID or dimension, storage-refused input | 400 | `INVALID_ARGUMENT` | `service.InvalidVectorError` |
| Invalid namespace name | 400 | `INVALID_ARGUMENT` | `service.InvalidNamespaceNameError` |
| Unknown distance metric name | 400 | `INVALID_ARGUMENT` | `service.UnknownDistanceMetricError` |
| Unknown index type name | 400 | `INVALID_ARGUMENT` | `service.UnknownIndexTypeError` |
| Unknown vector ID | 404 | `NOT_FOUND` | `service.VectorNotFoundError` |
| Malformed request body or query parameter (transport decode) | 400 | `INVALID_ARGUMENT` | — |
| Unknown job/operation ID on a progress call | 404 | `NOT_FOUND` | `service.VectorJobNotFoundError` |
| Metric not active (`manhattan` before its feature is active) | 409 | `FAILED_PRECONDITION` | `service.VectorMetricNotActiveError` |
| Index not trained (IVF) | 409 | `FAILED_PRECONDITION` | `service.VectorIndexUntrainedError` |
| Namespace geometry the service cannot serve | 409 | `FAILED_PRECONDITION` | `service.UnsupportedNamespaceGeometryError` |
| Strict tenant isolation, no tenant bound | 403 | `PERMISSION_DENIED` | `service.TenantRequiredError` |
| Missing permission | 403 | `PERMISSION_DENIED` | — |
| Vector service closed | 503 | `UNAVAILABLE` | `service.VectorServiceClosedError` |
| Barrier sealed | 503 | `UNAVAILABLE` | `service.BarrierSealedError` |
| Storage or index fault | 500 | `INTERNAL` | `service.VectorOperationError` |
| Built without `qrdb_vector` | 404 (route not registered) | `UNIMPLEMENTED` | — |
| Tenant storage quota exceeded (upsert, batch upsert, metadata update) | 429 | `RESOURCE_EXHAUSTED` | `quota.ExceededError` |
| Write to a named database that is being dropped | 409 | `ABORTED` | `database.DroppingError` |
| Target: namespace index still loading after a restart | 503 | `UNAVAILABLE` | `service.VectorIndexWarmingError`, retryable |
| Target: write proposed before the database's drop fence and applied after it | as the drop-fence contract defines | as the drop-fence contract defines | the guard refusal |

## Versioning

Vector REST paths are unversioned (`/vector/...`). Target: removing `shard_id`
is a breaking change carried by a MINOR release.

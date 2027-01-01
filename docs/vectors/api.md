# Vector Database — API

> **Status: NORMATIVE for shipped behaviour; APPROVED, not yet implemented, for the target design** ·
> Scope: go-qrdb · Last verified: 2026-10-21
> Conflicts with this document are defects. Fix them here first.
>
> "Target" notes describe the vector half of the multi-model database program
> ([architecture.md](architecture.md)); they are approved and not
> implemented. OD-n refers to the ruled decisions in
> [../databases/architecture.md](../databases/architecture.md).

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

Twenty capabilities, all present on all six transports. The SDK method names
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
`ivf_flat` (alias `ivf`) · `ivf_pq`, in any case; the server uses `hnsw` when
it is omitted and refuses any other name with 400. Over gRPC, Unix and QUIC the
type is the `VectorIndexType` enum, in which `ivf_pq` is `INDEX_IVF_PQ` (3); a
value outside the enum is refused with `INVALID_ARGUMENT`, never read as hnsw.
Both are immutable after
creation. A `manhattan` namespace of any index type needs the
`vector-manhattan` cluster feature and an `ivf_pq` namespace of any metric the
`vector-ivf-pq` one; until it is active the create is refused
with 409 (`FAILED_PRECONDITION` over gRPC).

A server without `ivf_pq` reads `INDEX_IVF_PQ` as its default, `hnsw`. Over
gRPC, Unix and QUIC the Go SDK, and the CLI through it, therefore reads the
capability report before an `ivf_pq` create and sends the create only when
`activeFeatures` lists `vector-ivf-pq`; otherwise it returns
`*transport.CapabilityUnsupportedError` and sends nothing. The report needs
`admin:capabilities`. A server that does not read the `index_config` of a
rebuild rebuilds with the stored parameters and names no `index_type` in its
answer: the Go SDK returns the same error for a rebuild with `index_config`
answered like that, on every network transport.

An `ivf_pq` namespace takes its parameters as string values of `index_config`:

```json
{ "namespace": "archive", "dimension": 768,
  "distance_metric": "cosine", "index_type": "ivf_pq",
  "index_config": { "num_centroids": "1024", "default_nprobe": "16",
                    "num_subvectors": "96", "num_bits": "8" } }
```

A value out of range, or a `num_subvectors` that does not divide the dimension,
is refused with 400 (`INVALID_ARGUMENT` over gRPC) and the message names the
key. The ranges and defaults are in
[engineering.md](engineering.md#the-ivf_pq-index).

Upsert:

```json
{ "namespace": "docs", "id": 1,
  "vector": [0.12, 0.98, -0.44],
  "metadata": { "source": "manual.pdf", "page": 3 },
  "shard_id": 0 }
```

Vector IDs are `uint64` JSON numbers. `vector` length must equal the namespace `dimension`.

**`shard_id` selects nothing today** (see architecture.md "Current state").
Target: it is removed from all twenty requests on every transport (OD-14 A);
the database named by the request's database scope decides where the
namespace lives. Every capability is then served for every database on every
backend, including volume- and raft-isolated tenants, where it is refused as
not implemented today.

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

Asynchronous maintenance: `RebuildIndex` returns a job ID, `CompactNamespace`
an operation ID; the corresponding progress calls take that handle and return
progress state.

## Pagination

- **`ListVectors`** — cursor-based: `limit` plus an opaque `cursor`; follow the
  returned cursor until it is empty.
- **`SearchByMetadata`** — offset-based: `limit` and `offset`.
- **Searches with `k`** are bounded by `k` and are not paginated.
- **`ListNamespaces`** is not paginated; the namespace count is bounded by an
  operator action.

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
| Unknown vector ID | 404 | `NOT_FOUND` | `service.VectorNotFoundError` |
| Malformed request body or query parameter (transport decode) | 400 | `INVALID_ARGUMENT` | — |
| Unknown job/operation ID on a progress call | 404 | `NOT_FOUND` | `service.VectorJobNotFoundError` |
| Strict tenant isolation, no tenant bound | 403 | `PERMISSION_DENIED` | `service.TenantRequiredError` |
| Missing permission | 403 | `PERMISSION_DENIED` | — |
| Vector service closed | 503 | `UNAVAILABLE` | `service.VectorServiceClosedError` |
| Barrier sealed | 503 | `UNAVAILABLE` | `service.BarrierSealedError` |
| Storage or index fault | 500 | `INTERNAL` | `service.VectorOperationError` |
| Built without `qrdb_vector` | 404 (route not registered) | `UNIMPLEMENTED` | — |
| Target: namespace index still loading after a restart | 503 | `UNAVAILABLE` | `service.VectorIndexWarmingError`, retryable |
| Target: write after the database's drop fence | as the drop-fence contract defines | as the drop-fence contract defines | the guard refusal |

## Versioning

Vector REST paths are unversioned (`/vector/...`). Removing `shard_id` (OD-14
A) is a breaking change carried by a MINOR release.

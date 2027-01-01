// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package grpc

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/internal/searchopts"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/indexsend"
)

// Compile-time interface assertion.
var _ transport.VectorClient = (*Transport)(nil)

// ---------------------------------------------------------------------------
// Enum conversion maps
// ---------------------------------------------------------------------------

// sdkDistanceMetricToProto converts transport DistanceMetric strings to
// proto DistanceMetric values.
var sdkDistanceMetricToProto = map[string]pb.DistanceMetric{
	transport.DistanceCosine:     pb.DistanceMetric_DISTANCE_COSINE,
	transport.DistanceEuclidean:  pb.DistanceMetric_DISTANCE_EUCLIDEAN,
	transport.DistanceDotProduct: pb.DistanceMetric_DISTANCE_DOT_PRODUCT,
	transport.DistanceManhattan:  pb.DistanceMetric_DISTANCE_MANHATTAN,
	"l2":                         pb.DistanceMetric_DISTANCE_EUCLIDEAN,
}

// protoDistanceMetricToSDK converts proto DistanceMetric values to
// transport DistanceMetric strings.
var protoDistanceMetricToSDK = map[pb.DistanceMetric]string{
	pb.DistanceMetric_DISTANCE_COSINE:      transport.DistanceCosine,
	pb.DistanceMetric_DISTANCE_EUCLIDEAN:   transport.DistanceEuclidean,
	pb.DistanceMetric_DISTANCE_DOT_PRODUCT: transport.DistanceDotProduct,
	pb.DistanceMetric_DISTANCE_MANHATTAN:   transport.DistanceManhattan,
}

// distanceMetricToProto converts a caller's distance metric name, in any
// case, to its wire value. An unset name is the wire default, cosine; any
// other name with no wire value is refused rather than sent as cosine.
func distanceMetricToProto(name string) (pb.DistanceMetric, error) {
	if name == "" {
		return pb.DistanceMetric_DISTANCE_COSINE, nil
	}
	if metric, ok := sdkDistanceMetricToProto[strings.ToLower(name)]; ok {
		return metric, nil
	}
	return 0, &transport.UnknownDistanceMetricError{Metric: name}
}

// distanceMetricFromProto converts a server's wire distance metric to its
// transport name. A value this SDK does not know is refused, never read as
// cosine.
func distanceMetricFromProto(metric pb.DistanceMetric) (string, error) {
	if name, ok := protoDistanceMetricToSDK[metric]; ok {
		return name, nil
	}
	return "", &transport.UnknownDistanceMetricError{Metric: metric.String()}
}

// sdkIndexTypeToProto converts transport VectorIndexType strings to
// proto VectorIndexType values.
var sdkIndexTypeToProto = map[string]pb.VectorIndexType{
	transport.IndexHNSW:    pb.VectorIndexType_INDEX_HNSW,
	transport.IndexFlat:    pb.VectorIndexType_INDEX_FLAT,
	transport.IndexIVFFlat: pb.VectorIndexType_INDEX_IVF_FLAT,
	transport.IndexIVFPQ:   pb.VectorIndexType_INDEX_IVF_PQ,
}

// createIndexType converts a caller's index type name, in any case and with
// ivf for ivf_flat, to its wire value. An unset name is the server's default,
// HNSW; any other name is refused rather than sent as HNSW.
func createIndexType(name string) (pb.VectorIndexType, error) {
	if name == "" {
		return pb.VectorIndexType_INDEX_HNSW, nil
	}
	if indexType, ok := sdkIndexTypeToProto[transport.ParseVectorIndexType(name)]; ok {
		return indexType, nil
	}
	return 0, &unknownIndexTypeError{Name: name}
}

// unknownIndexTypeError reports a vector index type name that has no wire
// value.
type unknownIndexTypeError struct {
	Name string
}

// Error returns a human-readable description.
func (e *unknownIndexTypeError) Error() string {
	return "grpc transport: unknown vector index type " + strconv.Quote(e.Name) + " (want hnsw, flat, ivf, ivf_flat or ivf_pq)"
}

// protoIndexTypeToSDK converts proto VectorIndexType values to
// transport VectorIndexType strings.
var protoIndexTypeToSDK = map[pb.VectorIndexType]string{
	pb.VectorIndexType_INDEX_HNSW:     transport.IndexHNSW,
	pb.VectorIndexType_INDEX_FLAT:     transport.IndexFlat,
	pb.VectorIndexType_INDEX_IVF_FLAT: transport.IndexIVFFlat,
	pb.VectorIndexType_INDEX_IVF_PQ:   transport.IndexIVFPQ,
}

// reportedIndexType is the SDK name of the index type a response carries, or
// empty when the server sent none or one this client does not know.
func reportedIndexType(indexType *pb.VectorIndexType) string {
	if indexType == nil {
		return ""
	}
	return protoIndexTypeToSDK[*indexType]
}

// ---------------------------------------------------------------------------
// Namespace operations
// ---------------------------------------------------------------------------

// CreateNamespace creates a new vector namespace through the gRPC
// transport with the specified dimensionality, distance metric, and
// index configuration.
func (t *Transport) CreateNamespace(ctx context.Context, req *transport.CreateNamespaceRequest) (*transport.CreateNamespaceResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	indexParamsJSON, err := marshalStringMapJSON(req.IndexConfig)
	if err != nil {
		return nil, err
	}
	metric, err := distanceMetricToProto(req.DistanceMetric)
	if err != nil {
		return nil, err
	}
	indexType, err := createIndexType(req.IndexType)
	if err != nil {
		return nil, &transport.RequestError{Method: "CreateNamespace", Err: err}
	}
	// ivf_pq goes only to a server that lists vector-ivf-pq as active:
	// another would create the namespace with HNSW.
	if err := indexsend.Require(ctx, req, t.Capabilities, int(codes.PermissionDenied)); err != nil {
		return nil, err
	}

	resp, err := t.client.VectorCreateNamespace(ctx, &pb.VectorCreateNamespaceRequest{
		Namespace:       req.Namespace,
		Dimension:       int32(req.Dimension),
		DistanceMetric:  metric,
		IndexType:       indexType,
		IndexParamsJson: indexParamsJSON,
		ShardId:         req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("CreateNamespace", err)
	}

	return &transport.CreateNamespaceResponse{
		Namespace: req.Namespace,
		Dimension: req.Dimension,
		Timestamp: resp.GetTimestamp(),
		Success:   resp.GetCreated(),
		IndexType: reportedIndexType(resp.IndexType),
	}, nil
}

// UpdateNamespace changes a namespace's index parameters and metadata in
// place via the VectorUpdateNamespace RPC, keeping every vector.
func (t *Transport) UpdateNamespace(ctx context.Context, req *transport.UpdateNamespaceRequest) (*transport.UpdateNamespaceResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	indexParamsJSON, err := marshalStringMapJSON(req.IndexConfig)
	if err != nil {
		return nil, err
	}
	metadataJSON, err := marshalInterfaceMapJSON(req.Metadata)
	if err != nil {
		return nil, err
	}

	resp, err := t.client.VectorUpdateNamespace(ctx, &pb.VectorUpdateNamespaceRequest{
		Namespace:       req.Namespace,
		Dimension:       int32(req.Dimension),
		IndexParamsJson: indexParamsJSON,
		MetadataJson:    metadataJSON,
	})
	if err != nil {
		return nil, mapGRPCError("UpdateNamespace", err)
	}

	return &transport.UpdateNamespaceResponse{
		Namespace:       req.Namespace,
		RequiresRebuild: resp.GetRequiresRebuild(),
		Timestamp:       resp.GetTimestamp(),
		Success:         resp.GetUpdated(),
	}, nil
}

// DeleteNamespace removes a namespace and all its vectors through the
// gRPC transport.
func (t *Transport) DeleteNamespace(ctx context.Context, req *transport.DeleteNamespaceRequest) (*transport.DeleteNamespaceResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	_, err := t.client.VectorDeleteNamespace(ctx, &pb.VectorDeleteNamespaceRequest{
		Namespace: req.Namespace,
		ShardId:   req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("DeleteNamespace", err)
	}

	return &transport.DeleteNamespaceResponse{Success: true}, nil
}

// ListNamespaces returns all vector namespaces through the gRPC
// transport.
func (t *Transport) ListNamespaces(ctx context.Context, req *transport.ListNamespacesRequest) (*transport.ListNamespacesResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.VectorListNamespaces(ctx, &pb.VectorListNamespacesRequest{
		ShardId: req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("ListNamespaces", err)
	}

	namespaces := make([]*transport.NamespaceInfo, len(resp.GetNamespaces()))
	for i, name := range resp.GetNamespaces() {
		namespaces[i] = &transport.NamespaceInfo{
			Namespace: name,
		}
	}

	return &transport.ListNamespacesResponse{
		Namespaces: namespaces,
		TotalCount: len(namespaces),
	}, nil
}

// GetNamespaceInfo returns metadata about a namespace through the
// gRPC transport including dimension, distance metric, index type,
// and vector count.
func (t *Transport) GetNamespaceInfo(ctx context.Context, req *transport.GetNamespaceInfoRequest) (*transport.GetNamespaceInfoResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.VectorGetNamespaceInfo(ctx, &pb.VectorGetNamespaceInfoRequest{
		Namespace: req.Namespace,
		ShardId:   req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("GetNamespaceInfo", err)
	}
	return protoToNamespaceInfo(resp)
}

// protoToNamespaceInfo converts a namespace-info reply, decoding its
// metadata JSON.
func protoToNamespaceInfo(p *pb.VectorNamespaceInfo) (*transport.GetNamespaceInfoResponse, error) {
	metric, err := distanceMetricFromProto(p.GetDistanceMetric())
	if err != nil {
		return nil, err
	}
	metadata, err := unmarshalInterfaceMapJSON(p.GetMetadataJson())
	if err != nil {
		return nil, err
	}
	return &transport.GetNamespaceInfoResponse{
		Namespace:      p.GetNamespace(),
		Dimension:      uint32(p.GetDimension()),
		VectorCount:    uint64(p.GetVectorCount()),
		DistanceMetric: metric,
		IndexType:      protoIndexTypeToSDK[p.GetIndexType()],
		IndexConfig:    p.GetIndexConfig(),
		Metadata:       metadata,
		CreatedAt:      p.GetCreatedAt(),
		UpdatedAt:      p.GetUpdatedAt(),
	}, nil
}

// ---------------------------------------------------------------------------
// Vector CRUD operations
// ---------------------------------------------------------------------------

// UpsertVector inserts or updates a vector in a namespace through the
// gRPC transport.
func (t *Transport) UpsertVector(ctx context.Context, req *transport.UpsertVectorRequest) (*transport.UpsertVectorResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	metadataJSON, err := marshalInterfaceMapJSON(req.Metadata)
	if err != nil {
		return nil, err
	}

	resp, err := t.client.VectorUpsert(ctx, &pb.VectorUpsertRequest{
		Namespace:    req.Namespace,
		Id:           fmtVectorID(req.ID),
		Vector:       req.Vector,
		MetadataJson: metadataJSON,
		ShardId:      req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("UpsertVector", err)
	}

	return &transport.UpsertVectorResponse{
		ID:        req.ID,
		Version:   uint64(resp.GetVersion()),
		Timestamp: resp.GetTimestamp(),
		Success:   resp.GetCreated(),
	}, nil
}

// GetVector retrieves a single vector by ID through the gRPC transport.
func (t *Transport) GetVector(ctx context.Context, req *transport.GetVectorRequest) (*transport.GetVectorResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.VectorGet(ctx, &pb.VectorGetRequest{
		Namespace:   req.Namespace,
		Id:          fmtVectorID(req.ID),
		Consistency: vectorConsistencyToProto(req.Consistency),
		ShardId:     req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("GetVector", err)
	}

	metadata, err := unmarshalInterfaceMapJSON(resp.GetMetadataJson())
	if err != nil {
		return nil, err
	}

	id, err := parseVecID(resp.GetId())
	if err != nil {
		return nil, err
	}

	return &transport.GetVectorResponse{
		ID:        id,
		Vector:    resp.GetVector(),
		Metadata:  metadata,
		Version:   uint64(resp.GetVersion()),
		CreatedAt: resp.GetCreatedAt(),
		UpdatedAt: resp.GetUpdatedAt(),
		Found:     true,
	}, nil
}

// DeleteVector removes a single vector by ID through the gRPC transport.
func (t *Transport) DeleteVector(ctx context.Context, req *transport.DeleteVectorRequest) (*transport.DeleteVectorResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	_, err := t.client.VectorDelete(ctx, &pb.VectorDeleteRequest{
		Namespace: req.Namespace,
		Id:        fmtVectorID(req.ID),
		ShardId:   req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("DeleteVector", err)
	}

	return &transport.DeleteVectorResponse{Success: true}, nil
}

// BatchUpsert inserts or updates multiple vectors through the gRPC
// transport.
func (t *Transport) BatchUpsert(ctx context.Context, req *transport.BatchUpsertRequest) (*transport.BatchUpsertResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	pbVectors := make([]*pb.VectorDataProto, len(req.Vectors))
	for i, v := range req.Vectors {
		pbV, err := sdkVectorDataToProto(v)
		if err != nil {
			return nil, err
		}
		pbVectors[i] = pbV
	}

	resp, err := t.client.VectorBatchUpsert(ctx, &pb.VectorBatchUpsertRequest{
		Namespace: req.Namespace,
		Vectors:   pbVectors,
		ShardId:   req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("BatchUpsert", err)
	}

	return &transport.BatchUpsertResponse{
		InsertedCount: int(resp.GetSucceeded()),
		Success:       resp.GetFailed() == 0,
	}, nil
}

// BatchDeleteVectors removes multiple vectors by ID through the gRPC
// transport.
func (t *Transport) BatchDeleteVectors(ctx context.Context, req *transport.BatchDeleteVectorsRequest) (*transport.BatchDeleteVectorsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	ids := make([]string, len(req.IDs))
	for i, id := range req.IDs {
		ids[i] = fmtVectorID(id)
	}

	resp, err := t.client.VectorBatchDelete(ctx, &pb.VectorBatchDeleteRequest{
		Namespace: req.Namespace,
		Ids:       ids,
		ShardId:   req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("BatchDeleteVectors", err)
	}

	var failedIDs []uint64
	for _, e := range resp.GetErrors() {
		id, parseErr := parseVecID(e.GetId())
		if parseErr == nil {
			failedIDs = append(failedIDs, id)
		}
	}

	return &transport.BatchDeleteVectorsResponse{
		DeletedCount: int(resp.GetDeleted()),
		FailedIDs:    failedIDs,
		Success:      resp.GetFailed() == 0,
	}, nil
}

// ListVectors returns a paginated list of vectors through the gRPC
// transport.
func (t *Transport) ListVectors(ctx context.Context, req *transport.ListVectorsRequest) (*transport.ListVectorsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.VectorList(ctx, &pb.VectorListRequest{
		Namespace: req.Namespace,
		Limit:     int32(req.Limit),
		Cursor:    req.Cursor,
		ShardId:   req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("ListVectors", err)
	}

	vectors := make([]*transport.VectorData, len(resp.GetVectors()))
	for i, v := range resp.GetVectors() {
		vd, err := protoToSDKVectorData(v)
		if err != nil {
			return nil, err
		}
		vectors[i] = vd
	}

	return &transport.ListVectorsResponse{
		Vectors:    vectors,
		NextCursor: resp.GetNextCursor(),
		TotalCount: uint64(resp.GetTotal()),
	}, nil
}

// UpdateMetadata updates the metadata for an existing vector through
// the gRPC transport without modifying the vector data itself.
func (t *Transport) UpdateMetadata(ctx context.Context, req *transport.UpdateVectorMetadataRequest) (*transport.UpdateVectorMetadataResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	metadataJSON, err := marshalInterfaceMapJSON(req.Metadata)
	if err != nil {
		return nil, err
	}

	_, err = t.client.VectorUpdateMetadata(ctx, &pb.VectorUpdateMetadataRequest{
		Namespace:    req.Namespace,
		Id:           fmtVectorID(req.ID),
		MetadataJson: metadataJSON,
		ShardId:      req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("UpdateMetadata", err)
	}

	return &transport.UpdateVectorMetadataResponse{
		ID:      req.ID,
		Success: true,
	}, nil
}

// ---------------------------------------------------------------------------
// Search operations
// ---------------------------------------------------------------------------

// SearchSimilar performs a k-nearest-neighbor search through the gRPC
// transport using a query vector.
func (t *Transport) SearchSimilar(ctx context.Context, req *transport.SearchSimilarRequest) (*transport.SearchSimilarResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := searchopts.CheckSimilar(req); err != nil {
		return nil, err
	}

	resp, err := t.client.VectorSearchSimilar(ctx, &pb.VectorSearchSimilarRequest{
		Namespace:   req.Namespace,
		Vector:      req.QueryVector,
		K:           int32(req.K),
		EfSearch:    int32(req.EfSearch),
		MinScore:    searchopts.MinScore(req.MinScore),
		Consistency: vectorConsistencyToProto(req.Consistency),
		ShardId:     req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("SearchSimilar", err)
	}

	results, err := protoToSDKSearchResults(resp.GetResults())
	if err != nil {
		return nil, err
	}

	return &transport.SearchSimilarResponse{
		Results:       results,
		QueryDuration: resp.GetTook(),
		IndexType:     reportedIndexType(resp.IndexType),
	}, nil
}

// SearchByMetadata returns vectors matching metadata filters through
// the gRPC transport.
func (t *Transport) SearchByMetadata(ctx context.Context, req *transport.SearchByMetadataRequest) (*transport.SearchByMetadataResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	filtersJSON, err := marshalInterfaceMapJSON(req.Filters)
	if err != nil {
		return nil, err
	}

	resp, err := t.client.VectorSearchByMetadata(ctx, &pb.VectorSearchByMetadataRequest{
		Namespace:   req.Namespace,
		FiltersJson: filtersJSON,
		Limit:       int32(req.Limit),
		Offset:      int32(req.Offset),
		Consistency: vectorConsistencyToProto(req.Consistency),
		ShardId:     req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("SearchByMetadata", err)
	}

	results := make([]*transport.VectorData, len(resp.GetResults()))
	for i, v := range resp.GetResults() {
		vd, err := protoToSDKVectorData(v)
		if err != nil {
			return nil, err
		}
		results[i] = vd
	}

	return &transport.SearchByMetadataResponse{
		Results:    results,
		TotalCount: uint64(resp.GetTotal()),
	}, nil
}

// HybridSearch combines vector similarity and metadata filtering
// through the gRPC transport with configurable weights for each
// scoring component.
func (t *Transport) HybridSearch(ctx context.Context, req *transport.HybridSearchRequest) (*transport.HybridSearchResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := searchopts.CheckHybrid(req); err != nil {
		return nil, err
	}

	metadataFiltersJSON, err := marshalInterfaceMapJSON(req.MetadataFilter)
	if err != nil {
		return nil, err
	}

	resp, err := t.client.VectorHybridSearch(ctx, &pb.VectorHybridSearchRequest{
		Namespace:           req.Namespace,
		Vector:              req.QueryVector,
		MetadataFiltersJson: metadataFiltersJSON,
		K:                   int32(req.K),
		MinScore:            searchopts.MinScore(req.MinScore),
		EfSearch:            int32(req.EfSearch),
		Consistency:         vectorConsistencyToProto(req.Consistency),
		ShardId:             req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("HybridSearch", err)
	}

	results, err := protoToSDKSearchResults(resp.GetResults())
	if err != nil {
		return nil, err
	}

	return &transport.HybridSearchResponse{
		Results:         results,
		TotalCandidates: int(resp.GetTotalCandidates()),
		TotalFiltered:   int(resp.GetTotalFiltered()),
		QueryDuration:   resp.GetTook(),
		IndexType:       reportedIndexType(resp.IndexType),
	}, nil
}

// SearchByID searches using an existing vector's ID as the query
// through the gRPC transport, returning its most similar neighbors.
func (t *Transport) SearchByID(ctx context.Context, req *transport.SearchByIDRequest) (*transport.SearchByIDResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := searchopts.CheckByID(req); err != nil {
		return nil, err
	}

	resp, err := t.client.VectorSearchByID(ctx, &pb.VectorSearchByIDRequest{
		Namespace:   req.Namespace,
		Id:          fmtVectorID(req.ID),
		K:           int32(req.K),
		MinScore:    searchopts.MinScore(req.MinScore),
		EfSearch:    int32(req.EfSearch),
		Consistency: vectorConsistencyToProto(req.Consistency),
		ShardId:     req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("SearchByID", err)
	}

	results, err := protoToSDKSearchResults(resp.GetResults())
	if err != nil {
		return nil, err
	}

	return &transport.SearchByIDResponse{
		SourceID:      req.ID,
		Results:       results,
		QueryDuration: resp.GetTook(),
		IndexType:     reportedIndexType(resp.IndexType),
	}, nil
}

// ---------------------------------------------------------------------------
// Index management operations
// ---------------------------------------------------------------------------

// RebuildIndex triggers an asynchronous index rebuild for a namespace
// through the gRPC transport.
func (t *Transport) RebuildIndex(ctx context.Context, req *transport.RebuildIndexRequest) (*transport.RebuildIndexResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	indexParamsJSON, err := marshalStringMapJSON(req.IndexConfig)
	if err != nil {
		return nil, err
	}

	resp, err := t.client.VectorRebuildIndex(ctx, &pb.VectorRebuildIndexRequest{
		Namespace:       req.Namespace,
		ShardId:         req.ShardID,
		IndexParamsJson: indexParamsJSON,
	})
	if err != nil {
		return nil, mapGRPCError("RebuildIndex", err)
	}
	if err := indexsend.RequireRead(req, reportedIndexType(resp.IndexType)); err != nil {
		return nil, err
	}

	// pb.VectorRebuildIndexRequest carries no Async field, so
	// service_vector.go's VectorRebuildIndex handler always builds a
	// service.RebuildIndexRequest with Async left at its zero value
	// (false); vectorService.RebuildIndex therefore always runs
	// performIndexRebuild synchronously and has already completed by the
	// time this RPC returns -- report "completed", matching the REST
	// transport's decoded response (which does forward the server's actual
	// Status) instead of the "running" this client used to hardcode
	// regardless of the true, always-synchronous outcome.
	return &transport.RebuildIndexResponse{
		JobID:     resp.GetJobId(),
		Status:    "completed",
		Timestamp: resp.GetTimestamp(),
		Success:   resp.GetStarted(),
		IndexType: reportedIndexType(resp.IndexType),
	}, nil
}

// GetRebuildProgress returns the current progress of an index rebuild
// through the gRPC transport.
func (t *Transport) GetRebuildProgress(ctx context.Context, req *transport.GetRebuildProgressRequest) (*transport.GetRebuildProgressResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.VectorGetRebuildProgress(ctx, &pb.VectorGetRebuildProgressRequest{
		Namespace: req.Namespace,
		JobId:     req.JobID,
	})
	if err != nil {
		return nil, mapGRPCError("GetRebuildProgress", err)
	}

	return &transport.GetRebuildProgressResponse{
		JobID:           resp.GetJobId(),
		Status:          resp.GetStatus(),
		PercentComplete: resp.GetProgress(),
		StartedAt:       resp.GetStartedAt(),
		CompletedAt:     resp.GetFinishedAt(),
		Error:           resp.GetError(),
	}, nil
}

// GetIndexStats returns statistics about a namespace's vector index
// through the gRPC transport including vector count, memory usage,
// and disk usage.
func (t *Transport) GetIndexStats(ctx context.Context, req *transport.GetIndexStatsRequest) (*transport.GetIndexStatsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.VectorGetIndexStats(ctx, &pb.VectorGetIndexStatsRequest{
		Namespace: req.Namespace,
		ShardId:   req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("GetIndexStats", err)
	}

	return &transport.GetIndexStatsResponse{
		Namespace:        req.Namespace,
		IndexType:        protoIndexTypeToSDK[resp.GetIndexType()],
		VectorCount:      uint64(resp.GetVectorCount()),
		Dimension:        uint32(resp.GetDimension()),
		IndexSizeBytes:   uint64(resp.GetDiskUsage()),
		MemoryUsageBytes: uint64(resp.GetMemoryUsage()),
	}, nil
}

// ---------------------------------------------------------------------------
// Compaction operations
// ---------------------------------------------------------------------------

// CompactNamespace triggers compaction of a namespace's storage
// through the gRPC transport to reclaim space from deleted vectors.
func (t *Transport) CompactNamespace(ctx context.Context, req *transport.CompactNamespaceRequest) (*transport.CompactNamespaceResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.VectorCompactNamespace(ctx, &pb.VectorCompactNamespaceRequest{
		Namespace: req.Namespace,
		ShardId:   req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("CompactNamespace", err)
	}

	return &transport.CompactNamespaceResponse{
		OperationID: resp.GetJobId(),
		Success:     resp.GetStarted(),
	}, nil
}

// GetCompactionProgress returns the current progress of a compaction
// through the gRPC transport.
func (t *Transport) GetCompactionProgress(ctx context.Context, req *transport.GetCompactionProgressRequest) (*transport.GetCompactionProgressResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.VectorGetCompactionProgress(ctx, &pb.VectorGetCompactionProgressRequest{
		Namespace: req.Namespace,
		JobId:     req.OperationID,
		ShardId:   req.ShardID,
	})
	if err != nil {
		return nil, mapGRPCError("GetCompactionProgress", err)
	}

	inProgress := resp.GetStatus() == "running"
	var completedAt *int64
	if finishedAt := resp.GetFinishedAt(); finishedAt != 0 {
		completedAt = &finishedAt
	}

	return &transport.GetCompactionProgressResponse{
		OperationID:     resp.GetJobId(),
		Namespace:       req.Namespace,
		PercentComplete: resp.GetProgress(),
		InProgress:      inProgress,
		StartedAt:       resp.GetStartedAt(),
		CompletedAt:     completedAt,
		Error:           resp.GetError(),
	}, nil
}

// ---------------------------------------------------------------------------
// Conversion helpers
// ---------------------------------------------------------------------------

// fmtVectorID converts a uint64 ID to its string representation for
// the proto wire format.
func fmtVectorID(id uint64) string {
	return strconv.FormatUint(id, 10)
}

// parseVecID converts a proto string ID to a uint64.
func parseVecID(id string) (uint64, error) {
	if id == "" {
		return 0, nil
	}
	n, err := strconv.ParseUint(id, 10, 64)
	if err != nil {
		return 0, &vectorIDParseError{ID: id, Err: err}
	}
	return n, nil
}

// sdkVectorDataToProto converts a transport VectorData to a proto
// VectorDataProto. Metadata is serialized as JSON.
func sdkVectorDataToProto(v *transport.VectorData) (*pb.VectorDataProto, error) {
	if v == nil {
		return nil, nil
	}
	metadataJSON, err := marshalInterfaceMapJSON(v.Metadata)
	if err != nil {
		return nil, err
	}
	return &pb.VectorDataProto{
		Id:           fmtVectorID(v.ID),
		Vector:       v.Vector,
		MetadataJson: metadataJSON,
		Version:      int64(v.Version),
		CreatedAt:    v.CreatedAt,
		UpdatedAt:    v.UpdatedAt,
	}, nil
}

// protoToSDKVectorData converts a proto VectorDataProto to a transport
// VectorData. Metadata is deserialized from JSON.
func protoToSDKVectorData(v *pb.VectorDataProto) (*transport.VectorData, error) {
	if v == nil {
		return nil, nil
	}
	metadata, err := unmarshalInterfaceMapJSON(v.GetMetadataJson())
	if err != nil {
		return nil, err
	}
	id, err := parseVecID(v.GetId())
	if err != nil {
		return nil, err
	}
	return &transport.VectorData{
		ID:        id,
		Vector:    v.GetVector(),
		Metadata:  metadata,
		Version:   uint64(v.GetVersion()),
		CreatedAt: v.GetCreatedAt(),
		UpdatedAt: v.GetUpdatedAt(),
	}, nil
}

// protoToSDKSearchResults converts a slice of proto
// VectorSearchResultProto to transport VectorSearchResult pointers.
func protoToSDKSearchResults(results []*pb.VectorSearchResultProto) ([]*transport.VectorSearchResult, error) {
	out := make([]*transport.VectorSearchResult, len(results))
	for i, r := range results {
		metadata, err := unmarshalInterfaceMapJSON(r.GetMetadataJson())
		if err != nil {
			return nil, err
		}
		id, err := parseVecID(r.GetId())
		if err != nil {
			return nil, err
		}
		out[i] = &transport.VectorSearchResult{
			ID:       id,
			Score:    float32(r.GetScore()),
			Vector:   r.GetVector(),
			Metadata: metadata,
		}
	}
	return out, nil
}

// marshalStringMapJSON serializes a map[string]string to a JSON string.
// Returns an empty string for nil or empty maps.
func marshalStringMapJSON(m map[string]string) (string, error) {
	if len(m) == 0 {
		return "", nil
	}
	data, err := json.Marshal(m)
	if err != nil {
		return "", &metadataJSONMarshalError{Err: err}
	}
	return string(data), nil
}

// marshalInterfaceMapJSON serializes a map[string]interface{} to a
// JSON string. Returns an empty string for nil or empty maps.
func marshalInterfaceMapJSON(m map[string]interface{}) (string, error) {
	if len(m) == 0 {
		return "", nil
	}
	data, err := json.Marshal(m)
	if err != nil {
		return "", &metadataJSONMarshalError{Err: err}
	}
	return string(data), nil
}

// unmarshalInterfaceMapJSON deserializes a JSON string into a
// map[string]interface{}. Returns nil for empty strings.
func unmarshalInterfaceMapJSON(s string) (map[string]interface{}, error) {
	if s == "" {
		return nil, nil
	}
	var m map[string]interface{}
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		return nil, &metadataJSONUnmarshalError{Err: err}
	}
	return m, nil
}

// ---------------------------------------------------------------------------
// Typed errors
// ---------------------------------------------------------------------------

// vectorIDParseError is returned when a vector ID string cannot be
// parsed as a uint64.
type vectorIDParseError struct {
	ID  string
	Err error
}

// Error returns a human-readable description.
func (e *vectorIDParseError) Error() string {
	return "grpc transport: failed to parse vector ID " + e.ID + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *vectorIDParseError) Unwrap() error {
	return e.Err
}

// metadataJSONMarshalError is returned when JSON marshaling of metadata
// fails.
type metadataJSONMarshalError struct {
	Err error
}

// Error returns a human-readable description.
func (e *metadataJSONMarshalError) Error() string {
	return "grpc transport: failed to marshal metadata JSON: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *metadataJSONMarshalError) Unwrap() error {
	return e.Err
}

// metadataJSONUnmarshalError is returned when JSON unmarshaling of
// metadata fails.
type metadataJSONUnmarshalError struct {
	Err error
}

// Error returns a human-readable description.
func (e *metadataJSONUnmarshalError) Error() string {
	return "grpc transport: failed to unmarshal metadata JSON: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *metadataJSONUnmarshalError) Unwrap() error {
	return e.Err
}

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

package rest

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// Vector success paths
// ===========================================================================

func TestRESTVector_AllMethods_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)

	// Wildcard catch-all returning valid JSON for any vector endpoint.
	rs.handle(func(r *http.Request) bool { return true }, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{"success": true, "namespace": "ns", "id": 1, "distance_metric": "L2", "results": []interface{}{}})
	})

	ctx := context.Background()

	if _, err := rt.CreateNamespace(ctx, &transport.CreateNamespaceRequest{Namespace: "ns"}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if _, err := rt.DeleteNamespace(ctx, &transport.DeleteNamespaceRequest{Namespace: "ns"}); err != nil {
		t.Fatalf("DeleteNamespace: %v", err)
	}
	if _, err := rt.ListNamespaces(ctx, &transport.ListNamespacesRequest{ShardID: 1}); err != nil {
		t.Fatalf("ListNamespaces: %v", err)
	}
	if _, err := rt.GetNamespaceInfo(ctx, &transport.GetNamespaceInfoRequest{Namespace: "ns", ShardID: 1}); err != nil {
		t.Fatalf("GetNamespaceInfo: %v", err)
	}
	if _, err := rt.UpsertVector(ctx, &transport.UpsertVectorRequest{Namespace: "ns", ID: 1, Vector: []float32{0.1}}); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}
	if _, err := rt.GetVector(ctx, &transport.GetVectorRequest{Namespace: "ns", ID: 1, IncludeVector: true, IncludeMetadata: true, ShardID: 1, Consistency: 1}); err != nil {
		t.Fatalf("GetVector: %v", err)
	}
	if _, err := rt.DeleteVector(ctx, &transport.DeleteVectorRequest{Namespace: "ns", ID: 1}); err != nil {
		t.Fatalf("DeleteVector: %v", err)
	}
	if _, err := rt.BatchUpsert(ctx, &transport.BatchUpsertRequest{Namespace: "ns"}); err != nil {
		t.Fatalf("BatchUpsert: %v", err)
	}
	if _, err := rt.BatchDeleteVectors(ctx, &transport.BatchDeleteVectorsRequest{Namespace: "ns", IDs: []uint64{1}}); err != nil {
		t.Fatalf("BatchDeleteVectors: %v", err)
	}
	if _, err := rt.ListVectors(ctx, &transport.ListVectorsRequest{Namespace: "ns", Limit: 10, Cursor: "c", IncludeVectors: true, IncludeMetadata: true, ShardID: 1, Consistency: 1}); err != nil {
		t.Fatalf("ListVectors: %v", err)
	}
	if _, err := rt.UpdateMetadata(ctx, &transport.UpdateVectorMetadataRequest{Namespace: "ns", ID: 1}); err != nil {
		t.Fatalf("UpdateMetadata: %v", err)
	}
	if _, err := rt.SearchSimilar(ctx, &transport.SearchSimilarRequest{Namespace: "ns", K: 5}); err != nil {
		t.Fatalf("SearchSimilar: %v", err)
	}
	if _, err := rt.SearchByMetadata(ctx, &transport.SearchByMetadataRequest{Namespace: "ns"}); err != nil {
		t.Fatalf("SearchByMetadata: %v", err)
	}
	if _, err := rt.HybridSearch(ctx, &transport.HybridSearchRequest{Namespace: "ns"}); err != nil {
		t.Fatalf("HybridSearch: %v", err)
	}
	if _, err := rt.SearchByID(ctx, &transport.SearchByIDRequest{Namespace: "ns", ID: 1, K: 5}); err != nil {
		t.Fatalf("SearchByID: %v", err)
	}
	if _, err := rt.RebuildIndex(ctx, &transport.RebuildIndexRequest{Namespace: "ns"}); err != nil {
		t.Fatalf("RebuildIndex: %v", err)
	}
	if _, err := rt.GetRebuildProgress(ctx, &transport.GetRebuildProgressRequest{Namespace: "ns", JobID: "j1"}); err != nil {
		t.Fatalf("GetRebuildProgress: %v", err)
	}
	if _, err := rt.GetIndexStats(ctx, &transport.GetIndexStatsRequest{Namespace: "ns", ShardID: 1}); err != nil {
		t.Fatalf("GetIndexStats: %v", err)
	}
	if _, err := rt.CompactNamespace(ctx, &transport.CompactNamespaceRequest{Namespace: "ns"}); err != nil {
		t.Fatalf("CompactNamespace: %v", err)
	}
	if _, err := rt.GetCompactionProgress(ctx, &transport.GetCompactionProgressRequest{Namespace: "ns", OperationID: "op1"}); err != nil {
		t.Fatalf("GetCompactionProgress: %v", err)
	}
}

// TestRESTVector_ReportsSDKIndexTypes proves the REST transport reports the
// server's canonical index-type name as the SDK constant, the value the
// protobuf transports return for the same namespace.
func TestRESTVector_ReportsSDKIndexTypes(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(func(r *http.Request) bool { return true }, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{
			"namespace":       "ns",
			"index_type":      "IVF",
			"distance_metric": "L2",
			"namespaces": []interface{}{
				map[string]interface{}{"namespace": "a", "index_type": "FLAT"},
				map[string]interface{}{"namespace": "b", "index_type": "HNSW"},
				map[string]interface{}{"namespace": "c", "index_type": "IVF_PQ"},
			},
		})
	})
	ctx := context.Background()

	info, err := rt.GetNamespaceInfo(ctx, &transport.GetNamespaceInfoRequest{Namespace: "ns"})
	if err != nil {
		t.Fatalf("GetNamespaceInfo: %v", err)
	}
	if info.IndexType != transport.IndexIVFFlat {
		t.Errorf("GetNamespaceInfo index type: %q, want %q", info.IndexType, transport.IndexIVFFlat)
	}
	stats, err := rt.GetIndexStats(ctx, &transport.GetIndexStatsRequest{Namespace: "ns"})
	if err != nil {
		t.Fatalf("GetIndexStats: %v", err)
	}
	if stats.IndexType != transport.IndexIVFFlat {
		t.Errorf("GetIndexStats index type: %q, want %q", stats.IndexType, transport.IndexIVFFlat)
	}
	list, err := rt.ListNamespaces(ctx, &transport.ListNamespacesRequest{})
	if err != nil {
		t.Fatalf("ListNamespaces: %v", err)
	}
	want := []transport.VectorIndexType{transport.IndexFlat, transport.IndexHNSW, transport.IndexIVFPQ}
	if len(list.Namespaces) != len(want) {
		t.Fatalf("namespaces: %d, want %d", len(list.Namespaces), len(want))
	}
	for i, indexType := range want {
		if got := list.Namespaces[i].IndexType; got != indexType {
			t.Errorf("ListNamespaces index type %d: %q, want %q", i, got, indexType)
		}
	}
}

// TestRESTVector_UnknownIndexTypePassesThrough proves a name the SDK does not
// know reaches the caller as the server sent it.
func TestRESTVector_UnknownIndexTypePassesThrough(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(func(r *http.Request) bool { return true }, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{"namespace": "ns", "index_type": "DISKANN", "distance_metric": "L2"})
	})
	info, err := rt.GetNamespaceInfo(context.Background(), &transport.GetNamespaceInfoRequest{Namespace: "ns"})
	if err != nil {
		t.Fatalf("GetNamespaceInfo: %v", err)
	}
	if info.IndexType != "DISKANN" {
		t.Errorf("index type: %q, want DISKANN", info.IndexType)
	}
}

// TestRESTVector_ReportsSDKDistanceMetrics proves a metric the server reports
// in the case it was created with comes back as the SDK constant the
// protobuf transports return.
func TestRESTVector_ReportsSDKDistanceMetrics(t *testing.T) {
	for reported, want := range map[string]transport.DistanceMetric{
		"L2":        transport.DistanceEuclidean,
		"MANHATTAN": transport.DistanceManhattan,
		"manhattan": transport.DistanceManhattan,
		"cosine":    transport.DistanceCosine,
	} {
		rt, rs, _ := newExtTransport(t)
		rs.handle(func(r *http.Request) bool { return true }, func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, map[string]interface{}{"namespace": "ns", "distance_metric": reported})
		})
		info, err := rt.GetNamespaceInfo(context.Background(), &transport.GetNamespaceInfoRequest{Namespace: "ns"})
		if err != nil {
			t.Fatalf("GetNamespaceInfo with %q: %v", reported, err)
		}
		if info.DistanceMetric != want {
			t.Errorf("GetNamespaceInfo with %q: metric %q, want %q", reported, info.DistanceMetric, want)
		}
	}
}

// TestRESTVector_UnknownDistanceMetricRefused proves a metric the SDK does
// not know is refused with the typed error, never read as cosine.
func TestRESTVector_UnknownDistanceMetricRefused(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(func(r *http.Request) bool { return true }, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{"namespace": "ns", "distance_metric": "CHEBYSHEV"})
	})
	info, err := rt.GetNamespaceInfo(context.Background(), &transport.GetNamespaceInfoRequest{Namespace: "ns"})
	var unknown *transport.UnknownDistanceMetricError
	if !errors.As(err, &unknown) || unknown.Metric != "CHEBYSHEV" {
		t.Fatalf("GetNamespaceInfo = %+v, %v; want *UnknownDistanceMetricError{CHEBYSHEV}", info, err)
	}
}

// ===========================================================================
// MVCC success paths
// ===========================================================================

func TestRESTMVCC_PutWithLease_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodPut, "/kv/"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{"kv": map[string]interface{}{"key": "aw==", "value": "dg==", "mod_revision": 1}})
	})
	if _, err := rt.PutWithLease(context.Background(), "k", []byte("v"), 1); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
}

func TestRESTMVCC_Range_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/kv/range"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{"kvs": []interface{}{map[string]interface{}{"key": "YQ==", "value": "dg=="}}, "count": 1})
	})
	if _, err := rt.Range(context.Background(), []byte("a"), []byte("z"), transport.RangeOptions{Limit: 10}); err != nil {
		t.Fatalf("Range: %v", err)
	}
}

func TestRESTMVCC_RestoreToRevision_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/kv/restore"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{
			"revision": 5,
			"changes": []interface{}{
				map[string]interface{}{"key": "YQ==", "action": "revert", "from_revision": 9, "to_revision": 5, "value_bytes": 3},
			},
			"applied": 1,
		})
	})
	result, err := rt.RestoreToRevision(context.Background(), &transport.RestoreRevisionRequest{
		Revision: 5,
		Prefix:   []byte("prefix"),
	})
	if err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}
	if result.Revision != 5 || result.Applied != 1 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(result.Changes) != 1 || string(result.Changes[0].Key) != "a" {
		t.Fatalf("unexpected changes: %+v", result.Changes)
	}
}

// TestRESTMVCC_RestoreToRevision_BinaryRoundTrip proves an arbitrary
// byte-valued prefix, key, and response key round-trip byte-for-byte
// through the base64 (RFC 4648) JSON encoding the REST wire uses for []byte
// fields.
func TestRESTMVCC_RestoreToRevision_BinaryRoundTrip(t *testing.T) {
	binaryPrefix := []byte{0x00, 0xff, 0xfe, 'p'}
	binaryRespKey := []byte{0x00, 0xff, 0xfe, 'k'}

	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/kv/restore"), func(w http.ResponseWriter, r *http.Request) {
		var req mvccRestoreWireRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if !bytes.Equal(req.Prefix, binaryPrefix) {
			t.Fatalf("server received prefix %v, want %v (binary corruption)", req.Prefix, binaryPrefix)
		}
		writeJSON(w, mvccRestoreWireResponse{
			Revision: 5,
			Changes: []*mvccRestoreKeyChangeWireResponse{
				{Key: binaryRespKey, Action: transport.RestoreActionRevert, ToRevision: 5},
			},
			Applied: 1,
		})
	})

	result, err := rt.RestoreToRevision(context.Background(), &transport.RestoreRevisionRequest{
		Revision: 5,
		Prefix:   binaryPrefix,
	})
	if err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}
	if len(result.Changes) != 1 || !bytes.Equal(result.Changes[0].Key, binaryRespKey) {
		t.Fatalf("expected round-tripped binary response key %v, got %+v", binaryRespKey, result.Changes)
	}
}

func TestRESTMVCC_RestoreToRevision_NilRequest(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	if _, err := rt.RestoreToRevision(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil request")
	}
}

// TestRESTMVCC_RestoreToRevision_GuardErrorStatus proves the client surfaces
// the server's HTTP status through transport.RequestError.StatusCode.
func TestRESTMVCC_RestoreToRevision_GuardErrorStatus(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/kv/restore"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotImplemented)
		writeJSON(w, map[string]string{"error": "requires raft.sm_type: mvcc"})
	})

	_, err := rt.RestoreToRevision(context.Background(), &transport.RestoreRevisionRequest{
		Revision: 5, Prefix: []byte("k"),
	})
	if err == nil {
		t.Fatal("expected an error")
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected *transport.RequestError, got %T: %v", err, err)
	}
	if reqErr.StatusCode != http.StatusNotImplemented {
		t.Fatalf("StatusCode = %d, want %d", reqErr.StatusCode, http.StatusNotImplemented)
	}
}

// TestMovePrefix_RoundTrip proves the move's binary src, dst, op and
// compare bytes reach the server as base64 (RFC 4648) and the server's
// revision comes back.
func TestMovePrefix_RoundTrip(t *testing.T) {
	src := []byte{0x00, 's', 0xff}
	dst := []byte{0x00, 'd', 0xff}
	val := []byte{0x00, 0x80, 0xff}

	rt, rs, _ := newExtTransport(t)
	var raw map[string]json.RawMessage
	var got movePrefixWireRequest
	rs.handle(exactPath(http.MethodPost, "/kv/move-prefix"), func(w http.ResponseWriter, r *http.Request) {
		var body bytes.Buffer
		if _, err := body.ReadFrom(r.Body); err != nil {
			t.Errorf("read body: %v", err)
		}
		if err := json.Unmarshal(body.Bytes(), &raw); err != nil {
			t.Errorf("decode raw: %v", err)
		}
		if err := json.Unmarshal(body.Bytes(), &got); err != nil {
			t.Errorf("decode request: %v", err)
		}
		writeJSON(w, movePrefixWireResponse{Revision: 42})
	})

	rev, err := rt.MovePrefix(context.Background(), &transport.MovePrefixRequest{
		Src: src, Dst: dst, ExpectedKeys: 2,
		Ops:      []transport.Op{{Type: transport.OpPut, Key: dst, Value: val}},
		Compares: []transport.Compare{{Key: src, Target: transport.CompareModRevision, Result: transport.CompareEqual, ModRevision: 7}},
	})
	if err != nil {
		t.Fatalf("MovePrefix: %v", err)
	}
	if rev != 42 {
		t.Fatalf("revision = %d, want 42", rev)
	}
	if string(raw["src"]) != `"`+base64.StdEncoding.EncodeToString(src)+`"` || string(raw["dst"]) != `"`+base64.StdEncoding.EncodeToString(dst)+`"` {
		t.Fatalf("body src=%s dst=%s, want base64", raw["src"], raw["dst"])
	}
	if !bytes.Equal(got.Src, src) || !bytes.Equal(got.Dst, dst) || got.ExpectedKeys != 2 {
		t.Fatalf("server saw %+v", got)
	}
	if len(got.Ops) != 1 || !bytes.Equal(got.Ops[0].Key, dst) || !bytes.Equal(got.Ops[0].Value, val) {
		t.Fatalf("server ops = %+v", got.Ops)
	}
	if len(got.Compares) != 1 || !bytes.Equal(got.Compares[0].Key, src) || got.Compares[0].ModRevision != 7 {
		t.Fatalf("server compares = %+v", got.Compares)
	}
}

func TestMovePrefix_CountMismatchIsAConflict(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/kv/move-prefix"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		writeJSON(w, map[string]string{"error": "live count 3, expected 2"})
	})

	_, err := rt.MovePrefix(context.Background(), &transport.MovePrefixRequest{Src: []byte("a/"), Dst: []byte("b/"), ExpectedKeys: 2})
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusConflict {
		t.Fatalf("err = %v (%T), want a RequestError with 409", err, err)
	}
}

func TestMovePrefix_NilRequest(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_, err := rt.MovePrefix(context.Background(), nil)
	var nilErr *transport.NilRequestError
	if !errors.As(err, &nilErr) {
		t.Fatalf("err = %v, want a NilRequestError", err)
	}
}

// ===========================================================================
// Transaction success path
// ===========================================================================

func TestRESTTransaction_Execute_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/tx"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{"succeeded": true, "revision": 1, "responses": []interface{}{}})
	})
	resp, err := rt.ExecuteTransaction(context.Background(), &transport.TransactionRequest{
		Compares: []transport.Compare{
			{Key: []byte("k1"), Target: transport.CompareValue, Result: transport.CompareEqual, Value: []byte("v")},
			{Key: []byte("k2"), Target: transport.CompareVersion, Result: transport.CompareGreater, Version: 1},
			{Key: []byte("k3"), Target: transport.CompareCreateRevision, Result: transport.CompareLess, CreateRevision: 5},
			{Key: []byte("k4"), Target: transport.CompareModRevision, Result: transport.CompareNotEqual, ModRevision: 7},
		},
		SuccessOps: []transport.Op{
			{Type: transport.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: 1},
			{Type: transport.OpGet, Key: []byte("k")},
			{Type: transport.OpDelete, Key: []byte("k")},
			{Type: transport.OpRange, Key: []byte("a"), RangeEnd: []byte("z")},
		},
		FailureOps: []transport.Op{
			{Type: transport.OpGet, Key: []byte("x")},
		},
	})
	if err != nil {
		t.Fatalf("ExecuteTransaction: %v", err)
	}
	if !resp.Succeeded {
		t.Fatal("expected success")
	}
}

// ===========================================================================
// Tenant success paths
// ===========================================================================

func TestRESTTenant_AllMethods_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(func(r *http.Request) bool { return true }, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{
			"tenant":  map[string]interface{}{"id": "t1", "name": "test"},
			"tenants": []interface{}{map[string]interface{}{"id": "t1", "name": "test"}},
			"total":   1,
		})
	})
	ctx := context.Background()
	if _, err := rt.CreateTenant(ctx, &transport.CreateTenantRequest{Name: "test"}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := rt.GetTenant(ctx, "t1"); err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if _, err := rt.ListTenants(ctx, nil); err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if _, err := rt.UpdateTenant(ctx, &transport.UpdateTenantRequest{TenantID: "t1"}); err != nil {
		t.Fatalf("UpdateTenant: %v", err)
	}
	if _, err := rt.UpdateTenantQuotas(ctx, &transport.UpdateTenantQuotasRequest{TenantID: "t1"}); err != nil {
		t.Fatalf("UpdateTenantQuotas: %v", err)
	}
}

func TestRESTTenant_DeleteTenant_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodDelete, "/v1/tenants/"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	if err := rt.DeleteTenant(context.Background(), "t1"); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}
}

// TestRESTTenant_UpdateTenantEntitlements_NilRequest refuses a nil request
// with a typed error before any HTTP round trip.
func TestRESTTenant_UpdateTenantEntitlements_NilRequest(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	reached := false
	rs.handle(pathPrefix(http.MethodPut, "/v1/tenants/"), func(w http.ResponseWriter, _ *http.Request) {
		reached = true
		w.WriteHeader(http.StatusOK)
	})

	_, err := rt.UpdateTenantEntitlements(context.Background(), nil)
	var nre *transport.NilRequestError
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "UpdateTenantEntitlements" || !errors.As(err, &nre) {
		t.Fatalf("UpdateTenantEntitlements(nil) = %T %v, want RequestError wrapping NilRequestError", err, err)
	}
	if reached {
		t.Fatal("a nil request reached the server")
	}
}

// ===========================================================================
// UserAuthFactor success paths
// ===========================================================================

func TestRESTUserAuthFactor_AllMethods_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(func(r *http.Request) bool { return true }, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{"factor_id": "f1", "factors": []interface{}{}, "ok": true})
	})
	ctx := context.Background()
	if _, err := rt.AddAuthFactor(ctx, &transport.AuthFactorAddRequest{UserID: 1, Type: "mtls", Credential: []byte("c")}); err != nil {
		t.Fatalf("AddAuthFactor: %v", err)
	}
	if _, err := rt.ListAuthFactors(ctx, &transport.AuthFactorListRequest{UserID: 1}); err != nil {
		t.Fatalf("ListAuthFactors: %v", err)
	}
	if _, err := rt.GetAuthFactor(ctx, &transport.AuthFactorGetRequest{FactorID: "f1"}); err != nil {
		t.Fatalf("GetAuthFactor: %v", err)
	}
	if _, err := rt.RemoveAuthFactor(ctx, &transport.AuthFactorRemoveRequest{FactorID: "f1"}); err != nil {
		t.Fatalf("RemoveAuthFactor: %v", err)
	}
	if _, err := rt.RotateAuthFactor(ctx, &transport.AuthFactorRotateRequest{OldFactorID: "f1"}); err != nil {
		t.Fatalf("RotateAuthFactor: %v", err)
	}
	if _, err := rt.RelabelAuthFactor(ctx, &transport.AuthFactorRelabelRequest{FactorID: "f1", Label: "L"}); err != nil {
		t.Fatalf("RelabelAuthFactor: %v", err)
	}
	if _, err := rt.LoginAuthFactor(ctx, &transport.AuthFactorLoginRequest{Type: "mtls", LookupKey: []byte("k")}); err != nil {
		t.Fatalf("LoginAuthFactor: %v", err)
	}
}

// ===========================================================================
// Watch (REST) - basic Watch/WatchPrefix nil tests, since SSE is hard to mock
// ===========================================================================

func TestRESTWatch_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.Watch(context.Background(), "k", transport.WatchOptions{})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTWatchPrefix_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.WatchPrefix(context.Background(), "p", transport.WatchOptions{})
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestVectorOperations_ReportIndexType proves create, each search and rebuild
// report the namespace's index type by its SDK name.
func TestVectorOperations_ReportIndexType(t *testing.T) {
	tr, rs, _ := newExtTransport(t)
	rs.handle(func(*http.Request) bool { return true }, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{"index_type": "IVF_PQ"})
	})
	ctx := context.Background()
	query := []float32{1, 2, 3}
	for operation, call := range map[string]func() (string, error){
		"CreateNamespace": func() (string, error) {
			resp, err := tr.CreateNamespace(ctx, &transport.CreateNamespaceRequest{Namespace: "ns", Dimension: 3, DistanceMetric: transport.DistanceCosine, IndexType: transport.IndexIVFPQ})
			if err != nil {
				return "", err
			}
			return resp.IndexType, nil
		},
		"SearchSimilar": func() (string, error) {
			resp, err := tr.SearchSimilar(ctx, &transport.SearchSimilarRequest{Namespace: "ns", QueryVector: query, K: 1})
			if err != nil {
				return "", err
			}
			return resp.IndexType, nil
		},
		"HybridSearch": func() (string, error) {
			resp, err := tr.HybridSearch(ctx, &transport.HybridSearchRequest{Namespace: "ns", QueryVector: query, K: 1})
			if err != nil {
				return "", err
			}
			return resp.IndexType, nil
		},
		"SearchByID": func() (string, error) {
			resp, err := tr.SearchByID(ctx, &transport.SearchByIDRequest{Namespace: "ns", ID: 1, K: 1})
			if err != nil {
				return "", err
			}
			return resp.IndexType, nil
		},
		"RebuildIndex": func() (string, error) {
			resp, err := tr.RebuildIndex(ctx, &transport.RebuildIndexRequest{Namespace: "ns"})
			if err != nil {
				return "", err
			}
			return resp.IndexType, nil
		},
	} {
		if got, err := call(); err != nil || got != transport.IndexIVFPQ {
			t.Errorf("%s reports index type %q, error %v; want %q", operation, got, err, transport.IndexIVFPQ)
		}
	}
}

// TestRebuildIndex_UnreadIndexConfigRefused proves a rebuild with index
// parameters is not reported as done by a server that does not read them.
func TestRebuildIndex_UnreadIndexConfigRefused(t *testing.T) {
	tr, rs, _ := newExtTransport(t)
	rs.handle(func(*http.Request) bool { return true }, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]interface{}{"status": "completed", "success": true})
	})
	_, err := tr.RebuildIndex(context.Background(), &transport.RebuildIndexRequest{Namespace: "ns", IndexConfig: map[string]string{"num_bits": "9"}})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Errorf("RebuildIndex = %v, want *transport.CapabilityUnsupportedError", err)
	}
}

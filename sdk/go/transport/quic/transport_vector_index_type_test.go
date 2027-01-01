// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package quic

import (
	"context"
	"errors"
	"strings"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// createdIndexType creates a namespace of index type name and returns the
// index type sent, whether anything was sent, and the call's error.
func createdIndexType(t *testing.T, name string) (pb.VectorIndexType, bool, error) {
	t.Helper()
	frames := newRecordingFrames()
	frames.answers["admin.Capabilities"] = mustMarshalPB(t, &pb.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes", "vector-ivf-pq"}})
	tr := NewFrameTransport("", frames.send)
	_, err := tr.CreateNamespace(context.Background(), &transport.CreateNamespaceRequest{Namespace: "ns", Dimension: 3, IndexType: name})
	payload, sent := frames.sent["vector.CreateNamespace"]
	var req pb.VectorCreateNamespaceRequest
	mustUnmarshalPB(t, payload, &req)
	return req.GetIndexType(), sent, err
}

// TestCreateNamespace_IndexTypeSent proves an index type name in any case is
// sent as its own wire value, and an unset one as the wire default.
func TestCreateNamespace_IndexTypeSent(t *testing.T) {
	for name, want := range map[string]pb.VectorIndexType{
		"":                     pb.VectorIndexType_INDEX_HNSW,
		transport.IndexHNSW:    pb.VectorIndexType_INDEX_HNSW,
		transport.IndexFlat:    pb.VectorIndexType_INDEX_FLAT,
		transport.IndexIVFFlat: pb.VectorIndexType_INDEX_IVF_FLAT,
		transport.IndexIVFPQ:   pb.VectorIndexType_INDEX_IVF_PQ,
		"FLAT":                 pb.VectorIndexType_INDEX_FLAT,
		"IVF":                  pb.VectorIndexType_INDEX_IVF_FLAT,
		"Ivf_Flat":             pb.VectorIndexType_INDEX_IVF_FLAT,
	} {
		got, sent, err := createdIndexType(t, name)
		if err != nil || !sent {
			t.Fatalf("CreateNamespace(%q): sent = %v, err = %v", name, sent, err)
		}
		if got != want {
			t.Errorf("CreateNamespace(%q) sent %v, want %v", name, got, want)
		}
	}
}

// TestCreateNamespace_UnknownIndexTypeRefused proves a name with no wire
// value is refused before the wire rather than sent as HNSW.
func TestCreateNamespace_UnknownIndexTypeRefused(t *testing.T) {
	_, sent, err := createdIndexType(t, "bogus")
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "CreateNamespace" {
		t.Fatalf("CreateNamespace(bogus) error = %v, want *transport.RequestError", err)
	}
	if want := `unknown vector index type "bogus"`; !strings.Contains(err.Error(), want) {
		t.Errorf("error = %q, want it to contain %q", err, want)
	}
	if sent {
		t.Error("the unknown index type reached the client")
	}
}

// TestCreateNamespace_IVFPQNeedsAServerThatListsIt proves ivf_pq is not sent
// to a server that predates it, which would create the namespace with HNSW,
// while another index type is.
func TestCreateNamespace_IVFPQNeedsAServerThatListsIt(t *testing.T) {
	frames := newRecordingFrames()
	frames.answers["admin.Capabilities"] = mustMarshalPB(t, &pb.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes"}})
	tr := NewFrameTransport("", frames.send)
	_, err := tr.CreateNamespace(context.Background(), &transport.CreateNamespaceRequest{Namespace: "ns", Dimension: 8, IndexType: "IVF_PQ"})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || !strings.Contains(err.Error(), "vector-ivf-pq") {
		t.Errorf("CreateNamespace(ivf_pq) = %v, want *transport.CapabilityUnsupportedError naming vector-ivf-pq", err)
	}
	if _, sent := frames.sent["vector.CreateNamespace"]; sent {
		t.Error("the create reached the server")
	}
	_, err = tr.CreateNamespace(context.Background(), &transport.CreateNamespaceRequest{Namespace: "ns", Dimension: 8, IndexType: transport.IndexFlat})
	if _, sent := frames.sent["vector.CreateNamespace"]; err != nil || !sent {
		t.Errorf("CreateNamespace(flat) = %v, sent %t; want it sent", err, sent)
	}
}

// TestRebuildIndex_UnreadIndexConfigRefused proves a rebuild with index
// parameters is not reported as done by a server that does not read them.
func TestRebuildIndex_UnreadIndexConfigRefused(t *testing.T) {
	tr := NewFrameTransport("", newRecordingFrames().send)
	_, err := tr.RebuildIndex(context.Background(), &transport.RebuildIndexRequest{Namespace: "ns", IndexConfig: map[string]string{"num_bits": "9"}})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Errorf("RebuildIndex = %v, want *transport.CapabilityUnsupportedError", err)
	}
}

// TestRebuildIndex_IndexConfigSent proves a rebuild sends its index
// parameters, and none when the request has none.
func TestRebuildIndex_IndexConfigSent(t *testing.T) {
	for want, config := range map[string]map[string]string{"": nil, `{"num_bits":"9"}`: {"num_bits": "9"}} {
		frames := newRecordingFrames()
		frames.answers["vector.RebuildIndex"] = mustMarshalPB(t, &pb.VectorRebuildIndexResponse{IndexType: pb.VectorIndexType_INDEX_IVF_PQ.Enum()})
		tr := NewFrameTransport("", frames.send)
		if _, err := tr.RebuildIndex(context.Background(), &transport.RebuildIndexRequest{Namespace: "ns", IndexConfig: config}); err != nil {
			t.Fatalf("RebuildIndex: %v", err)
		}
		var req pb.VectorRebuildIndexRequest
		mustUnmarshalPB(t, frames.sent["vector.RebuildIndex"], &req)
		if got := req.GetIndexParamsJson(); got != want {
			t.Errorf("RebuildIndex sent index parameters %q, want %q", got, want)
		}
	}
}

// TestVectorOperations_ReportIndexType proves create, each search and rebuild
// report the namespace's index type by its SDK name.
func TestVectorOperations_ReportIndexType(t *testing.T) {
	frames := newRecordingFrames()
	frames.answers["admin.Capabilities"] = mustMarshalPB(t, &pb.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes", "vector-ivf-pq"}})
	indexType := pb.VectorIndexType_INDEX_IVF_PQ.Enum()
	frames.answers["vector.CreateNamespace"] = mustMarshalPB(t, &pb.VectorCreateNamespaceResponse{IndexType: indexType})
	frames.answers["vector.SearchSimilar"] = mustMarshalPB(t, &pb.VectorSearchSimilarResponse{IndexType: indexType})
	frames.answers["vector.SearchByID"] = mustMarshalPB(t, &pb.VectorSearchSimilarResponse{IndexType: indexType})
	frames.answers["vector.HybridSearch"] = mustMarshalPB(t, &pb.VectorHybridSearchResponse{IndexType: indexType})
	frames.answers["vector.RebuildIndex"] = mustMarshalPB(t, &pb.VectorRebuildIndexResponse{IndexType: indexType})
	tr := NewFrameTransport("", frames.send)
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

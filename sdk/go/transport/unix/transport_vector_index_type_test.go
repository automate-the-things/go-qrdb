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

package unix

import (
	"context"
	"errors"
	"strings"
	"testing"

	googlegrpc "google.golang.org/grpc"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// namespaceRecorder is a client that records the last namespace create and index rebuild.
type namespaceRecorder struct {
	pb.QRDBServiceClient
	last    *pb.VectorCreateNamespaceRequest
	rebuild *pb.VectorRebuildIndexRequest
	// older is a server that predates ivf_pq: its capability report does not
	// list the feature and its answers name no index type.
	older bool
}

func (c *namespaceRecorder) Capabilities(context.Context, *pb.CapabilitiesRequest, ...googlegrpc.CallOption) (*pb.CapabilitiesResponse, error) {
	if c.older {
		return &pb.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes"}}, nil
	}
	return &pb.CapabilitiesResponse{ActiveFeatures: []string{"guarded-writes", "vector-ivf-pq"}}, nil
}

func (c *namespaceRecorder) VectorCreateNamespace(_ context.Context, in *pb.VectorCreateNamespaceRequest, _ ...googlegrpc.CallOption) (*pb.VectorCreateNamespaceResponse, error) {
	c.last = in
	return &pb.VectorCreateNamespaceResponse{IndexType: pb.VectorIndexType_INDEX_IVF_PQ.Enum()}, nil
}

func (c *namespaceRecorder) VectorRebuildIndex(_ context.Context, in *pb.VectorRebuildIndexRequest, _ ...googlegrpc.CallOption) (*pb.VectorRebuildIndexResponse, error) {
	c.rebuild = in
	if c.older {
		return &pb.VectorRebuildIndexResponse{Started: true}, nil
	}
	return &pb.VectorRebuildIndexResponse{Started: true, IndexType: pb.VectorIndexType_INDEX_IVF_PQ.Enum()}, nil
}

func (c *namespaceRecorder) VectorSearchSimilar(context.Context, *pb.VectorSearchSimilarRequest, ...googlegrpc.CallOption) (*pb.VectorSearchSimilarResponse, error) {
	return &pb.VectorSearchSimilarResponse{IndexType: pb.VectorIndexType_INDEX_IVF_PQ.Enum()}, nil
}

func (c *namespaceRecorder) VectorSearchByID(context.Context, *pb.VectorSearchByIDRequest, ...googlegrpc.CallOption) (*pb.VectorSearchSimilarResponse, error) {
	return &pb.VectorSearchSimilarResponse{IndexType: pb.VectorIndexType_INDEX_IVF_PQ.Enum()}, nil
}

func (c *namespaceRecorder) VectorHybridSearch(context.Context, *pb.VectorHybridSearchRequest, ...googlegrpc.CallOption) (*pb.VectorHybridSearchResponse, error) {
	return &pb.VectorHybridSearchResponse{IndexType: pb.VectorIndexType_INDEX_IVF_PQ.Enum()}, nil
}

// createdIndexType creates a namespace of index type name and returns the
// index type sent, whether anything was sent, and the call's error.
func createdIndexType(t *testing.T, name string) (pb.VectorIndexType, bool, error) {
	t.Helper()
	client := &namespaceRecorder{}
	tr := &Transport{config: &transport.Config{}, client: client}
	_, err := tr.CreateNamespace(context.Background(), &transport.CreateNamespaceRequest{Namespace: "ns", Dimension: 3, IndexType: name})
	return client.last.GetIndexType(), client.last != nil, err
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
	client := &namespaceRecorder{older: true}
	tr := &Transport{config: &transport.Config{}, client: client}
	_, err := tr.CreateNamespace(context.Background(), &transport.CreateNamespaceRequest{Namespace: "ns", Dimension: 8, IndexType: "IVF_PQ"})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || !strings.Contains(err.Error(), "vector-ivf-pq") {
		t.Errorf("CreateNamespace(ivf_pq) = %v, want *transport.CapabilityUnsupportedError naming vector-ivf-pq", err)
	}
	if client.last != nil {
		t.Errorf("the create reached the server: %v", client.last)
	}
	if _, err := tr.CreateNamespace(context.Background(), &transport.CreateNamespaceRequest{Namespace: "ns", Dimension: 8, IndexType: transport.IndexFlat}); err != nil || client.last == nil {
		t.Errorf("CreateNamespace(flat) = %v, sent %t; want it sent", err, client.last != nil)
	}
}

// TestRebuildIndex_UnreadIndexConfigRefused proves a rebuild with index
// parameters is not reported as done by a server that does not read them.
func TestRebuildIndex_UnreadIndexConfigRefused(t *testing.T) {
	tr := &Transport{config: &transport.Config{}, client: &namespaceRecorder{older: true}}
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
		client := &namespaceRecorder{}
		tr := &Transport{config: &transport.Config{}, client: client}
		if _, err := tr.RebuildIndex(context.Background(), &transport.RebuildIndexRequest{Namespace: "ns", IndexConfig: config}); err != nil {
			t.Fatalf("RebuildIndex: %v", err)
		}
		if got := client.rebuild.GetIndexParamsJson(); got != want {
			t.Errorf("RebuildIndex sent index parameters %q, want %q", got, want)
		}
	}
}

// TestVectorOperations_ReportIndexType proves create, each search and rebuild
// report the namespace's index type by its SDK name.
func TestVectorOperations_ReportIndexType(t *testing.T) {
	tr := &Transport{config: &transport.Config{}, client: &namespaceRecorder{}}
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

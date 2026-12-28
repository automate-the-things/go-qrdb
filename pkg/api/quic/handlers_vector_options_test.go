//go:build !integration

package quic

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// vectorOptions are the search options a transport hands to the service.
type vectorOptions struct {
	efSearch int
	minScore *float32
}

// newOptionsServer returns a server whose vector service records the options
// of each search in the returned slice.
func newOptionsServer() (*Server, *[]vectorOptions) {
	asked := &[]vectorOptions{}
	record := func(efSearch int, minScore *float32) {
		*asked = append(*asked, vectorOptions{efSearch, minScore})
	}
	return newVectorServer(&mockVectorService{
		searchSimilarFn: func(_ context.Context, req *service.SearchSimilarRequest) (*service.SearchSimilarResponse, error) {
			record(req.EfSearch, req.MinScore)
			return &service.SearchSimilarResponse{}, nil
		},
		hybridSearchFn: func(_ context.Context, req *service.HybridSearchRequest) (*service.HybridSearchResponse, error) {
			record(req.EfSearch, req.MinScore)
			return &service.HybridSearchResponse{TotalCandidates: 9, TotalFiltered: 4}, nil
		},
		searchByIDFn: func(_ context.Context, req *service.SearchByIDRequest) (*service.SearchByIDResponse, error) {
			record(req.EfSearch, req.MinScore)
			return &service.SearchByIDResponse{}, nil
		},
	}), asked
}

// TestHandleVectorSearch_OptionsReachTheService sends each option on each
// search: the service gets the value sent, and an absent min_score stays apart
// from a bound of 0.
func TestHandleVectorSearch_OptionsReachTheService(t *testing.T) {
	srv, asked := newOptionsServer()
	ctx := context.Background()

	for _, tc := range []struct {
		name     string
		minScore *float64
		efSearch int32
		want     vectorOptions
	}{
		{"absent", nil, 0, vectorOptions{}},
		{"zero", new(0.0), 0, vectorOptions{minScore: new(float32(0))}},
		{"negative and wide", new(-0.5), 300, vectorOptions{efSearch: 300, minScore: new(float32(-0.5))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			*asked = nil
			if _, err := srv.handleVectorSearchSimilar(ctx, mustMarshal(t, &pb.VectorSearchSimilarRequest{
				Namespace: "ns", Vector: []float32{1}, K: 1, EfSearch: tc.efSearch, MinScore: tc.minScore})); err != nil {
				t.Fatalf("handleVectorSearchSimilar: %v", err)
			}
			out, err := srv.handleVectorHybridSearch(ctx, mustMarshal(t, &pb.VectorHybridSearchRequest{
				Namespace: "ns", Vector: []float32{1}, K: 1, EfSearch: tc.efSearch, MinScore: tc.minScore}))
			if err != nil {
				t.Fatalf("handleVectorHybridSearch: %v", err)
			}
			var hybrid pb.VectorHybridSearchResponse
			if err := proto.Unmarshal(out, &hybrid); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if hybrid.GetTotalCandidates() != 9 || hybrid.GetTotalFiltered() != 4 {
				t.Errorf("totals = %d, %d; want 9, 4", hybrid.GetTotalCandidates(), hybrid.GetTotalFiltered())
			}
			if _, err := srv.handleVectorSearchByID(ctx, mustMarshal(t, &pb.VectorSearchByIDRequest{
				Namespace: "ns", Id: "1", K: 1, EfSearch: tc.efSearch, MinScore: tc.minScore})); err != nil {
				t.Fatalf("handleVectorSearchByID: %v", err)
			}
			if want := []vectorOptions{tc.want, tc.want, tc.want}; !reflect.DeepEqual(*asked, want) {
				t.Errorf("the service was asked %+v; want %+v", *asked, want)
			}
		})
	}
}

// TestHandleVectorHybridSearch_RefusesWeights sets each scoring weight, to 0
// as well: the request is refused by name and never reaches the service.
func TestHandleVectorHybridSearch_RefusesWeights(t *testing.T) {
	srv, asked := newOptionsServer()
	for _, weight := range []float64{0, 0.7} {
		for option, req := range map[string]*pb.VectorHybridSearchRequest{
			"vector_weight":   {VectorWeight: &weight},
			"metadata_weight": {MetadataWeight: &weight},
		} {
			req.Namespace, req.Vector, req.K = "ns", []float32{1}, 1
			_, err := srv.handleVectorHybridSearch(context.Background(), mustMarshal(t, req))
			if _, ok := errors.AsType[*service.InvalidVectorError](err); !ok || !strings.Contains(err.Error(), option) {
				t.Errorf("%s %v: got %v; want InvalidVectorError naming it", option, weight, err)
			}
		}
	}
	if len(*asked) != 0 {
		t.Errorf("refused searches reached the service: %+v", *asked)
	}
}

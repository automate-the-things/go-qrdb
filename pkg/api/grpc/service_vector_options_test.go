//go:build !integration

package grpc

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// vectorOptions are the search options a transport hands to the service.
type vectorOptions struct {
	efSearch int
	minScore *float32
}

// optionsVectorService records the options of each search it is asked for.
type optionsVectorService struct {
	mockVectorService
	asked []vectorOptions
}

func (s *optionsVectorService) SearchSimilar(_ context.Context, req *service.SearchSimilarRequest) (*service.SearchSimilarResponse, error) {
	s.asked = append(s.asked, vectorOptions{req.EfSearch, req.MinScore})
	return &service.SearchSimilarResponse{}, nil
}

func (s *optionsVectorService) HybridSearch(_ context.Context, req *service.HybridSearchRequest) (*service.HybridSearchResponse, error) {
	s.asked = append(s.asked, vectorOptions{req.EfSearch, req.MinScore})
	return &service.HybridSearchResponse{TotalCandidates: 9, TotalFiltered: 4}, nil
}

func (s *optionsVectorService) SearchByID(_ context.Context, req *service.SearchByIDRequest) (*service.SearchByIDResponse, error) {
	s.asked = append(s.asked, vectorOptions{req.EfSearch, req.MinScore})
	return &service.SearchByIDResponse{}, nil
}

// TestGRPC_VectorSearchOptions_ReachTheService sends each option on each
// search: the service gets the value sent, and an absent min_score stays apart
// from a bound of 0.
func TestGRPC_VectorSearchOptions_ReachTheService(t *testing.T) {
	svc := &optionsVectorService{}
	client, cleanup := startTestServerFull(t, WithVector(svc))
	defer cleanup()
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
			svc.asked = nil
			if _, err := client.VectorSearchSimilar(ctx, &pb.VectorSearchSimilarRequest{
				Namespace: "ns", Vector: []float32{1}, K: 1, EfSearch: tc.efSearch, MinScore: tc.minScore}); err != nil {
				t.Fatalf("VectorSearchSimilar: %v", err)
			}
			hybrid, err := client.VectorHybridSearch(ctx, &pb.VectorHybridSearchRequest{
				Namespace: "ns", Vector: []float32{1}, K: 1, EfSearch: tc.efSearch, MinScore: tc.minScore})
			if err != nil {
				t.Fatalf("VectorHybridSearch: %v", err)
			}
			if hybrid.GetTotalCandidates() != 9 || hybrid.GetTotalFiltered() != 4 {
				t.Errorf("totals = %d, %d; want 9, 4", hybrid.GetTotalCandidates(), hybrid.GetTotalFiltered())
			}
			if _, err := client.VectorSearchByID(ctx, &pb.VectorSearchByIDRequest{
				Namespace: "ns", Id: "1", K: 1, EfSearch: tc.efSearch, MinScore: tc.minScore}); err != nil {
				t.Fatalf("VectorSearchByID: %v", err)
			}
			if want := []vectorOptions{tc.want, tc.want, tc.want}; !reflect.DeepEqual(svc.asked, want) {
				t.Errorf("the service was asked %+v; want %+v", svc.asked, want)
			}
		})
	}
}

// TestGRPC_VectorHybridSearch_RefusesWeights sets each scoring weight, to 0 as
// well: the request is refused by name and never reaches the service.
func TestGRPC_VectorHybridSearch_RefusesWeights(t *testing.T) {
	svc := &optionsVectorService{}
	client, cleanup := startTestServerFull(t, WithVector(svc))
	defer cleanup()

	for _, weight := range []float64{0, 0.7} {
		for option, req := range map[string]*pb.VectorHybridSearchRequest{
			"vector_weight":   {VectorWeight: &weight},
			"metadata_weight": {MetadataWeight: &weight},
		} {
			req.Namespace, req.Vector, req.K = "ns", []float32{1}, 1
			_, err := client.VectorHybridSearch(context.Background(), req)
			if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), option) {
				t.Errorf("%s %v: got %v; want InvalidArgument naming it", option, weight, err)
			}
		}
	}
	if len(svc.asked) != 0 {
		t.Errorf("refused searches reached the service: %+v", svc.asked)
	}
}

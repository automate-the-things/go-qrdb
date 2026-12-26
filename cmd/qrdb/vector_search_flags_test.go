//go:build qrdb_vector && !integration

package main

import (
	"context"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// vectorOptions are the search options a command hands to the service.
type vectorOptions struct {
	efSearch int
	minScore *float32
}

// optionsVectorService records the options of each search it is asked for.
type optionsVectorService struct {
	noopVectorService
	asked []vectorOptions
}

func (s *optionsVectorService) SearchSimilar(_ context.Context, req *service.SearchSimilarRequest) (*service.SearchSimilarResponse, error) {
	s.asked = append(s.asked, vectorOptions{req.EfSearch, req.MinScore})
	return &service.SearchSimilarResponse{}, nil
}

func (s *optionsVectorService) HybridSearch(_ context.Context, req *service.HybridSearchRequest) (*service.HybridSearchResponse, error) {
	s.asked = append(s.asked, vectorOptions{req.EfSearch, req.MinScore})
	return &service.HybridSearchResponse{}, nil
}

func (s *optionsVectorService) SearchByID(_ context.Context, req *service.SearchByIDRequest) (*service.SearchByIDResponse, error) {
	s.asked = append(s.asked, vectorOptions{req.EfSearch, req.MinScore})
	return &service.SearchByIDResponse{}, nil
}

// TestVectorSearchCmds_OptionFlags runs each search command with and without
// the option flags: --min-score 0 is a bound, no --min-score is none.
func TestVectorSearchCmds_OptionFlags(t *testing.T) {
	for _, command := range [][]string{
		{"search", "--namespace", "ns", "--vector", "1", "--k", "1"},
		{"search-hybrid", "--namespace", "ns", "--vector", "1", "--k", "1", "--filters", "{}"},
		{"search-by-id", "--namespace", "ns", "--id", "7", "--k", "1"},
	} {
		for _, tc := range []struct {
			name  string
			flags []string
			want  vectorOptions
		}{
			{"absent", nil, vectorOptions{}},
			{"zero", []string{"--min-score", "0"}, vectorOptions{minScore: new(float32(0))}},
			{"negative and wide", []string{"--min-score=-0.5", "--ef-search", "300"}, vectorOptions{efSearch: 300, minScore: new(float32(-0.5))}},
		} {
			t.Run(command[0]+"/"+tc.name, func(t *testing.T) {
				svc := &optionsVectorService{}
				args := append(append([]string{}, command...), tc.flags...)
				if _, err := executeVectorCmdOn(t, svc, args...); err != nil {
					t.Fatalf("qrdb vector %v: %v", args, err)
				}
				if want := []vectorOptions{tc.want}; !reflect.DeepEqual(svc.asked, want) {
					t.Errorf("the service was asked %+v; want %+v", svc.asked, want)
				}
			})
		}
	}
}

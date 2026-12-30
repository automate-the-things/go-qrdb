package mcp

import (
	"context"
	"maps"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// vectorOptions are the search options a tool hands to the service.
type vectorOptions struct {
	efSearch int
	minScore *float32
}

// optionsVectorService records the options of each search it is asked for.
func optionsVectorService(asked *[]vectorOptions) *mockVectorService {
	return &mockVectorService{
		searchSimilarFn: func(_ context.Context, req *service.SearchSimilarRequest) (*service.SearchSimilarResponse, error) {
			*asked = append(*asked, vectorOptions{req.EfSearch, req.MinScore})
			return &service.SearchSimilarResponse{}, nil
		},
		hybridSearchFn: func(_ context.Context, req *service.HybridSearchRequest) (*service.HybridSearchResponse, error) {
			*asked = append(*asked, vectorOptions{req.EfSearch, req.MinScore})
			return &service.HybridSearchResponse{}, nil
		},
		searchByIDFn: func(_ context.Context, req *service.SearchByIDRequest) (*service.SearchByIDResponse, error) {
			*asked = append(*asked, vectorOptions{req.EfSearch, req.MinScore})
			return &service.SearchByIDResponse{}, nil
		},
	}
}

// vectorSearchTools are the search tools and the arguments each requires.
var vectorSearchTools = map[string]map[string]any{
	"qrdb_vector_search_similar": {"namespace": "ns", "vector": "[1.0]", "k": float64(1)},
	"qrdb_vector_hybrid_search":  {"namespace": "ns", "vector": "[1.0]", "k": float64(1), "metadata_filter": `{}`},
	"qrdb_vector_search_by_id":   {"namespace": "ns", "id": float64(7), "k": float64(1)},
}

// withArguments is required plus extra.
func withArguments(required, extra map[string]any) map[string]any {
	args := maps.Clone(required)
	maps.Copy(args, extra)
	return args
}

// TestVectorSearchTools_OptionsReachTheService sends each option to each
// tool: the service gets the value sent, and an absent min_score stays apart
// from a bound of 0.
func TestVectorSearchTools_OptionsReachTheService(t *testing.T) {
	var asked []vectorOptions
	svc := optionsVectorService(&asked)
	for tool, required := range vectorSearchTools {
		handler := findVectorHandler(t, svc, tool)
		for _, tc := range []struct {
			name string
			args map[string]any
			want vectorOptions
		}{
			{"absent", nil, vectorOptions{}},
			{"null", map[string]any{"min_score": nil, "ef_search": nil}, vectorOptions{}},
			{"zero", map[string]any{"min_score": float64(0), "ef_search": float64(0)}, vectorOptions{minScore: new(float32(0))}},
			{"negative and wide", map[string]any{"min_score": -0.5, "ef_search": float64(300)}, vectorOptions{efSearch: 300, minScore: new(float32(-0.5))}},
		} {
			asked = nil
			result, err := handler(context.Background(), makeReq(withArguments(required, tc.args)))
			if err != nil || result.IsError {
				t.Errorf("%s, %s: %v, %+v", tool, tc.name, err, result)
				continue
			}
			if want := []vectorOptions{tc.want}; !reflect.DeepEqual(asked, want) {
				t.Errorf("%s, %s: the service was asked %+v; want %+v", tool, tc.name, asked, want)
			}
		}
	}
}

// TestVectorSearchTools_RefuseWrongOptions sends option values that are no
// number: the tool names the argument and never asks the service.
func TestVectorSearchTools_RefuseWrongOptions(t *testing.T) {
	var asked []vectorOptions
	svc := optionsVectorService(&asked)
	for tool, required := range vectorSearchTools {
		handler := findVectorHandler(t, svc, tool)
		for _, tc := range []struct {
			argument string
			value    any
		}{
			{"min_score", "high"},
			{"min_score", math.NaN()},
			{"ef_search", "wide"},
			{"ef_search", 1.5},
			{"ef_search", float64(math.MaxInt64)},
		} {
			result, err := handler(context.Background(), makeReq(withArguments(required, map[string]any{tc.argument: tc.value})))
			if err != nil {
				t.Errorf("%s, %s %v: %v", tool, tc.argument, tc.value, err)
				continue
			}
			if !result.IsError || !strings.Contains(resultText(t, result), tc.argument) {
				t.Errorf("%s, %s %v: got %+v; want a refusal naming it", tool, tc.argument, tc.value, result)
			}
		}
	}
	if len(asked) != 0 {
		t.Errorf("refused searches reached the service: %+v", asked)
	}
}

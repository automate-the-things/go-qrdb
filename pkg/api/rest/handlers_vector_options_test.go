//go:build !integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// optionsVectorService records every search request it is asked for.
func optionsVectorService(asked *[]any) *mockVectorService {
	return &mockVectorService{
		searchSimilarFn: func(_ context.Context, req *service.SearchSimilarRequest) (*service.SearchSimilarResponse, error) {
			*asked = append(*asked, *req)
			return &service.SearchSimilarResponse{}, nil
		},
		hybridSearchFn: func(_ context.Context, req *service.HybridSearchRequest) (*service.HybridSearchResponse, error) {
			*asked = append(*asked, *req)
			return &service.HybridSearchResponse{}, nil
		},
		searchByIDFn: func(_ context.Context, req *service.SearchByIDRequest) (*service.SearchByIDResponse, error) {
			*asked = append(*asked, *req)
			return &service.SearchByIDResponse{}, nil
		},
	}
}

func postVectorSearch(srv *Server, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	srv.dispatch(rec, httptest.NewRequest(http.MethodPost, "/vector/search/"+path, strings.NewReader(body)))
	return rec
}

// TestVectorSearch_OptionsReachTheService sends every option a search body
// takes: the service gets each, and an absent min_score stays apart from 0.
func TestVectorSearch_OptionsReachTheService(t *testing.T) {
	var asked []any
	srv := newVectorServer(optionsVectorService(&asked))
	filter := map[string]any{"color": "red"}

	for _, tc := range []struct {
		path, body string
		want       any
	}{
		{"similar", `{"namespace":"ns","query_vector":[1],"k":2}`,
			service.SearchSimilarRequest{Namespace: "ns", QueryVector: []float32{1}, K: 2}},
		{"similar", `{"namespace":"ns","query_vector":[1],"k":2,"min_score":0,"ef_search":300,"metadata_filter":{"color":"red"},"include_vectors":true,"include_metadata":true}`,
			service.SearchSimilarRequest{Namespace: "ns", QueryVector: []float32{1}, K: 2, MinScore: new(float32(0)), EfSearch: 300,
				MetadataFilter: filter, IncludeVectors: true, IncludeMetadata: true}},
		{"hybrid", `{"namespace":"ns","query_vector":[1],"k":2}`,
			service.HybridSearchRequest{Namespace: "ns", QueryVector: []float32{1}, K: 2}},
		{"hybrid", `{"namespace":"ns","query_vector":[1],"k":2,"min_score":-0.5,"ef_search":300,"metadata_filter":{"color":"red"},"filter_operator":"OR","reranking_algorithm":"rrf","include_vectors":true}`,
			service.HybridSearchRequest{Namespace: "ns", QueryVector: []float32{1}, K: 2, MinScore: new(float32(-0.5)), EfSearch: 300,
				MetadataFilter: filter, FilterOperator: "OR", RerankingAlgorithm: "rrf", IncludeVectors: true}},
		{"by-id", `{"namespace":"ns","id":7,"k":2}`,
			service.SearchByIDRequest{Namespace: "ns", ID: 7, K: 2}},
		{"by-id", `{"namespace":"ns","id":7,"k":2,"min_score":0,"ef_search":300,"metadata_filter":{"color":"red"},"exclude_self":true,"include_vectors":true,"include_metadata":true}`,
			service.SearchByIDRequest{Namespace: "ns", ID: 7, K: 2, MinScore: new(float32(0)), EfSearch: 300,
				MetadataFilter: filter, ExcludeSelf: true, IncludeVectors: true, IncludeMetadata: true}},
	} {
		asked = nil
		assertStatus(t, postVectorSearch(srv, tc.path, tc.body), http.StatusOK)
		if !reflect.DeepEqual(asked, []any{tc.want}) {
			t.Errorf("%s %s: the service was asked %+v; want %+v", tc.path, tc.body, asked, tc.want)
		}
	}
}

// TestVectorHybridSearch_RefusesWeights sets each scoring weight, to 0 as
// well: the request is refused by name and never reaches the service.
func TestVectorHybridSearch_RefusesWeights(t *testing.T) {
	var asked []any
	srv := newVectorServer(optionsVectorService(&asked))
	for _, option := range []string{"vector_weight", "metadata_weight"} {
		for _, weight := range []string{"0", "0.7"} {
			rec := postVectorSearch(srv, "hybrid", `{"namespace":"ns","query_vector":[1],"k":2,"`+option+`":`+weight+`}`)
			assertStatus(t, rec, http.StatusBadRequest)
			if !strings.Contains(rec.Body.String(), option) {
				t.Errorf("%s %s: the refusal does not name it: %s", option, weight, rec.Body)
			}
		}
	}
	if len(asked) != 0 {
		t.Errorf("refused searches reached the service: %+v", asked)
	}
}

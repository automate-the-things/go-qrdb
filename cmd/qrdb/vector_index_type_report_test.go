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

//go:build qrdb_vector && !integration

package main

import (
	"context"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// reportingVectorService answers create, search and rebuild with an index
// type, as a server that builds ivf_pq namespaces does.
type reportingVectorService struct {
	noopVectorService
}

func (s *reportingVectorService) CreateNamespace(context.Context, *service.CreateNamespaceRequest) (*service.CreateNamespaceResponse, error) {
	return &service.CreateNamespaceResponse{Success: true, IndexType: "IVF_PQ"}, nil
}

func (s *reportingVectorService) SearchSimilar(context.Context, *service.SearchSimilarRequest) (*service.SearchSimilarResponse, error) {
	return &service.SearchSimilarResponse{IndexType: "IVF_PQ"}, nil
}

func (s *reportingVectorService) HybridSearch(context.Context, *service.HybridSearchRequest) (*service.HybridSearchResponse, error) {
	return &service.HybridSearchResponse{IndexType: "IVF_PQ"}, nil
}

func (s *reportingVectorService) SearchByID(context.Context, *service.SearchByIDRequest) (*service.SearchByIDResponse, error) {
	return &service.SearchByIDResponse{IndexType: "IVF_PQ"}, nil
}

func (s *reportingVectorService) RebuildIndex(context.Context, *service.RebuildIndexRequest) (*service.RebuildIndexResponse, error) {
	return &service.RebuildIndexResponse{Success: true, IndexType: "IVF_PQ"}, nil
}

// TestVectorCmd_OperationsPrintIndexType checks that create, each k-NN search
// and rebuild print the index type of the response, and print no such line
// when the server reports none.
func TestVectorCmd_OperationsPrintIndexType(t *testing.T) {
	for name, args := range map[string][]string{
		"create":        {"namespace", "create", "--namespace", "ns", "--dimension", "8", "--index-type", "ivf-pq"},
		"search":        {"search", "--namespace", "ns", "--vector", "1,2", "--k", "1"},
		"search-hybrid": {"search-hybrid", "--namespace", "ns", "--vector", "1,2", "--filters", `{"a":"b"}`, "--k", "1"},
		"search-by-id":  {"search-by-id", "--namespace", "ns", "--id", "1", "--k", "1"},
		"rebuild-index": {"rebuild-index", "--namespace", "ns"},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := executeVectorCmdOn(t, &reportingVectorService{}, args...)
			if err != nil {
				t.Fatalf("%v: %v", args, err)
			}
			if !strings.Contains(out, "IndexType: ivf-pq\n") {
				t.Errorf("output = %q, want the line IndexType: ivf-pq", out)
			}
			if out, err = executeVectorCmdOn(t, &noopVectorService{}, args...); err != nil {
				t.Fatalf("%v without a reported type: %v", args, err)
			}
			if strings.Contains(out, "IndexType:") {
				t.Errorf("output without a reported type = %q, want no IndexType line", out)
			}
		})
	}
}

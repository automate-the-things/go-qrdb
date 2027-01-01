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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// The binding RAG API spec. These tests read it rather than restating it, so
// a change to the spec that the server does not follow fails here.
const ragAPISpecPath = "../../../docs/rag/api.md"

// ragSpecRoute matches a row of the operations table in docs/rag/api.md:
// "| Delete document | `POST /v1/rag/documents/delete` | ...".
var ragSpecRoute = regexp.MustCompile("(?m)^\\|[^|]+\\|\\s*`(GET|POST|PUT|PATCH|DELETE) (/v1/rag/[^`]+)`\\s*\\|")

// ragSpecDelete matches the delete schema line of docs/rag/api.md:
// "`POST /v1/rag/documents/delete` — `{...request...}`." followed by
// "Response: `{...}`.".
var ragSpecDelete = regexp.MustCompile("(?m)^`POST /v1/rag/documents/delete` — `(\\{[^`]*\\})`\\.\\s*\\nResponse: `(\\{[^`]*\\})`")

var ragSpecJSONKey = regexp.MustCompile(`"([a-z_]+)":`)

func readRAGAPISpec(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(ragAPISpecPath)
	require.NoError(t, err)
	return string(b)
}

func specKeys(fragment string) []string {
	var keys []string
	for _, m := range ragSpecJSONKey.FindAllStringSubmatch(fragment, -1) {
		keys = append(keys, m[1])
	}
	sort.Strings(keys)
	return keys
}

func newRAGContractServer(svc service.RAGServicer) *Server {
	return NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithEmbedding(&mockEmbeddingService{}),
		WithRAG(svc),
	)
}

// TestRAGRoutes_MatchAPISpec is the REST route-parity check against the
// spec: every operation docs/rag/api.md lists is routed with the method it
// names, and the retired DELETE-on-the-document-path form is not.
func TestRAGRoutes_MatchAPISpec(t *testing.T) {
	spec := readRAGAPISpec(t)
	rows := ragSpecRoute.FindAllStringSubmatch(spec, -1)
	require.Len(t, rows, 4, "docs/rag/api.md lists four RAG operations")

	s := newRAGContractServer(&mockRAGService{})
	for _, row := range rows {
		method, path := row[1], row[2]
		assert.Truef(t, s.router.Match(chi.NewRouteContext(), method, path),
			"%s %s from docs/rag/api.md is not routed", method, path)
	}

	assert.False(t, s.router.Match(chi.NewRouteContext(), http.MethodDelete, "/v1/rag/documents/doc1"),
		"delete is POST /v1/rag/documents/delete only (ruling 1888, QR-12a (a))")
	assert.False(t, s.router.Match(chi.NewRouteContext(), http.MethodDelete, "/v1/rag/documents/delete"))
}

// TestRAGDeleteDocument_SpecContract sends the request docs/rag/api.md
// specifies for delete through the router and checks the service receives
// both fields and the reply carries exactly the documented keys.
func TestRAGDeleteDocument_SpecContract(t *testing.T) {
	spec := readRAGAPISpec(t)
	m := ragSpecDelete.FindStringSubmatch(spec)
	require.NotNil(t, m, "docs/rag/api.md documents the delete request and response")
	reqKeys, respKeys := specKeys(m[1]), specKeys(m[2])
	require.Equal(t, []string{"document_id", "namespace"}, reqKeys)

	var got *service.DeleteRAGDocumentRequest
	svc := &mockRAGService{
		deleteFn: func(_ context.Context, req *service.DeleteRAGDocumentRequest) (*service.DeleteRAGDocumentResponse, error) {
			got = req
			return &service.DeleteRAGDocumentResponse{DocumentID: req.DocumentID, ChunksRemoved: 37}, nil
		},
	}
	s := newRAGContractServer(svc)

	body := map[string]string{"document_id": "doc 1/a", "namespace": "kb"}
	for _, k := range reqKeys {
		require.Contains(t, body, k)
	}
	raw, err := json.Marshal(body)
	require.NoError(t, err)

	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/rag/documents/delete", strings.NewReader(string(raw))))

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.NotNil(t, got)
	assert.Equal(t, "doc 1/a", got.DocumentID)
	assert.Equal(t, "kb", got.Namespace)

	var resp map[string]any
	require.NoError(t, json.NewDecoder(rec.Body).Decode(&resp))
	var keys []string
	for k := range resp {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	assert.Equal(t, respKeys, keys, "reply keys match docs/rag/api.md")
	assert.Equal(t, "doc 1/a", resp["document_id"])
	assert.Equal(t, float64(37), resp["chunks_removed"])
}

// TestRAGDeleteDocument_SpecUnknownDocumentIs404 checks the error table row
// "Unknown document on delete | 404" through the router.
func TestRAGDeleteDocument_SpecUnknownDocumentIs404(t *testing.T) {
	spec := readRAGAPISpec(t)
	require.Contains(t, spec, "| Unknown document on delete | 404 |")

	svc := &mockRAGService{
		deleteFn: func(_ context.Context, req *service.DeleteRAGDocumentRequest) (*service.DeleteRAGDocumentResponse, error) {
			return nil, &service.RAGDocumentNotFoundError{ID: req.DocumentID, Namespace: req.Namespace}
		},
	}
	s := newRAGContractServer(svc)

	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/rag/documents/delete",
		strings.NewReader(`{"document_id": "gone", "namespace": "kb"}`)))

	assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
}

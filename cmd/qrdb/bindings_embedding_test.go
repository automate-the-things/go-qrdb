// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
)

// embeddingServer answers /health and the three embedding routes in the
// server's JSON shapes, recording each request it was sent.
type embeddingServer struct {
	mu       sync.Mutex
	paths    []string
	bodies   []map[string]any
	dbHeader []string
	status   int
}

func (s *embeddingServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/health" {
		w.WriteHeader(http.StatusOK)
		return
	}
	var body map[string]any
	if r.Body != nil && r.Method == http.MethodPost {
		_ = json.NewDecoder(r.Body).Decode(&body)
	}
	s.mu.Lock()
	s.paths = append(s.paths, r.Method+" "+r.URL.RequestURI())
	s.bodies = append(s.bodies, body)
	s.dbHeader = append(s.dbHeader, r.Header.Get("X-QRDB-Database"))
	status := s.status
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if status != 0 {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "embedding provider unavailable"})
		return
	}
	switch r.URL.Path {
	case "/v1/embeddings":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"embeddings": [][]float32{{0.25, -0.5}, {1, 0}},
			"model":      "small",
			"cached":     true,
			"usage":      map[string]int{"prompt_tokens": 2, "total_tokens": 2},
		})
	case "/v1/embeddings/batch":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"embeddings": [][]float32{{1}, {2}, {3}},
			"model":      "small",
		})
	case "/v1/embedding/models":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"models": []map[string]any{{"name": "small", "dimensions": 2, "max_tokens": 512}},
		})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// newRESTEmbeddingBinding connects the real SDK REST transport to srv and
// returns an EmbeddingBinding on that connection.
func newRESTEmbeddingBinding(t *testing.T, srv *embeddingServer) *EmbeddingBinding {
	t.Helper()
	ts := httptest.NewTLSServer(srv)
	t.Cleanup(ts.Close)
	pool := x509.NewCertPool()
	pool.AddCert(ts.Certificate())
	tr, err := rest.New(transport.WithAddress(ts.URL), transport.WithTLSConfig(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}))
	if err != nil {
		t.Fatalf("rest.New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	conn.SetClient(cl)
	return NewEmbeddingBinding(log, conn)
}

func TestEmbeddingBinding_EmbedOverREST(t *testing.T) {
	srv := &embeddingServer{}
	b := newRESTEmbeddingBinding(t, srv)
	res, err := b.Embed(&transport.EmbedRequest{Texts: []string{"a", "b"}, Model: "small", Provider: "p"})
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(res.Embeddings) != 2 || res.Embeddings[0][1] != -0.5 || res.Model != "small" || !res.Cached {
		t.Fatalf("Embed result = %+v", res)
	}
	if res.Usage == nil || res.Usage.TotalTokens != 2 {
		t.Fatalf("Embed usage = %+v", res.Usage)
	}
	if srv.paths[0] != "POST /v1/embeddings" {
		t.Fatalf("path = %q", srv.paths[0])
	}
	if got := srv.bodies[0]; got["model"] != "small" || got["provider"] != "p" {
		t.Fatalf("body = %v", got)
	}
	if srv.dbHeader[0] != "" {
		t.Fatalf("embedding call carried database header %q", srv.dbHeader[0])
	}
}

func TestEmbeddingBinding_BatchEmbedOverREST(t *testing.T) {
	srv := &embeddingServer{}
	b := newRESTEmbeddingBinding(t, srv)
	res, err := b.BatchEmbed(&transport.BatchEmbedRequest{Texts: []string{"a", "b", "c"}, BatchSize: 2})
	if err != nil {
		t.Fatalf("BatchEmbed: %v", err)
	}
	if len(res.Embeddings) != 3 {
		t.Fatalf("BatchEmbed result = %+v", res)
	}
	if srv.paths[0] != "POST /v1/embeddings/batch" {
		t.Fatalf("path = %q", srv.paths[0])
	}
	if got := srv.bodies[0]["batch_size"]; got != float64(2) {
		t.Fatalf("batch_size = %v", got)
	}
}

func TestEmbeddingBinding_ListModelsOverREST(t *testing.T) {
	srv := &embeddingServer{}
	b := newRESTEmbeddingBinding(t, srv)
	res, err := b.ListModels("")
	if err != nil {
		t.Fatalf("ListModels: %v", err)
	}
	if len(res.Models) != 1 || res.Models[0].Name != "small" || res.Models[0].MaxTokens != 512 {
		t.Fatalf("ListModels result = %+v", res)
	}
	if _, err := b.ListModels("openai"); err != nil {
		t.Fatalf("ListModels(openai): %v", err)
	}
	if srv.paths[0] != "GET /v1/embedding/models" || srv.paths[1] != "GET /v1/embedding/models?provider=openai" {
		t.Fatalf("paths = %q", srv.paths)
	}
}

func TestEmbeddingBinding_ServerRefusalSurfaces(t *testing.T) {
	srv := &embeddingServer{status: http.StatusServiceUnavailable}
	b := newRESTEmbeddingBinding(t, srv)
	if _, err := b.Embed(&transport.EmbedRequest{Texts: []string{"a"}}); err == nil {
		t.Fatal("Embed succeeded against a 503")
	}
}

func TestEmbeddingBinding_RefusesEmptyTextsBeforeAnyCall(t *testing.T) {
	srv := &embeddingServer{}
	b := newRESTEmbeddingBinding(t, srv)
	var empty *EmbeddingEmptyTextsError
	if _, err := b.Embed(&transport.EmbedRequest{}); !errors.As(err, &empty) {
		t.Fatalf("Embed(empty) err = %v", err)
	}
	if _, err := b.Embed(nil); !errors.As(err, &empty) {
		t.Fatalf("Embed(nil) err = %v", err)
	}
	if _, err := b.BatchEmbed(&transport.BatchEmbedRequest{}); !errors.As(err, &empty) {
		t.Fatalf("BatchEmbed(empty) err = %v", err)
	}
	if len(srv.paths) != 0 {
		t.Fatalf("refused requests reached the server: %q", srv.paths)
	}
}

func TestEmbeddingBinding_NotConnected(t *testing.T) {
	log := testLogger(t)
	b := NewEmbeddingBinding(log, NewConnectionBinding(log))
	var nc *NotConnectedError
	if _, err := b.ListModels(""); !errors.As(err, &nc) {
		t.Fatalf("ListModels err = %v, want NotConnectedError", err)
	}
}

// noEmbeddingTransport is a transport without the embedding service.
type noEmbeddingTransport struct{}

func (noEmbeddingTransport) Connect(context.Context) error                   { return nil }
func (noEmbeddingTransport) Close() error                                    { return nil }
func (noEmbeddingTransport) Healthy(context.Context) bool                    { return true }
func (noEmbeddingTransport) Request(context.Context, string, any, any) error { return nil }
func (n noEmbeddingTransport) WithDatabase(string) (transport.Transport, error) {
	return n, nil
}

func TestEmbeddingBinding_TransportWithoutEmbedding(t *testing.T) {
	cl, err := sdk.NewClient(noEmbeddingTransport{})
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	conn.SetClient(cl)
	b := NewEmbeddingBinding(log, conn)
	var unsupported *EmbeddingTransportUnsupportedError
	if _, err := b.Embed(&transport.EmbedRequest{Texts: []string{"a"}}); !errors.As(err, &unsupported) {
		t.Fatalf("Embed err = %v, want EmbeddingTransportUnsupportedError", err)
	}
}

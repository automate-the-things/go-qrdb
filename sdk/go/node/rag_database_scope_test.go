//go:build qrdb_vector

package node

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	resttransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
)

// ragFakeEmbeddingServer is an OpenAI-compatible /v1/embeddings endpoint that
// returns the same 3-dimension vector for every input, so RAG ingest and query
// work without a real model.
func ragFakeEmbeddingServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/embeddings", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Input []string `json:"input"`
			Model string   `json:"model"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		type item struct {
			Object    string    `json:"object"`
			Embedding []float32 `json:"embedding"`
			Index     int       `json:"index"`
		}
		data := make([]item, len(req.Input))
		for i := range req.Input {
			data[i] = item{Object: "embedding", Embedding: []float32{0.1, 0.2, 0.3}, Index: i}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"object": "list",
			"data":   data,
			"model":  "fake-model",
			"usage":  map[string]int{"prompt_tokens": len(req.Input), "total_tokens": len(req.Input)},
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// configureRAGNode turns on REST and the embedding provider and declares the
// two databases the A/B test scopes to.
//
// The node runs with auth off, so every RAG call acts for the system
// tenant. A FIPS-140 build raises the cluster isolation floor to strict,
// where a system-tenant vector namespace create is refused
// (TenantRequiredError); this test is of the database scope, not of the
// floor, so it runs as a non-FIPS build would (withoutFIPSFloor), under
// the FIPS 140-3 CI leg as elsewhere.
func configureRAGNode(t *testing.T, cfg *qrdbconfig.Config) {
	t.Helper()
	withoutFIPSFloor(t)
	emb := ragFakeEmbeddingServer(t)
	cfg.Embedding = qrdbconfig.EmbeddingConfig{
		DefaultProvider: "fake",
		Providers: []qrdbconfig.EmbeddingProviderConfig{{
			Name:    "fake",
			BaseURL: emb.URL + "/v1",
			Model:   "fake-model",
			Timeout: "5s",
		}},
	}
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.AdminPort = freeTCPPort(t)
	cfg.Protocols.REST = true
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Seal.Enabled = false
	cfg.Databases = append(cfg.Databases,
		qrdbconfig.DatabaseConfig{Name: "raga", Backend: string(database.BackendPebble)},
		qrdbconfig.DatabaseConfig{Name: "ragb", Backend: string(database.BackendPebble)},
	)
}

// ragRESTClient is an SDK client over REST to the node's own listener.
func ragRESTClient(ctx context.Context, t *testing.T, n *Node, pool *x509.CertPool) *sdk.Client {
	t.Helper()
	tr, err := resttransport.New(
		transport.WithAddress("https://"+n.Server().RESTAddr()),
		transport.WithTLSConfig(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tr.Close() })
	require.NoError(t, tr.Connect(ctx))
	c, err := sdk.NewClient(tr)
	require.NoError(t, err)
	return c
}

// requireRAGDatabaseIsolation ingests a document through a client scoped to
// raga and checks raga finds it while ragb, over the same connection, does
// not: the RAG calls must carry the opened database (#2016), not land in the
// system database.
func requireRAGDatabaseIsolation(ctx context.Context, t *testing.T, c *sdk.Client) {
	t.Helper()
	const ns, docID = "docs", "doc-a"
	scopedA, err := c.DatabaseScoped("raga")
	require.NoError(t, err)
	scopedB, err := c.DatabaseScoped("ragb")
	require.NoError(t, err)
	ragA, ragB := scopedA.RAG(), scopedB.RAG()

	_, err = ragA.RAGIngestDocument(ctx, &transport.RAGIngestRequest{
		DocumentID: docID,
		Text:       "Only database raga holds this passage about quantum-resistant storage.",
		Namespace:  ns,
	})
	require.NoError(t, err, "ingest into raga")

	listA, err := ragA.RAGListDocuments(ctx, &transport.RAGListDocumentsRequest{Namespace: ns})
	require.NoError(t, err, "list raga")
	require.True(t, ragHasDoc(listA, docID), "raga must list the document it ingested")

	qA, err := ragA.RAGQuery(ctx, &transport.RAGQueryRequest{Query: "storage", Namespace: ns, TopK: 5})
	require.NoError(t, err, "query raga")
	require.True(t, ragResultsHaveDoc(qA, docID), "raga must find the document it ingested")

	listB, err := ragB.RAGListDocuments(ctx, &transport.RAGListDocumentsRequest{Namespace: ns})
	if err == nil {
		require.False(t, ragHasDoc(listB, docID), "ragb must not list a document ingested into raga")
	}
	qB, err := ragB.RAGQuery(ctx, &transport.RAGQueryRequest{Query: "storage", Namespace: ns, TopK: 5})
	if err == nil {
		require.False(t, ragResultsHaveDoc(qB, docID), "ragb must not find a document ingested into raga")
	}
}

func ragHasDoc(r *transport.RAGListDocumentsResponse, id string) bool {
	if r == nil {
		return false
	}
	for _, d := range r.Documents {
		if d != nil && d.ID == id {
			return true
		}
	}
	return false
}

func ragResultsHaveDoc(r *transport.RAGQueryResponse, id string) bool {
	if r == nil {
		return false
	}
	for _, res := range r.Results {
		if res != nil && res.DocumentID == id {
			return true
		}
	}
	return false
}

func TestStandaloneNode_RAGOverRESTUsesTheScopedDatabase(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	tlsCfg, pool := preboundServerTLS(t)
	cfg := sealedStandaloneConfig(t, t.TempDir())
	configureRAGNode(t, cfg)
	n, err := NewStandaloneNode(ctx, cfg, []server.ServerOption{server.WithTLS(tlsCfg)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })

	createDatabase(ctx, t, n, "raga")
	createDatabase(ctx, t, n, "ragb")
	requireRAGDatabaseIsolation(ctx, t, ragRESTClient(ctx, t, n, pool))
}

func TestClusteredNode_RAGOverRESTUsesTheScopedDatabase(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	tlsCfg, pool := preboundServerTLS(t)
	cfg := newRaftIsolationConfig(t)
	configureRAGNode(t, cfg)
	n, err := NewClusteredNode(ctx, cfg, raftMembers(), []server.ServerOption{server.WithTLS(tlsCfg)}, WithNoSyncWrites())
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	awaitWritable(ctx, t, n)

	createDatabase(ctx, t, n, "raga")
	createDatabase(ctx, t, n, "ragb")
	requireRAGDatabaseIsolation(ctx, t, ragRESTClient(ctx, t, n, pool))
}

//go:build integration

// rag_documents_cli_test.go drives `qrdb rag` against a three-node Raft
// cluster whose RAG service has an embedding provider: a small server inside
// the test that answers the OpenAI embeddings call with a vector computed
// from the text. It covers what the stored keys must keep apart
// (docs/rag/engineering.md, "Persistence") and what a delete answers while
// the store cannot be read.
package integration_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// startEmbeddingServer serves POST /v1/embeddings with one vector per input,
// the counts of a few letters, so equal texts have equal vectors. It returns
// the server's base URL.
func startEmbeddingServer(t *testing.T) string {
	t.Helper()
	type vector struct {
		Object    string    `json:"object"`
		Embedding []float32 `json:"embedding"`
		Index     int       `json:"index"`
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/embeddings", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Input []string `json:"input"`
			Model string   `json:"model"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		data := make([]vector, len(req.Input))
		for i, text := range req.Input {
			embedding := make([]float32, 0, 8)
			for _, letter := range "aeinorst" {
				embedding = append(embedding, 1+float32(strings.Count(text, string(letter))))
			}
			data[i] = vector{Object: "embedding", Embedding: embedding, Index: i}
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{"object": "list", "model": req.Model, "data": data}); err != nil {
			t.Errorf("embedding server: write response: %v", err)
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL
}

// startRAGCluster starts a three-node cluster with every transport and the
// test's embedding provider, and waits until every node stores RAG documents
// under the keys of this release.
func startRAGCluster(t *testing.T) [3]*multiProtoNode {
	t.Helper()
	yaml := fmt.Sprintf(`embedding:
  default_provider: default
  providers:
    - name: default
      base_url: %s
      model: test-embedding
`, startEmbeddingServer(t))
	nodes, _ := startMultiProtocolClusterWithNodeConfig(t, 0, func(int) string { return yaml })
	logs := make([]*nodeLog, len(nodes))
	for i, node := range nodes {
		logs[i] = node.log
	}
	waitForFeatureActive(t, logs, featuregate.RAGKeyMembers, 90*time.Second)
	return nodes
}

// mustRAGJSON runs `qrdb rag args...` with JSON output and decodes it into out.
func mustRAGJSON(t *testing.T, node *multiProtoNode, proto multiProtocol, out any, args ...string) {
	t.Helper()
	raw, err := runCLIProto(t, node, proto, append([]string{"--output", "json", "rag"}, args...)...)
	if err != nil {
		t.Fatalf("[%s] rag %s: %v\n%s", proto.name, strings.Join(args, " "), err, raw)
	}
	if err := json.Unmarshal([]byte(raw), out); err != nil {
		t.Fatalf("[%s] rag %s: decode %q: %v", proto.name, strings.Join(args, " "), raw, err)
	}
}

// ragDoc is one ingested document of these tests.
type ragDoc struct{ namespace, id, text string }

func (d ragDoc) ingest(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	var resp transport.RAGIngestResponse
	mustRAGJSON(t, node, proto, &resp, "ingest", "--namespace", d.namespace, "--id", d.id, "--text", d.text)
	if resp.DocumentID != d.id || resp.Namespace != d.namespace || resp.ChunkCount != 1 {
		t.Fatalf("[%s] ingest of %q in %q answered %+v, want that document in one chunk", proto.name, d.id, d.namespace, resp)
	}
}

// requireServed asserts that the document is the only one of its namespace,
// and that a query there returns its text under its own ID.
func (d ragDoc) requireServed(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	var docs []*transport.RAGDocumentInfo
	mustRAGJSON(t, node, proto, &docs, "list", "--namespace", d.namespace)
	if len(docs) != 1 || docs[0].ID != d.id || docs[0].Namespace != d.namespace {
		t.Fatalf("[%s] list of %q = %s, want only %q", proto.name, d.namespace, asJSON(t, docs), d.id)
	}
	var results []*transport.RAGQueryResult
	mustRAGJSON(t, node, proto, &results, "query", d.text, "--namespace", d.namespace)
	if len(results) != 1 || results[0].DocumentID != d.id || results[0].ChunkText != d.text {
		t.Fatalf("[%s] query in %q = %s, want the text of %q", proto.name, d.namespace, asJSON(t, results), d.id)
	}
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode %T: %v", v, err)
	}
	return string(b)
}

// TestRAG_CLI_Cluster_PerProtocol runs, over every transport of a three-node
// cluster, two documents whose namespace and ID are the same text once joined
// by a colon: each is listed, queried and deleted by itself. It then stops
// two nodes: a delete on the node left cannot read the document record and
// must report that failure over every transport, never that the document does
// not exist. When the nodes are back the documents are still there.
func TestRAG_CLI_Cluster_PerProtocol(t *testing.T) {
	nodes := startRAGCluster(t)

	for i, proto := range multiProtocols {
		t.Run("names with a colon/"+proto.name, func(t *testing.T) {
			node := nodes[i%len(nodes)]
			first := ragDoc{namespace: proto.name, id: "b:c", text: "the river rises in the north"}
			second := ragDoc{namespace: proto.name + ":b", id: "c", text: "a tax return is due in spring"}
			first.ingest(t, node, proto)
			second.ingest(t, node, proto)
			first.requireServed(t, node, proto)
			second.requireServed(t, node, proto)

			var deleted transport.RAGDeleteDocumentResponse
			mustRAGJSON(t, node, proto, &deleted, "delete", "--namespace", second.namespace, "--id", second.id)
			if deleted.ChunksRemoved != 1 {
				t.Fatalf("[%s] delete removed %d chunks, want 1", proto.name, deleted.ChunksRemoved)
			}
			first.requireServed(t, node, proto)

			out, err := runCLIProto(t, node, proto, "rag", "delete", "--namespace", second.namespace, "--id", second.id)
			if err == nil || !strings.Contains(out, "document not found") {
				t.Fatalf("[%s] second delete = %v, %q, want document not found", proto.name, err, out)
			}
		})
	}
	if t.Failed() {
		return
	}

	kept := ragDoc{namespace: "kept", id: "doc", text: "the ferry leaves at noon"}
	kept.ingest(t, nodes[0], multiProtocols[0])

	nodes[1].stop(t)
	nodes[2].stop(t)
	for _, proto := range multiProtocols {
		t.Run("delete without a quorum/"+proto.name, func(t *testing.T) {
			out, err := runCLIProto(t, nodes[0], proto, "rag", "delete", "--namespace", kept.namespace, "--id", kept.id)
			if err == nil {
				t.Fatalf("[%s] rag delete succeeded with two of three nodes stopped: %s", proto.name, out)
			}
			if strings.Contains(out, "not found") {
				t.Fatalf("[%s] rag delete reports a missing document when the store cannot be read: %s", proto.name, out)
			}
			t.Logf("[%s] %s", proto.name, strings.TrimSpace(out))
		})
	}

	nodes[1].startAgain(t, "[rag-node2-again] ")
	nodes[2].startAgain(t, "[rag-node3-again] ")
	for _, proto := range multiProtocols {
		kept.requireServed(t, nodes[0], proto)
	}
}

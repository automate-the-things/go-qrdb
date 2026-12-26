//go:build integration && qrdb_vector

// rag_documents_cli_test.go drives `qrdb rag` against daemons whose RAG
// service has an embedding provider: a small server inside the test that answers the OpenAI embeddings call with a vector computed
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

// ragProviderYAML is the daemon configuration of an embedding provider served
// by startEmbeddingServer, which makes a node build its RAG service.
func ragProviderYAML(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf(`embedding:
  default_provider: default
  providers:
    - name: default
      base_url: %s
      model: test-embedding
`, startEmbeddingServer(t))
}

// startRAGCluster starts a three-node cluster with every transport and the
// test's embedding provider, and waits until every node stores RAG documents
// under the keys of this release.
func startRAGCluster(t *testing.T) [3]*multiProtoNode {
	t.Helper()
	yaml := ragProviderYAML(t)
	nodes, _ := startMultiProtocolClusterWithNodeConfig(t, 0, func(int) string { return yaml })
	logs := make([]*nodeLog, len(nodes))
	for i, node := range nodes {
		logs[i] = node.log
	}
	waitForFeatureActive(t, logs, featuregate.RAGKeyMembers, 90*time.Second)
	return nodes
}

// ragDoc is one document of these tests. An empty database is the node's
// default one.
type ragDoc struct{ database, namespace, id, text string }

// args returns the arguments of `qrdb rag args...` with JSON output in the
// document's database.
func (d ragDoc) args(args ...string) []string {
	all := []string{"--output", "json"}
	if d.database != "" {
		all = append(all, "--database", d.database)
	}
	return append(append(all, "rag"), args...)
}

// run runs `qrdb rag args...` and decodes its answer into out.
func (d ragDoc) run(t *testing.T, node *multiProtoNode, proto multiProtocol, out any, args ...string) {
	t.Helper()
	raw, err := runCLIProto(t, node, proto, d.args(args...)...)
	if err != nil {
		t.Fatalf("[%s] rag %s: %v\n%s", proto.name, strings.Join(args, " "), err, raw)
	}
	if err := json.Unmarshal([]byte(raw), out); err != nil {
		t.Fatalf("[%s] rag %s: decode %q: %v", proto.name, strings.Join(args, " "), raw, err)
	}
}

func (d ragDoc) ingest(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	var resp transport.RAGIngestResponse
	d.run(t, node, proto, &resp, "ingest", "--namespace", d.namespace, "--id", d.id, "--text", d.text)
	if resp.DocumentID != d.id || resp.Namespace != d.namespace || resp.ChunkCount != 1 {
		t.Fatalf("[%s] ingest of %q in %q answered %+v, want that document in one chunk", proto.name, d.id, d.namespace, resp)
	}
}

// requireServed asserts that the document is the only one of its namespace,
// and that a query there returns its text under its own ID.
func (d ragDoc) requireServed(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	var docs []*transport.RAGDocumentInfo
	d.run(t, node, proto, &docs, "list", "--namespace", d.namespace)
	if len(docs) != 1 || docs[0].ID != d.id || docs[0].Namespace != d.namespace {
		t.Fatalf("[%s] list of %q = %s, want only %q", proto.name, d.namespace, asJSON(t, docs), d.id)
	}
	var results []*transport.RAGQueryResult
	d.run(t, node, proto, &results, "query", d.text, "--namespace", d.namespace)
	if len(results) != 1 || results[0].DocumentID != d.id || results[0].ChunkText != d.text {
		t.Fatalf("[%s] query in %q = %s, want the text of %q", proto.name, d.namespace, asJSON(t, results), d.id)
	}
}

// requireDeleted deletes the document, and asserts that a second delete finds
// none.
func (d ragDoc) requireDeleted(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	var deleted transport.RAGDeleteDocumentResponse
	d.run(t, node, proto, &deleted, "delete", "--namespace", d.namespace, "--id", d.id)
	if deleted.ChunksRemoved != 1 {
		t.Fatalf("[%s] delete of %q removed %d chunks, want 1", proto.name, d.id, deleted.ChunksRemoved)
	}
	d.requireNotFound(t, node, proto)
}

// requireNotFound asserts that a delete finds no such document.
func (d ragDoc) requireNotFound(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	out, err := runCLIProto(t, node, proto, d.args("delete", "--namespace", d.namespace, "--id", d.id)...)
	if err == nil || !strings.Contains(out, "document not found") {
		t.Fatalf("[%s] delete of the absent document %q = %v, %q, want document not found", proto.name, d.id, err, out)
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
// two nodes: a delete on the node left fails over every transport and never
// says that the document does not exist. When the nodes are back the document
// record is still there, and deleting again finishes the delete.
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

			second.requireDeleted(t, node, proto)
			first.requireServed(t, node, proto)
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
			out, err := runCLIProto(t, nodes[0], proto, kept.args("delete", "--namespace", kept.namespace, "--id", kept.id)...)
			if err == nil {
				t.Fatalf("[%s] rag delete succeeded with two of three nodes stopped: %s", proto.name, out)
			}
			if strings.Contains(out, "not found") {
				t.Fatalf("[%s] rag delete reports a missing document when the store cannot be read: %s", proto.name, out)
			}
		})
	}

	nodes[1].startAgain(t, "[rag-node2-again] ")
	nodes[2].startAgain(t, "[rag-node3-again] ")
	kept.requireDeleted(t, nodes[0], multiProtocols[0])
}

// TestRAG_CLI_SealedDatabase_PerProtocol runs one delete three times over
// every transport, in a database with a barrier of its own. While the
// database is open the document is not found. While it is sealed the document
// record cannot be read, and the same delete must report that failure and not
// a missing document. Unsealed, it is not found again. Such a database keeps
// its own store, which has no vectors, so no document can be ingested in it.
func TestRAG_CLI_SealedDatabase_PerProtocol(t *testing.T) {
	node := startMultiProtocolNodeWithConfig(t, "mvcc", ragProviderYAML(t))
	const passphrase = "rag-sealed-database-passphrase"

	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			doc := ragDoc{database: "ragsealed-" + proto.name, namespace: "docs", id: "a:b"}
			mustRun := func(args ...string) {
				t.Helper()
				if out, err := runCLIProto(t, node, proto, args...); err != nil {
					t.Fatalf("[%s] %s: %v\n%s", proto.name, strings.Join(args[:3], " "), err, out)
				}
			}
			mustRun("database", "create", doc.database, "--data-dir", t.TempDir(), "--backend", "pebble",
				"--barrier-enabled", "--barrier-strategy", "passphrase", "--barrier-passphrase", passphrase)
			doc.requireNotFound(t, node, proto)

			mustRun("database", "seal", doc.database)
			out, err := runCLIProto(t, node, proto, doc.args("delete", "--namespace", doc.namespace, "--id", doc.id)...)
			if err == nil {
				t.Fatalf("[%s] rag delete in a sealed database succeeded: %s", proto.name, out)
			}
			if strings.Contains(out, "not found") || !strings.Contains(out, "rag delete failed for document "+doc.id) || !strings.Contains(out, "sealed") {
				t.Fatalf("[%s] rag delete in a sealed database = %q, want the failed read of a sealed store", proto.name, out)
			}

			mustRun("database", "unseal", doc.database, "--secret", passphrase)
			doc.requireNotFound(t, node, proto)
		})
	}
}

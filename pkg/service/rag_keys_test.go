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

//go:build qrdb_vector

package service

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/ragkey"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/rag"
	"github.com/jeremyhahn/go-qrdb/pkg/rag/chunker"
)

// ragServiceIngestor and ragServiceRetriever put the real pipeline behind the
// service, as the node does.
type ragServiceIngestor struct{ *rag.Ingestor }

func (i ragServiceIngestor) Ingest(ctx context.Context, req *IngestDocumentRequest) (*RAGIngestResult, error) {
	resp, err := i.Ingestor.Ingest(ctx, &rag.IngestRequest{
		Document:    &rag.Document{ID: req.DocumentID, Text: req.Text},
		Namespace:   req.Namespace,
		ChunkConfig: &chunker.Config{Strategy: "fixed", ChunkSize: 10},
	})
	if err != nil {
		return nil, err
	}
	return &RAGIngestResult{DocumentID: resp.DocumentID, ChunkCount: resp.ChunkCount, Namespace: resp.Namespace}, nil
}

type ragServiceRetriever struct{ *rag.Retriever }

func (r ragServiceRetriever) Retrieve(ctx context.Context, req *RAGQueryRequest) (*RAGRetrieveResult, error) {
	resp, err := r.Retriever.Retrieve(ctx, &rag.RetrieveRequest{Query: req.Query, Namespace: req.Namespace})
	if err != nil {
		return nil, err
	}
	out := &RAGRetrieveResult{}
	for _, res := range resp.Results {
		out.Results = append(out.Results, &RAGRetrievalResult{ChunkText: res.ChunkText, DocumentID: res.DocumentID, ChunkIndex: res.ChunkIndex})
	}
	return out, nil
}

// ragGates answers FeatureEnabled with enabled, and records what was asked.
type ragGates struct {
	enabled func() bool
	asked   []feature.Feature
	shards  []uint64
}

func (g *ragGates) FeatureEnabled(shardID uint64, f feature.Feature) bool {
	g.asked = append(g.asked, f)
	g.shards = append(g.shards, shardID)
	return g.enabled()
}

// ragKeysFixture is a RAG service over the real pipeline in one database.
type ragKeysFixture struct {
	t   *testing.T
	ctx context.Context
	svc RAGServicer
	kv  *ragMockKVSvc
}

func newRAGKeysFixture(t *testing.T, opts ...RAGServiceOption) *ragKeysFixture {
	t.Helper()
	p := newRAGPipeline("acme/app")
	svc := NewRAGService(ragServiceIngestor{p.ingestor}, ragServiceRetriever{p.retriever},
		p.svc.(*ragService).kvSvc, opts...)
	return &ragKeysFixture{t: t, ctx: ragCtx("acme", "app"), svc: svc, kv: p.reg.kv["acme/app"].(*ragMockKVSvc)}
}

func (f *ragKeysFixture) ingest(namespace, documentID, text string) {
	f.t.Helper()
	req := &IngestDocumentRequest{Namespace: namespace, DocumentID: documentID, Text: text}
	if _, err := f.svc.IngestDocument(f.ctx, req); err != nil {
		f.t.Fatalf("ingest %q/%q: %v", namespace, documentID, err)
	}
}

func (f *ragKeysFixture) list(namespace string) []string {
	f.t.Helper()
	resp, err := f.svc.ListDocuments(f.ctx, &ListRAGDocumentsRequest{Namespace: namespace})
	if err != nil {
		f.t.Fatalf("list %q: %v", namespace, err)
	}
	var ids []string
	for _, d := range resp.Documents {
		if d.Namespace != namespace {
			f.t.Errorf("the list of %q holds document %q of %q", namespace, d.ID, d.Namespace)
		}
		ids = append(ids, d.ID)
	}
	return ids
}

// text returns the text retrieved from the namespace, chunks in order.
func (f *ragKeysFixture) text(namespace string) string {
	f.t.Helper()
	resp, err := f.svc.Query(f.ctx, &RAGQueryRequest{Query: "q", Namespace: namespace})
	if err != nil {
		f.t.Fatalf("query %q: %v", namespace, err)
	}
	slices.SortFunc(resp.Results, func(a, b *RAGQueryResult) int { return a.ChunkIndex - b.ChunkIndex })
	var sb strings.Builder
	for _, r := range resp.Results {
		sb.WriteString(r.ChunkText)
	}
	return sb.String()
}

func (f *ragKeysFixture) want(namespace string, ids []string, text string) {
	f.t.Helper()
	if got := f.list(namespace); !slices.Equal(got, ids) {
		f.t.Errorf("documents of %q = %q, want %q", namespace, got, ids)
	}
	if got := f.text(namespace); got != text {
		f.t.Errorf("text of %q = %q, want %q", namespace, got, text)
	}
}

// Two documents never share a key, whatever characters their names hold. In
// the previous release the names of each case met in one key, so the second
// ingest replaced the first document.
func TestRAGKeys_DocumentsWhoseJoinedNamesMeet(t *testing.T) {
	for name, tc := range map[string]struct{ ns1, doc1, ns2, doc2 string }{
		"colon":           {"a", "b:c", "a:b", "c"},
		"only colons":     {":", "::", "::", ":"},
		"record's ending": {"a", "b:meta", "a:b", "meta"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRAGKeysFixture(t)
			const text1, text2 = "first document, first text", "second document, another text"
			f.ingest(tc.ns1, tc.doc1, text1)
			f.ingest(tc.ns2, tc.doc2, text2)
			f.want(tc.ns1, []string{tc.doc1}, text1)
			f.want(tc.ns2, []string{tc.doc2}, text2)

			// Shortening one leaves the other's chunks alone.
			f.ingest(tc.ns1, tc.doc1, "short")
			f.want(tc.ns1, []string{tc.doc1}, "short")
			f.want(tc.ns2, []string{tc.doc2}, text2)

			req := &DeleteRAGDocumentRequest{Namespace: tc.ns1, DocumentID: tc.doc1}
			if _, err := f.svc.DeleteDocument(f.ctx, req); err != nil {
				t.Fatalf("delete: %v", err)
			}
			f.want(tc.ns1, nil, "")
			f.want(tc.ns2, []string{tc.doc2}, text2)

			var notFound *RAGDocumentNotFoundError
			if _, err := f.svc.DeleteDocument(f.ctx, req); !errors.As(err, &notFound) {
				t.Errorf("second delete = %v, want *RAGDocumentNotFoundError", err)
			}
			req = &DeleteRAGDocumentRequest{Namespace: tc.ns2, DocumentID: tc.doc2}
			if _, err := f.svc.DeleteDocument(f.ctx, req); err != nil {
				t.Fatalf("delete the other: %v", err)
			}
			if len(f.kv.kvStore) != 0 {
				t.Errorf("%d keys left after both documents were deleted", len(f.kv.kvStore))
			}
		})
	}
}

// Until the feature is active the service keeps the previous release's keys,
// which its members read. Once it is active only the new keys are read: the
// document is not listed or found until it is ingested again.
func TestRAGKeys_FollowTheFeatureGate(t *testing.T) {
	active := false
	gates := &ragGates{enabled: func() bool { return active }}
	f := newRAGKeysFixture(t, WithRAGFeatureGates(gates))

	f.ingest("kb", "doc", "short")
	for _, key := range []string{"rag:kb:doc:meta", "rag:kb:doc:0"} {
		if _, ok := f.kv.kvStore[key]; !ok {
			t.Errorf("no key %q before the feature is active", key)
		}
	}
	f.want("kb", []string{"doc"}, "short")

	active = true
	f.want("kb", nil, "")
	var notFound *RAGDocumentNotFoundError
	req := &DeleteRAGDocumentRequest{Namespace: "kb", DocumentID: "doc"}
	if _, err := f.svc.DeleteDocument(f.ctx, req); !errors.As(err, &notFound) {
		t.Errorf("delete of a document under the old keys = %v, want *RAGDocumentNotFoundError", err)
	}

	f.ingest("kb", "doc", "short")
	f.want("kb", []string{"doc"}, "short")
	if _, ok := f.kv.kvStore[ragkey.Members.Record("kb", "doc")]; !ok {
		t.Error("no record under the new key once the feature is active")
	}
	if _, err := f.svc.DeleteDocument(f.ctx, req); err != nil {
		t.Errorf("delete: %v", err)
	}

	for i, asked := range gates.asked {
		if asked != featuregate.RAGKeyMembers || gates.shards[i] != 0 {
			t.Fatalf("gate asked for %s on shard %d, want %s on 0", asked, gates.shards[i], featuregate.RAGKeyMembers)
		}
	}
}

// A call the feature activates under keeps the layout it began with, so no
// document is written part in one layout and part in the other.
func TestRAGKeys_OneLayoutPerCall(t *testing.T) {
	calls := 0
	f := newRAGKeysFixture(t, WithRAGFeatureGates(&ragGates{enabled: func() bool { calls++; return calls > 1 }}))
	f.ingest("kb", "doc", "a text of several chunks")
	if calls != 1 {
		t.Errorf("one ingest read the gate %d times, want 1", calls)
	}
	if len(f.kv.kvStore) < 3 {
		t.Fatalf("%d keys stored, want a record and several chunks", len(f.kv.kvStore))
	}
	for key := range f.kv.kvStore {
		if !strings.HasPrefix(key, "rag:kb:doc:") {
			t.Errorf("key %q is not in the layout the ingest began with", key)
		}
	}
}

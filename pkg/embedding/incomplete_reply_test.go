//go:build qrdb_vector

// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

package embedding

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
)

// badReplies are the replies to a three-text request that do not hold exactly
// one non-empty vector for each text.
var badReplies = []struct {
	name string
	data []embeddingData
}{
	{"missing index", []embeddingData{{Index: new(0), Embedding: []float32{1}}, {Index: new(2), Embedding: []float32{3}}}},
	{"missing last", []embeddingData{{Index: new(0), Embedding: []float32{1}}, {Index: new(1), Embedding: []float32{2}}}},
	{"repeated index", []embeddingData{{Index: new(0), Embedding: []float32{1}}, {Index: new(1), Embedding: []float32{2}}, {Index: new(1), Embedding: []float32{3}}}},
	{"repeated extra", []embeddingData{{Index: new(0), Embedding: []float32{1}}, {Index: new(1), Embedding: []float32{2}}, {Index: new(2), Embedding: []float32{3}}, {Index: new(2), Embedding: []float32{4}}}},
	{"negative index", []embeddingData{{Index: new(0), Embedding: []float32{1}}, {Index: new(1), Embedding: []float32{2}}, {Index: new(-1), Embedding: []float32{3}}}},
	{"index too large", []embeddingData{{Index: new(0), Embedding: []float32{1}}, {Index: new(1), Embedding: []float32{2}}, {Index: new(3), Embedding: []float32{3}}}},
	{"empty vector", []embeddingData{{Index: new(0), Embedding: []float32{1}}, {Index: new(1), Embedding: []float32{}}, {Index: new(2), Embedding: []float32{3}}}},
	{"null vector", []embeddingData{{Index: new(0), Embedding: []float32{1}}, {Index: new(1)}, {Index: new(2), Embedding: []float32{3}}}},
	{"null vector repeated", []embeddingData{{Index: new(0)}, {Index: new(0), Embedding: []float32{1}}, {Index: new(1), Embedding: []float32{2}}, {Index: new(2), Embedding: []float32{3}}}},
	{"no vectors", nil},
}

// replyWith answers every request with data as the embeddings.
func replyWith(data []embeddingData) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(embeddingResponse{Object: "list", Data: data, Model: "m"}); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	}
}

func TestClient_Embed_RefusesIncompleteReply(t *testing.T) {
	for _, tc := range badReplies {
		t.Run(tc.name, func(t *testing.T) {
			_, url := embeddingServer(t, replyWith(tc.data))
			c := newTestClient(t, url)
			result, err := c.Embed(context.Background(), []string{"a", "b", "c"}, "")
			var empty *EmptyResponseError
			if !errors.As(err, &empty) {
				t.Fatalf("Embed error = %v, want one that unwraps to EmptyResponseError", err)
			}
			if err.Error() == "" {
				t.Error("the error has no text")
			}
			if result != nil {
				t.Errorf("Embed returned %v with an error", result)
			}
			if got := c.Dimensions(); got != 0 {
				t.Errorf("Dimensions = %d after a refused reply, want 0", got)
			}
		})
	}
}

func TestClient_Embed_AcceptsCompleteReplyInAnyOrder(t *testing.T) {
	_, url := embeddingServer(t, replyWith([]embeddingData{
		{Index: new(2), Embedding: []float32{3}}, {Index: new(0), Embedding: []float32{1}}, {Index: new(1), Embedding: []float32{2}},
	}))
	result, err := newTestClient(t, url).Embed(context.Background(), []string{"a", "b", "c"}, "")
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	for i, vec := range result.Embeddings {
		if len(vec) != 1 || vec[0] != float32(i+1) {
			t.Errorf("Embeddings[%d] = %v, want [%d]", i, vec, i+1)
		}
	}
}

func TestVoyageProvider_Embed_RefusesIncompleteReply(t *testing.T) {
	for _, tc := range badReplies {
		t.Run(tc.name, func(t *testing.T) {
			_, cfg := newVoyageTestServer(t, replyWith(tc.data))
			p, err := NewVoyageProvider(cfg)
			if err != nil {
				t.Fatalf("NewVoyageProvider: %v", err)
			}
			result, err := p.Embed(context.Background(), []string{"a", "b", "c"}, "")
			var (
				empty   *EmptyResponseError
				invalid *VoyageInvalidIndexError
				missing *VoyageMissingEmbeddingError
			)
			if !errors.As(err, &empty) && !errors.As(err, &invalid) && !errors.As(err, &missing) {
				t.Fatalf("Embed error = %v, want a typed refusal of the reply", err)
			}
			if result != nil {
				t.Errorf("Embed returned %v with an error", result)
			}
		})
	}
}

// replyProvider returns result for every request.
// indexReplies are replies that differ in how an entry gives its index. A
// reply with refused set holds an entry without one.
var indexReplies = []struct {
	name    string
	data    string
	texts   []string
	refused bool
}{
	{"one text, missing", `{"embedding":[1]}`, []string{"a"}, true},
	{"one text, null", `{"index":null,"embedding":[1]}`, []string{"a"}, true},
	{"one text, explicit 0", `{"index":0,"embedding":[1]}`, []string{"a"}, false},
	{"several texts, first missing", `{"embedding":[1]},{"index":1,"embedding":[2]}`, []string{"a", "b"}, true},
	{"several texts, first null", `{"index":null,"embedding":[1]},{"index":1,"embedding":[2]}`, []string{"a", "b"}, true},
	{"several texts, last missing", `{"index":1,"embedding":[2]},{"embedding":[1]}`, []string{"a", "b"}, true},
	{"several texts, all missing", `{"embedding":[1]},{"embedding":[2]}`, []string{"a", "b"}, true},
	{"several texts, explicit 0", `{"index":0,"embedding":[1]},{"index":1,"embedding":[2]}`, []string{"a", "b"}, false},
}

func TestEmbed_EntryWithoutIndex(t *testing.T) {
	providers := []struct {
		name string
		make func(*testing.T, http.HandlerFunc) Provider
	}{
		{"client", func(t *testing.T, h http.HandlerFunc) Provider {
			_, url := embeddingServer(t, h)
			return newTestClient(t, url)
		}},
		{"voyage", func(t *testing.T, h http.HandlerFunc) Provider {
			_, cfg := newVoyageTestServer(t, h)
			p, err := NewVoyageProvider(cfg)
			if err != nil {
				t.Fatalf("NewVoyageProvider: %v", err)
			}
			return p
		}},
	}
	for _, provider := range providers {
		for _, tc := range indexReplies {
			t.Run(provider.name+"/"+tc.name, func(t *testing.T) {
				p := provider.make(t, func(w http.ResponseWriter, _ *http.Request) {
					if _, err := w.Write([]byte(`{"object":"list","data":[` + tc.data + `]}`)); err != nil {
						t.Errorf("write the reply: %v", err)
					}
				})
				result, err := p.Embed(context.Background(), tc.texts, "")
				if tc.refused {
					var incomplete *incompleteReplyError
					if !errors.As(err, &incomplete) {
						t.Fatalf("Embed error = %v, want an incompleteReplyError", err)
					}
					if !strings.Contains(err.Error(), "has no index") {
						t.Errorf("Embed error = %q, want it to say that an entry has no index", err)
					}
					if result != nil {
						t.Errorf("Embed returned %v with an error", result)
					}
					return
				}
				if err != nil {
					t.Fatalf("Embed: %v", err)
				}
				if len(result.Embeddings) != len(tc.texts) {
					t.Fatalf("Embed returned %d vectors for %d texts", len(result.Embeddings), len(tc.texts))
				}
				for i, vec := range result.Embeddings {
					if len(vec) != 1 || vec[0] != float32(i+1) {
						t.Errorf("Embeddings[%d] = %v, want [%d]", i, vec, i+1)
					}
				}
			})
		}
	}
}

type replyProvider struct {
	fakeProvider
	result *EmbeddingResult
}

func (p *replyProvider) Embed(context.Context, []string, string) (*EmbeddingResult, error) {
	return p.result, nil
}

// newReplyManager returns a caching Manager whose default provider answers
// with result.
func newReplyManager(t *testing.T, result *EmbeddingResult) *Manager {
	t.Helper()
	cfg := validManagerConfig()
	cfg.Provider = "reply"
	cfg.CacheEnabled = true
	cfg.CacheSize = 10
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if err := m.RegisterProvider("reply", &replyProvider{result: result}); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}
	return m
}

func TestManager_RefusesIncompleteReplyAndCachesNothing(t *testing.T) {
	batch := []string{"a", "b"}
	tests := []struct {
		name   string
		result *EmbeddingResult
		texts  []string
	}{
		{"batch short", &EmbeddingResult{Embeddings: [][]float32{{1}}}, batch},
		{"batch long", &EmbeddingResult{Embeddings: [][]float32{{1}, {2}, {3}}}, batch},
		{"batch empty vector", &EmbeddingResult{Embeddings: [][]float32{{1}, {}}}, batch},
		{"batch nil vector", &EmbeddingResult{Embeddings: [][]float32{{1}, nil}}, batch},
		{"batch nil result", nil, batch},
		{"single empty vector", &EmbeddingResult{Embeddings: [][]float32{{}}}, nil},
		{"single long", &EmbeddingResult{Embeddings: [][]float32{{1}, {2}}}, nil},
		{"single nil result", nil, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newReplyManager(t, tc.result)
			var err error
			if tc.texts != nil {
				_, err = m.EmbedBatch(context.Background(), tc.texts)
			} else {
				_, err = m.Embed(context.Background(), "a")
			}
			var empty *EmptyResponseError
			if !errors.As(err, &empty) {
				t.Fatalf("error = %v, want one that unwraps to EmptyResponseError", err)
			}
			for _, text := range batch {
				if vec, ok := m.cache.get("reply", m.config.Model, text); ok {
					t.Errorf("cache holds %v for %q after a refused reply", vec, text)
				}
			}
		})
	}
}

// TestCache_GetDuringPut reads a key while another goroutine replaces its
// vector; the race detector reports an unlocked read of the entry.
func TestCache_GetDuringPut(t *testing.T) {
	c, err := NewCache(4)
	if err != nil {
		t.Fatalf("NewCache: %v", err)
	}
	c.Put("t", "p", "m", "text", []float32{1})
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 1000 {
			c.Put("t", "p", "m", "text", []float32{1})
		}
	})
	wg.Go(func() {
		for range 1000 {
			if vec, ok := c.Get("t", "p", "m", "text"); !ok || len(vec) != 1 {
				t.Errorf("Get = %v, %v", vec, ok)
				return
			}
		}
	})
	wg.Wait()
}

func TestClient_Models_ReportsLimits(t *testing.T) {
	tests := []struct {
		name       string
		entry      string
		dimensions int
		maxTokens  int
	}{
		{"none", `{"id":"m"}`, 0, 0},
		{"dimensions and max_tokens", `{"id":"m","dimensions":768,"max_tokens":8192}`, 768, 8192},
		{"max_model_len", `{"id":"m","max_model_len":512}`, 0, 512},
		{"context_length", `{"id":"m","context_length":2048}`, 0, 2048},
		{"max_tokens first", `{"id":"m","max_tokens":100,"max_model_len":512}`, 0, 100},
		{"null", `{"id":"m","dimensions":null,"max_tokens":null}`, 0, 0},
		{"another type", `{"id":"m","dimensions":"768","max_tokens":{"input":1}}`, 0, 0},
		{"negative", `{"id":"m","dimensions":-1,"max_tokens":-1}`, 0, 0},
		{"over 32 bits", `{"id":"m","dimensions":4294967297}`, 0, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, url := embeddingServer(t, func(w http.ResponseWriter, _ *http.Request) {
				if _, err := w.Write([]byte(`{"object":"list","data":[` + tc.entry + `]}`)); err != nil {
					t.Errorf("write the reply: %v", err)
				}
			})
			models, err := newTestClient(t, url).Models(context.Background())
			if err != nil {
				t.Fatalf("Models: %v", err)
			}
			want := ModelInfo{Name: "m", Dimensions: tc.dimensions, MaxTokens: tc.maxTokens}
			if len(models) != 1 || models[0] != want {
				t.Errorf("Models = %+v, want [%+v]", models, want)
			}
		})
	}
}

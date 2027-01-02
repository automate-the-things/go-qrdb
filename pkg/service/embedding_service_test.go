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

package service

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/embedding"
)

// ---------------------------------------------------------------------------
// Mock provider
// ---------------------------------------------------------------------------

// mockProvider is a test double for EmbeddingProvider.
type mockProvider struct {
	embedFn  func(ctx context.Context, texts []string, model string) (*EmbeddingResult, error)
	modelsFn func(ctx context.Context) ([]ModelInfo, error)
	closeFn  func() error
	// defaultModel is what Embed resolves an empty model to.
	defaultModel string
}

func (m *mockProvider) DefaultModel() string { return m.defaultModel }

func (m *mockProvider) Embed(ctx context.Context, texts []string, model string) (*EmbeddingResult, error) {
	if m.embedFn != nil {
		return m.embedFn(ctx, texts, model)
	}
	embeddings := make([][]float32, len(texts))
	for i := range texts {
		embeddings[i] = []float32{float32(i+1) * 0.1}
	}
	return &EmbeddingResult{
		Embeddings: embeddings,
		Model:      model,
		Usage:      &UsageInfo{PromptTokens: len(texts), TotalTokens: len(texts)},
	}, nil
}

func (m *mockProvider) Models(ctx context.Context) ([]ModelInfo, error) {
	if m.modelsFn != nil {
		return m.modelsFn(ctx)
	}
	return []ModelInfo{{Name: "default-model"}}, nil
}

func (m *mockProvider) Close() error {
	if m.closeFn != nil {
		return m.closeFn()
	}
	return nil
}

// ---------------------------------------------------------------------------
// Mock cache
// ---------------------------------------------------------------------------

// mockCache is a simple in-memory EmbeddingCacher for testing.
type mockCache struct {
	store map[string][]float32
}

func newMockCache() *mockCache {
	return &mockCache{store: make(map[string][]float32)}
}

func (c *mockCache) Get(tenantID, provider, model, text string) ([]float32, bool) {
	v, ok := c.store[tenantID+"\x00"+provider+"\x00"+model+"\x00"+text]
	return v, ok
}

func (c *mockCache) Put(tenantID, provider, model, text string, embedding []float32) {
	c.store[tenantID+"\x00"+provider+"\x00"+model+"\x00"+text] = embedding
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// newServiceWithProvider builds a service with one named provider registered.
func newServiceWithProvider(name string, p EmbeddingProvider) EmbeddingServicer {
	svc := NewEmbeddingService(WithDefaultProvider(name))
	svc.RegisterProvider(name, p) //nolint:errcheck
	return svc
}

// newServiceWithCache builds a service with a cache and one named provider.
func newServiceWithCache(name string, p EmbeddingProvider, cache EmbeddingCacher) EmbeddingServicer {
	svc := NewEmbeddingService(
		WithDefaultProvider(name),
		WithEmbeddingCache(cache),
	)
	svc.RegisterProvider(name, p) //nolint:errcheck
	return svc
}

// ---------------------------------------------------------------------------
// Embed tests
// ---------------------------------------------------------------------------

func TestEmbeddingService_Embed_Success(t *testing.T) {
	svc := newServiceWithProvider("local", &mockProvider{})

	resp, err := svc.Embed(context.Background(), &EmbedRequest{
		Texts: []string{"hello", "world"},
		Model: "m",
	})
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(resp.Embeddings) != 2 {
		t.Fatalf("expected 2 embeddings, got %d", len(resp.Embeddings))
	}
	if resp.Cached {
		t.Error("expected Cached=false on first call")
	}
}

func TestEmbeddingService_Embed_WithCache_Miss(t *testing.T) {
	svc := newServiceWithCache("local", &mockProvider{}, newMockCache())

	resp, err := svc.Embed(context.Background(), &EmbedRequest{
		Texts: []string{"miss"},
		Model: "m",
	})
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if resp.Cached {
		t.Error("expected Cached=false on cache miss")
	}
}

func TestEmbeddingService_Embed_CacheHit(t *testing.T) {
	calls := 0
	mock := &mockProvider{
		embedFn: func(ctx context.Context, texts []string, model string) (*EmbeddingResult, error) {
			calls++
			return &EmbeddingResult{
				Embeddings: [][]float32{{0.9, 0.8}},
				Model:      model,
				Usage:      &UsageInfo{PromptTokens: 1, TotalTokens: 1},
			}, nil
		},
	}
	svc := newServiceWithCache("local", mock, newMockCache())

	req := &EmbedRequest{Texts: []string{"cached text"}, Model: "m"}

	// First call — goes to provider.
	if _, err := svc.Embed(context.Background(), req); err != nil {
		t.Fatalf("first Embed: %v", err)
	}

	// Second call — must be served from cache.
	resp, err := svc.Embed(context.Background(), req)
	if err != nil {
		t.Fatalf("second Embed: %v", err)
	}
	if !resp.Cached {
		t.Error("expected Cached=true on second call")
	}
	if calls != 1 {
		t.Errorf("expected 1 provider call, got %d", calls)
	}
}

// countingProvider returns a mockProvider whose default model is
// defaultModel and which counts its Embed calls per model it was called with.
func countingProvider(defaultModel string, calls map[string]int) *mockProvider {
	return &mockProvider{
		defaultModel: defaultModel,
		embedFn: func(_ context.Context, texts []string, model string) (*EmbeddingResult, error) {
			if model == "" {
				model = defaultModel
			}
			calls[model]++
			embeddings := make([][]float32, len(texts))
			for i := range texts {
				embeddings[i] = []float32{float32(len(model))}
			}
			return &EmbeddingResult{Embeddings: embeddings, Model: model}, nil
		},
	}
}

func TestEmbeddingService_Embed_NoModelHitsDefaultModelEntry(t *testing.T) {
	calls := map[string]int{}
	svc := newServiceWithCache("local", countingProvider("dflt", calls), newMockCache())

	if _, err := svc.Embed(context.Background(), &EmbedRequest{Texts: []string{"t"}, Model: "dflt"}); err != nil {
		t.Fatalf("default-model Embed: %v", err)
	}
	resp, err := svc.Embed(context.Background(), &EmbedRequest{Texts: []string{"t"}})
	if err != nil {
		t.Fatalf("no-model Embed: %v", err)
	}
	if !resp.Cached {
		t.Error("no-model request after a default-model request: want a cache hit")
	}
	if resp.Model != "dflt" {
		t.Errorf("Model = %q, want %q", resp.Model, "dflt")
	}
	if calls["dflt"] != 1 {
		t.Errorf("provider calls = %d, want 1", calls["dflt"])
	}
}

func TestEmbeddingService_Embed_DefaultModelHitsNoModelEntry(t *testing.T) {
	calls := map[string]int{}
	svc := newServiceWithCache("local", countingProvider("dflt", calls), newMockCache())

	if _, err := svc.Embed(context.Background(), &EmbedRequest{Texts: []string{"t"}}); err != nil {
		t.Fatalf("no-model Embed: %v", err)
	}
	resp, err := svc.Embed(context.Background(), &EmbedRequest{Texts: []string{"t"}, Model: "dflt"})
	if err != nil {
		t.Fatalf("default-model Embed: %v", err)
	}
	if !resp.Cached {
		t.Error("default-model request after a no-model request: want a cache hit")
	}
	if calls["dflt"] != 1 {
		t.Errorf("provider calls = %d, want 1", calls["dflt"])
	}
}

func TestEmbeddingService_Embed_DifferentModelsDoNotShareEntry(t *testing.T) {
	calls := map[string]int{}
	svc := newServiceWithCache("local", countingProvider("dflt", calls), newMockCache())

	for _, model := range []string{"a", "bb", "", "a", "bb", ""} {
		if _, err := svc.Embed(context.Background(), &EmbedRequest{Texts: []string{"t"}, Model: model}); err != nil {
			t.Fatalf("Embed(%q): %v", model, err)
		}
	}
	resp, err := svc.Embed(context.Background(), &EmbedRequest{Texts: []string{"t"}, Model: "bb"})
	if err != nil {
		t.Fatalf("Embed(bb): %v", err)
	}
	if got := resp.Embeddings[0][0]; got != 2 {
		t.Errorf("model bb served the embedding %v of another model", got)
	}
	for _, model := range []string{"a", "bb", "dflt"} {
		if calls[model] != 1 {
			t.Errorf("provider calls for %q = %d, want 1", model, calls[model])
		}
	}
}

func TestEmbeddingService_Embed_ProviderNotFound(t *testing.T) {
	svc := NewEmbeddingService(WithDefaultProvider("missing"))

	_, err := svc.Embed(context.Background(), &EmbedRequest{Texts: []string{"x"}, Model: "m"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var target *EmbeddingProviderNotFoundError
	if !errors.As(err, &target) {
		t.Errorf("expected EmbeddingProviderNotFoundError, got %T: %v", err, err)
	}
}

func TestEmbeddingService_Embed_DefaultProvider(t *testing.T) {
	// Register two providers; the default is "primary".
	svc := NewEmbeddingService(WithDefaultProvider("primary"))
	svc.RegisterProvider("primary", &mockProvider{}) //nolint:errcheck
	svc.RegisterProvider("other", &mockProvider{})   //nolint:errcheck

	// A request with no explicit Provider should use "primary".
	resp, err := svc.Embed(context.Background(), &EmbedRequest{
		Texts: []string{"test"},
		Model: "m",
	})
	if err != nil {
		t.Fatalf("Embed with default provider: %v", err)
	}
	if len(resp.Embeddings) != 1 {
		t.Errorf("expected 1 embedding, got %d", len(resp.Embeddings))
	}
}

func TestEmbeddingService_Embed_ExplicitProvider(t *testing.T) {
	called := ""
	makeProvider := func(name string) *mockProvider {
		return &mockProvider{
			embedFn: func(_ context.Context, texts []string, model string) (*EmbeddingResult, error) {
				called = name
				return &EmbeddingResult{
					Embeddings: [][]float32{{1.0}},
					Model:      model,
				}, nil
			},
		}
	}

	svc := NewEmbeddingService(WithDefaultProvider("a"))
	svc.RegisterProvider("a", makeProvider("a")) //nolint:errcheck
	svc.RegisterProvider("b", makeProvider("b")) //nolint:errcheck

	if _, err := svc.Embed(context.Background(), &EmbedRequest{
		Texts:    []string{"text"},
		Model:    "m",
		Provider: "b",
	}); err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if called != "b" {
		t.Errorf("expected provider 'b' to be called, got %q", called)
	}
}

func TestEmbeddingService_Embed_EmptyTexts(t *testing.T) {
	mock := &mockProvider{
		embedFn: func(_ context.Context, texts []string, model string) (*EmbeddingResult, error) {
			return nil, &EmbeddingProviderNotFoundError{Provider: "input-error"}
		},
	}
	svc := newServiceWithProvider("local", mock)

	_, err := svc.Embed(context.Background(), &EmbedRequest{Texts: []string{}, Model: "m"})
	// The provider rejects empty input; verify the error propagates.
	if err == nil {
		t.Fatal("expected error for empty texts, got nil")
	}
}

func TestEmbeddingService_Embed_Closed(t *testing.T) {
	svc := newServiceWithProvider("local", &mockProvider{})
	svc.Close() //nolint:errcheck

	_, err := svc.Embed(context.Background(), &EmbedRequest{Texts: []string{"x"}, Model: "m"})
	if err == nil {
		t.Fatal("expected EmbeddingServiceClosedError, got nil")
	}
	var target *EmbeddingServiceClosedError
	if !errors.As(err, &target) {
		t.Errorf("expected EmbeddingServiceClosedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// BatchEmbed tests
// ---------------------------------------------------------------------------

func TestEmbeddingService_BatchEmbed_Success(t *testing.T) {
	texts := make([]string, 10)
	for i := range texts {
		texts[i] = "text"
	}

	svc := newServiceWithProvider("local", &mockProvider{})

	resp, err := svc.BatchEmbed(context.Background(), &BatchEmbedRequest{
		Texts: texts,
		Model: "m",
	})
	if err != nil {
		t.Fatalf("BatchEmbed: %v", err)
	}
	if len(resp.Embeddings) != 10 {
		t.Fatalf("expected 10 embeddings, got %d", len(resp.Embeddings))
	}
}

func TestEmbeddingService_BatchEmbed_CustomBatchSize(t *testing.T) {
	calls := 0
	mock := &mockProvider{
		embedFn: func(_ context.Context, texts []string, model string) (*EmbeddingResult, error) {
			calls++
			embeddings := make([][]float32, len(texts))
			for i := range texts {
				embeddings[i] = []float32{float32(i)}
			}
			return &EmbeddingResult{
				Embeddings: embeddings,
				Model:      model,
				Usage:      &UsageInfo{PromptTokens: len(texts), TotalTokens: len(texts)},
			}, nil
		},
	}
	svc := newServiceWithProvider("local", mock)

	resp, err := svc.BatchEmbed(context.Background(), &BatchEmbedRequest{
		Texts:     make([]string, 9),
		Model:     "m",
		BatchSize: 3, // 9 texts / 3 per batch = 3 provider calls
	})
	if err != nil {
		t.Fatalf("BatchEmbed: %v", err)
	}
	if len(resp.Embeddings) != 9 {
		t.Fatalf("expected 9 embeddings, got %d", len(resp.Embeddings))
	}
	if calls != 3 {
		t.Errorf("expected 3 provider calls with BatchSize=3, got %d", calls)
	}
}

// TestEmbeddingService_BatchEmbed_OversizeSplitsNotRefused pins the
// documented batch_size contract: a request larger than the limit is split
// into provider calls of at most batch_size texts and aggregated in input
// order, never refused.
func TestEmbeddingService_BatchEmbed_OversizeSplitsNotRefused(t *testing.T) {
	cases := []struct {
		name      string
		texts     int
		batchSize int
		limit     int
	}{
		{name: "default batch size", texts: 2*defaultBatchSize + 1, batchSize: 0, limit: defaultBatchSize},
		{name: "batch size 2", texts: 5, batchSize: 2, limit: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var callLens []int
			mock := &mockProvider{
				embedFn: func(_ context.Context, texts []string, model string) (*EmbeddingResult, error) {
					callLens = append(callLens, len(texts))
					if len(texts) > tc.limit {
						t.Errorf("provider call with %d texts exceeds limit %d", len(texts), tc.limit)
					}
					embeddings := make([][]float32, len(texts))
					for i, text := range texts {
						n, err := strconv.Atoi(strings.TrimPrefix(text, "t"))
						if err != nil {
							return nil, err
						}
						embeddings[i] = []float32{float32(n)}
					}
					return &EmbeddingResult{Embeddings: embeddings, Model: model}, nil
				},
			}
			svc := newServiceWithProvider("local", mock)

			texts := make([]string, tc.texts)
			for i := range texts {
				texts[i] = "t" + strconv.Itoa(i)
			}
			resp, err := svc.BatchEmbed(context.Background(), &BatchEmbedRequest{
				Texts:     texts,
				Model:     "m",
				BatchSize: tc.batchSize,
			})
			if err != nil {
				t.Fatalf("BatchEmbed: %v", err)
			}
			if len(resp.Embeddings) != tc.texts {
				t.Fatalf("expected %d embeddings, got %d", tc.texts, len(resp.Embeddings))
			}
			for i, emb := range resp.Embeddings {
				if len(emb) != 1 || emb[0] != float32(i) {
					t.Fatalf("embedding %d = %v, want [%d] (input order lost)", i, emb, i)
				}
			}
			wantCalls := (tc.texts + tc.limit - 1) / tc.limit
			if len(callLens) != wantCalls {
				t.Errorf("provider calls = %v, want %d calls", callLens, wantCalls)
			}
		})
	}
}

func TestEmbeddingService_BatchEmbed_Closed(t *testing.T) {
	svc := newServiceWithProvider("local", &mockProvider{})
	svc.Close() //nolint:errcheck

	_, err := svc.BatchEmbed(context.Background(), &BatchEmbedRequest{
		Texts: []string{"x"},
		Model: "m",
	})
	if err == nil {
		t.Fatal("expected EmbeddingServiceClosedError, got nil")
	}
	var target *EmbeddingServiceClosedError
	if !errors.As(err, &target) {
		t.Errorf("expected EmbeddingServiceClosedError, got %T: %v", err, err)
	}
}

func TestEmbeddingService_BatchEmbed_AggregatesUsage(t *testing.T) {
	mock := &mockProvider{
		embedFn: func(_ context.Context, texts []string, model string) (*EmbeddingResult, error) {
			embeddings := make([][]float32, len(texts))
			for i := range texts {
				embeddings[i] = []float32{0.1}
			}
			return &EmbeddingResult{
				Embeddings: embeddings,
				Model:      model,
				Usage:      &UsageInfo{PromptTokens: len(texts) * 10, TotalTokens: len(texts) * 10},
			}, nil
		},
	}
	svc := newServiceWithProvider("local", mock)

	resp, err := svc.BatchEmbed(context.Background(), &BatchEmbedRequest{
		Texts:     make([]string, 4),
		Model:     "m",
		BatchSize: 2,
	})
	if err != nil {
		t.Fatalf("BatchEmbed: %v", err)
	}
	// 2 batches x 2 texts x 10 tokens = 40 total tokens.
	if resp.TotalUsage.TotalTokens != 40 {
		t.Errorf("expected TotalTokens=40, got %d", resp.TotalUsage.TotalTokens)
	}
}

// ---------------------------------------------------------------------------
// ListModels tests
// ---------------------------------------------------------------------------

func TestEmbeddingService_ListModels_Success(t *testing.T) {
	mock := &mockProvider{
		modelsFn: func(_ context.Context) ([]ModelInfo, error) {
			return []ModelInfo{
				{Name: "text-embedding-3-small"},
				{Name: "text-embedding-3-large"},
			}, nil
		},
	}
	svc := newServiceWithProvider("openai", mock)

	resp, err := svc.ListModels(context.Background(), &ListEmbeddingModelsRequest{})
	if err != nil {
		t.Fatalf("ListModels: %v", err)
	}
	if len(resp.Models) != 2 {
		t.Fatalf("expected 2 models, got %d", len(resp.Models))
	}
}

func TestEmbeddingService_ListModels_ProviderNotFound(t *testing.T) {
	svc := NewEmbeddingService(WithDefaultProvider("missing"))

	_, err := svc.ListModels(context.Background(), &ListEmbeddingModelsRequest{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var target *EmbeddingProviderNotFoundError
	if !errors.As(err, &target) {
		t.Errorf("expected EmbeddingProviderNotFoundError, got %T: %v", err, err)
	}
}

func TestEmbeddingService_ListModels_Closed(t *testing.T) {
	svc := newServiceWithProvider("local", &mockProvider{})
	svc.Close() //nolint:errcheck

	_, err := svc.ListModels(context.Background(), &ListEmbeddingModelsRequest{})
	if err == nil {
		t.Fatal("expected EmbeddingServiceClosedError, got nil")
	}
	var target *EmbeddingServiceClosedError
	if !errors.As(err, &target) {
		t.Errorf("expected EmbeddingServiceClosedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// RegisterProvider tests
// ---------------------------------------------------------------------------

func TestEmbeddingService_RegisterProvider_Success(t *testing.T) {
	svc := NewEmbeddingService()

	if err := svc.RegisterProvider("local", &mockProvider{}); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}
}

func TestEmbeddingService_RegisterProvider_Duplicate(t *testing.T) {
	svc := NewEmbeddingService()
	svc.RegisterProvider("local", &mockProvider{}) //nolint:errcheck

	err := svc.RegisterProvider("local", &mockProvider{})
	if err == nil {
		t.Fatal("expected error for duplicate provider, got nil")
	}
	var target *EmbeddingProviderRegistrationError
	if !errors.As(err, &target) {
		t.Errorf("expected EmbeddingProviderRegistrationError, got %T: %v", err, err)
	}
	if target.Provider != "local" {
		t.Errorf("expected Provider=%q, got %q", "local", target.Provider)
	}
}

// ---------------------------------------------------------------------------
// DeregisterProvider tests
// ---------------------------------------------------------------------------

func TestEmbeddingService_DeregisterProvider_Success(t *testing.T) {
	svc := NewEmbeddingService()
	svc.RegisterProvider("local", &mockProvider{}) //nolint:errcheck

	if err := svc.DeregisterProvider("local"); err != nil {
		t.Fatalf("DeregisterProvider: %v", err)
	}

	// The provider must no longer be usable.
	_, err := svc.Embed(context.Background(), &EmbedRequest{
		Texts:    []string{"x"},
		Model:    "m",
		Provider: "local",
	})
	if err == nil {
		t.Fatal("expected error after deregistration, got nil")
	}
}

func TestEmbeddingService_DeregisterProvider_NotFound(t *testing.T) {
	svc := NewEmbeddingService()

	err := svc.DeregisterProvider("ghost")
	if err == nil {
		t.Fatal("expected EmbeddingProviderNotFoundError, got nil")
	}
	var target *EmbeddingProviderNotFoundError
	if !errors.As(err, &target) {
		t.Errorf("expected EmbeddingProviderNotFoundError, got %T: %v", err, err)
	}
	if target.Provider != "ghost" {
		t.Errorf("expected Provider=%q, got %q", "ghost", target.Provider)
	}
}

// ---------------------------------------------------------------------------
// Close tests
// ---------------------------------------------------------------------------

func TestEmbeddingService_Close_Idempotent(t *testing.T) {
	svc := newServiceWithProvider("local", &mockProvider{})

	if err := svc.Close(); err != nil {
		t.Errorf("first Close: %v", err)
	}
	if err := svc.Close(); err != nil {
		t.Errorf("second Close (idempotent): %v", err)
	}
}

func TestEmbeddingService_Close_PropagatesProviderErrors(t *testing.T) {
	closeErr := errors.New("provider close failed")
	mock := &mockProvider{
		closeFn: func() error { return closeErr },
	}
	svc := newServiceWithProvider("local", mock)

	err := svc.Close()
	if err == nil {
		t.Fatal("expected error from provider Close, got nil")
	}
	var target *EmbeddingCloseError
	if !errors.As(err, &target) {
		t.Errorf("expected EmbeddingCloseError, got %T: %v", err, err)
	}
}

// fixedVectorProvider answers every text with vec and counts its calls.
func fixedVectorProvider(vec []float32, calls *int) *mockProvider {
	return &mockProvider{
		embedFn: func(_ context.Context, texts []string, model string) (*EmbeddingResult, error) {
			*calls++
			out := make([][]float32, len(texts))
			for i := range texts {
				out[i] = vec
			}
			return &EmbeddingResult{Embeddings: out, Model: model}, nil
		},
	}
}

// A provider registered again under the same name must not answer from the
// vectors its predecessor left in the cache.
func TestEmbeddingService_ReRegisteredProvider_DoesNotServeThePredecessorsCache(t *testing.T) {
	ctx := context.Background()
	var oldCalls, newCalls int
	svc := newServiceWithCache("local", fixedVectorProvider([]float32{1, 1}, &oldCalls), newMockCache())
	req := &EmbedRequest{Texts: []string{"same text"}, Model: "m"}

	first, err := svc.Embed(ctx, req)
	if err != nil {
		t.Fatalf("first Embed: %v", err)
	}
	if first.Cached || first.Embeddings[0][0] != 1 {
		t.Fatalf("first Embed = %v cached=%v, want the old provider's [1 1] uncached", first.Embeddings, first.Cached)
	}

	if err := svc.DeregisterProvider("local"); err != nil {
		t.Fatalf("DeregisterProvider: %v", err)
	}
	if err := svc.RegisterProvider("local", fixedVectorProvider([]float32{2, 2}, &newCalls)); err != nil {
		t.Fatalf("RegisterProvider again: %v", err)
	}

	second, err := svc.Embed(ctx, req)
	if err != nil {
		t.Fatalf("second Embed: %v", err)
	}
	if second.Cached {
		t.Fatal("second Embed was served from the cache the old provider filled")
	}
	if len(second.Embeddings) != 1 || second.Embeddings[0][0] != 2 || second.Embeddings[0][1] != 2 {
		t.Fatalf("second Embed = %v, want the new provider's [2 2]", second.Embeddings)
	}
	if oldCalls != 1 || newCalls != 1 {
		t.Fatalf("provider calls old=%d new=%d, want 1 and 1", oldCalls, newCalls)
	}

	// The new registration's entries are cached as usual.
	third, err := svc.Embed(ctx, req)
	if err != nil {
		t.Fatalf("third Embed: %v", err)
	}
	if !third.Cached || third.Embeddings[0][0] != 2 || newCalls != 1 {
		t.Fatalf("third Embed = %v cached=%v newCalls=%d, want cached [2 2] and no new call", third.Embeddings, third.Cached, newCalls)
	}
}

// A service rebuilt over a cache another service filled must not answer its
// own provider's request from the vectors the other service's provider of the
// same name stored: registration numbers are unique for the process, not per
// service, so the two registrations never share a cache key.
func TestEmbeddingService_SharedCache_NewServiceDoesNotServeAnotherServicesProvider(t *testing.T) {
	ctx := context.Background()
	cache := newMockCache()
	var aCalls, bCalls int
	req := &EmbedRequest{Texts: []string{"same text"}, Model: "m"}

	a := newServiceWithCache("p", fixedVectorProvider([]float32{1, 1}, &aCalls), cache)
	if _, err := a.Embed(ctx, req); err != nil {
		t.Fatalf("service A Embed: %v", err)
	}

	b := newServiceWithCache("p", fixedVectorProvider([]float32{2, 2}, &bCalls), cache)
	got, err := b.Embed(ctx, req)
	if err != nil {
		t.Fatalf("service B Embed: %v", err)
	}
	if got.Cached || bCalls != 1 {
		t.Fatalf("service B Embed cached=%v calls=%d, want its own provider called once", got.Cached, bCalls)
	}
	if len(got.Embeddings) != 1 || got.Embeddings[0][0] != 2 || got.Embeddings[0][1] != 2 {
		t.Fatalf("service B Embed = %v, want its provider's [2 2]", got.Embeddings)
	}
}

// badResults are provider results for a two-text request that do not hold
// exactly one non-empty vector for each text.
var badResults = []struct {
	name   string
	result *EmbeddingResult
}{
	{"short", &EmbeddingResult{Embeddings: [][]float32{{1}}}},
	{"long", &EmbeddingResult{Embeddings: [][]float32{{1}, {2}, {3}}}},
	{"none", &EmbeddingResult{}},
	{"empty vector", &EmbeddingResult{Embeddings: [][]float32{{1}, {}}}},
	{"nil vector", &EmbeddingResult{Embeddings: [][]float32{nil, {2}}}},
	{"nil result", nil},
}

func TestEmbeddingService_RefusesIncompleteResultAndCachesNothing(t *testing.T) {
	texts := []string{"a", "b"}
	calls := map[string]func(EmbeddingServicer) error{
		"Embed": func(svc EmbeddingServicer) error {
			_, err := svc.Embed(context.Background(), &EmbedRequest{Texts: texts})
			return err
		},
		"BatchEmbed": func(svc EmbeddingServicer) error {
			_, err := svc.BatchEmbed(context.Background(), &BatchEmbedRequest{Texts: texts})
			return err
		},
	}
	for callName, call := range calls {
		for _, tc := range badResults {
			t.Run(callName+"/"+tc.name, func(t *testing.T) {
				cache := newMockCache()
				provider := &mockProvider{embedFn: func(context.Context, []string, string) (*EmbeddingResult, error) {
					return tc.result, nil
				}}
				err := call(newServiceWithCache("p", provider, cache))
				var empty *embedding.EmptyResponseError
				if !errors.As(err, &empty) {
					t.Fatalf("error = %v, want one that unwraps to EmptyResponseError", err)
				}
				const prefix = "service: embedding provider returned an incomplete result: "
				if msg := err.Error(); len(msg) <= len(prefix) || msg[:len(prefix)] != prefix {
					t.Errorf("error text = %q, want %q and a reason", msg, prefix)
				}
				if len(cache.store) != 0 {
					t.Errorf("the cache holds %v after a refused reply", cache.store)
				}
			})
		}
	}
}

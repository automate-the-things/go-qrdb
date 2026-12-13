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
	"testing"
)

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

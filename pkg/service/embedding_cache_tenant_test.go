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

package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/embedding"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestEmbeddingService_Cache_TenantIsolated proves, over the production
// embedding.Cache, that the cached flag is no cross-tenant oracle (#2014,
// ruling 1350): text tenant A embedded is a miss for tenant B, which goes to
// the provider, and A's own repeat is still a hit. The embedding cache is
// node-local and the service is built the same way standalone and in a raft
// cluster (pkg/server/lifecycle/embedding_rag.go), so this one path covers
// both modes.
func TestEmbeddingService_Cache_TenantIsolated(t *testing.T) {
	cache, err := embedding.NewCache(16)
	require.NoError(t, err)

	calls := 0
	provider := &mockProvider{
		embedFn: func(_ context.Context, texts []string, model string) (*EmbeddingResult, error) {
			calls++
			out := make([][]float32, len(texts))
			for i := range texts {
				out[i] = []float32{float32(calls), 0.5}
			}
			return &EmbeddingResult{Embeddings: out, Model: model}, nil
		},
	}
	svc := newServiceWithCache("local", provider, cache)

	ctxA := tenant.WithTenantID(context.Background(), "tenant-a")
	ctxB := tenant.WithTenantID(context.Background(), "tenant-b")
	req := &EmbedRequest{Texts: []string{"tenant a private text"}, Model: "m"}

	first, err := svc.Embed(ctxA, req)
	require.NoError(t, err)
	require.False(t, first.Cached, "tenant A first embed: want a miss")

	other, err := svc.Embed(ctxB, req)
	require.NoError(t, err)
	require.False(t, other.Cached, "tenant B saw tenant A's entry: the cached flag leaks across tenants")
	require.Equal(t, 2, calls, "tenant B must be served by the provider, not tenant A's entry")

	again, err := svc.Embed(ctxA, req)
	require.NoError(t, err)
	require.True(t, again.Cached, "tenant A repeat: want a hit on its own entry")
	require.Equal(t, first.Embeddings, again.Embeddings)
	require.Equal(t, 2, calls)

	// BatchEmbed shares the path: tenant C misses on the same text.
	ctxC := tenant.WithTenantID(context.Background(), "tenant-c")
	_, err = svc.BatchEmbed(ctxC, &BatchEmbedRequest{Texts: req.Texts, Model: "m"})
	require.NoError(t, err)
	require.Equal(t, 3, calls, "tenant C batch was served from another tenant's entry")
}

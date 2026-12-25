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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/embedding"
)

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

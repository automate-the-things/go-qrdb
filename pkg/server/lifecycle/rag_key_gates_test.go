// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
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

//go:build qrdb_vector

package lifecycle

import (
	"context"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/ragkey"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// scanRecorder is a registry whose one KV service records the prefixes it is
// asked to scan.
type scanRecorder struct {
	service.Registry
	service.KVServicer
	prefixes []string
}

func (r *scanRecorder) KVService(string, string) (service.KVServicer, error) { return r, nil }

func (r *scanRecorder) Scan(_ context.Context, prefix string) (map[string][]byte, error) {
	r.prefixes = append(r.prefixes, prefix)
	return nil, nil
}

// unusedVectors stands for a configured vector service no call reaches.
type unusedVectors struct{ service.VectorServicer }

// The node's RAG service lists documents under the key layout its host's
// cluster is ready for.
func TestBuildEmbeddingAndRAG_KeyLayoutFollowsTheHost(t *testing.T) {
	active := map[feature.Feature]bool{featuregate.RAGKeyMembers: true}
	others := map[feature.Feature]bool{featuregate.IndexNameRangesRebuild: true}
	for name, tc := range map[string]struct {
		host service.Host
		want ragkey.Layout
	}{
		"no host":                {nil, ragkey.Members},
		"standalone":             {newStandaloneHost(), ragkey.Members},
		"cluster, active":        {gatedHost{enabled: active}, ragkey.Members},
		"cluster, not active":    {gatedHost{enabled: others}, ragkey.Colon},
		"cluster without a gate": {&membershipHost{}, ragkey.Colon},
	} {
		t.Run(name, func(t *testing.T) {
			_, svc, err := buildEmbeddingAndRAG(
				qrdbconfig.EmbeddingConfig{Providers: []qrdbconfig.EmbeddingProviderConfig{{Name: "p", BaseURL: "http://127.0.0.1:1", Model: "m"}}},
				qrdbconfig.RAGConfig{}, unusedVectors{}, nil, tc.host, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatalf("buildEmbeddingAndRAG: %v", err)
			}
			rec := &scanRecorder{}
			svc.(service.RAGRegistryBinder).BindRegistry(rec)
			ctx := tenant.WithDatabase(tenant.WithTenantID(t.Context(), "acme"), "app")
			if _, err := svc.ListDocuments(ctx, &service.ListRAGDocumentsRequest{Namespace: "kb"}); err != nil {
				t.Fatalf("ListDocuments: %v", err)
			}
			if want := tc.want.NamespacePrefix("kb"); len(rec.prefixes) != 1 || rec.prefixes[0] != want {
				t.Errorf("scanned %q, want %q", rec.prefixes, want)
			}
		})
	}
}

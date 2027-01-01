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

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/tenantseal"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// A tenant that seals after the caller was authorized is refused where its
// service is resolved. Every resolver tells the reason to the caller whose
// certificate names that tenant, and to no other caller.
func TestResolvers_TenantSealedReason(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0",
		WithServiceRegistry(&errServiceRegistry{err: tenantseal.Sealed("vault", &service.BarrierSealedError{TenantID: "vault"})}))
	scoped := tenant.WithTenantID(context.Background(), "vault")
	resolvers := map[string]func(http.ResponseWriter, context.Context) bool{
		"kv": func(w http.ResponseWriter, ctx context.Context) bool {
			return s.kvSvcFor(w, ctx) == nil
		},
		"mvcc": func(w http.ResponseWriter, ctx context.Context) bool {
			return s.mvccSvcFor(w, ctx) == nil
		},
		"tx": func(w http.ResponseWriter, ctx context.Context) bool {
			return s.txSvcFor(w, ctx) == nil
		},
		"batch": func(w http.ResponseWriter, ctx context.Context) bool {
			return s.batchSvcFor(w, ctx) == nil
		},
		"watch": func(w http.ResponseWriter, ctx context.Context) bool {
			return s.watchSvcFor(w, ctx) == nil
		},
		"lease": func(w http.ResponseWriter, ctx context.Context) bool {
			return s.leaseSvcFor(w, ctx) == nil
		},
		"index": func(w http.ResponseWriter, ctx context.Context) bool {
			return s.indexSvcFor(w, ctx) == nil
		},
		"ts": func(w http.ResponseWriter, ctx context.Context) bool {
			return s.tsSvcFor(w, ctx) == nil
		},
		"vector": func(w http.ResponseWriter, ctx context.Context) bool {
			return s.vectorSvcFor(w, ctx) == nil
		},
		"lock": func(w http.ResponseWriter, ctx context.Context) bool {
			return s.lockSvcFor(w, ctx) == nil
		},
		"collection": func(w http.ResponseWriter, ctx context.Context) bool {
			return s.collectionSvcFor(w, ctx, "db") == nil
		},
	}
	callers := []struct {
		name string
		ctx  context.Context
		want string
	}{
		{"certificate of the tenant", tenantseal.WithCertificateTenant(scoped, "vault"), replicaforward.ReasonTenantSealed},
		{"certificate of another tenant", tenantseal.WithCertificateTenant(scoped, "acme"), ""},
		{"no certificate", scoped, ""},
	}
	for name, resolve := range resolvers {
		for _, caller := range callers {
			t.Run(name+"/"+caller.name, func(t *testing.T) {
				rec := httptest.NewRecorder()
				if !resolve(rec, caller.ctx) {
					t.Fatal("a sealed tenant resolved to a service")
				}
				assertStatus(t, rec, http.StatusServiceUnavailable)
				told := strings.Contains(rec.Body.String(), replicaforward.ReasonTenantSealed)
				if told != (caller.want != "") {
					t.Fatalf("answer %s, want reason %q", rec.Body, caller.want)
				}
			})
		}
	}
}

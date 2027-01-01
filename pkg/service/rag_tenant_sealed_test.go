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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/tenantseal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// sealedTenantRegistry refuses every call for a tenant whose barrier is sealed.
type sealedTenantRegistry struct{ Registry }

func (sealedTenantRegistry) KVService(tenantID, _ string) (KVServicer, error) {
	return nil, tenantseal.Sealed(tenantID, &BarrierSealedError{TenantID: tenantID})
}

func (sealedTenantRegistry) VectorService(tenantID, _ string) (VectorService, error) {
	return nil, tenantseal.Sealed(tenantID, &BarrierSealedError{TenantID: tenantID})
}

// A RAG call for a sealed tenant tells the reason to the caller whose
// certificate names that tenant, and to no other caller.
func TestRAGBinding_TenantSealedReason(t *testing.T) {
	b := NewRAGBinding()
	b.Bind(sealedTenantRegistry{})
	scoped := tenant.WithTenantID(context.Background(), "vault")
	resolvers := map[string]func(context.Context) error{
		"kv": func(ctx context.Context) error {
			_, err := b.KV(ctx)
			return err
		},
		"vector": func(ctx context.Context) error {
			_, err := b.Vector(ctx)
			return err
		},
	}
	callers := []struct {
		name string
		ctx  context.Context
		told bool
	}{
		{"certificate of the tenant", tenantseal.WithCertificateTenant(scoped, "vault"), true},
		{"certificate of another tenant", tenantseal.WithCertificateTenant(scoped, "acme"), false},
		{"no certificate", scoped, false},
	}
	for name, resolve := range resolvers {
		for _, caller := range callers {
			t.Run(name+"/"+caller.name, func(t *testing.T) {
				err := resolve(caller.ctx)
				var sealed *BarrierSealedError
				if !errors.As(err, &sealed) {
					t.Fatalf("resolve = %v, want *BarrierSealedError", err)
				}
				if told := tenantseal.Told(err); told != caller.told {
					t.Fatalf("told = %v, want %v", told, caller.told)
				}
			})
		}
	}
}

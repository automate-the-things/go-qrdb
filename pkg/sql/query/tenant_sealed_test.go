//go:build qrdb_sql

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

package query

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/tenantseal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A statement for a sealed tenant tells the reason to the caller whose
// certificate names that tenant, and to no other caller.
func TestExecute_TenantSealedReason(t *testing.T) {
	reg := &mockRegistry{
		kvServiceFn: func(tenantID, _ string) (service.KVServicer, error) {
			return nil, tenantseal.Sealed(tenantID, &service.BarrierSealedError{TenantID: tenantID})
		},
	}
	svc := NewService(newMockKV(), &mockDB{getFn: ownedKV("vault")}, WithRegistry(reg))
	scoped := authedContext("vault")
	callers := []struct {
		name string
		ctx  context.Context
		told bool
	}{
		{"certificate of the tenant", tenantseal.WithCertificateTenant(scoped, "vault"), true},
		{"certificate of another tenant", tenantseal.WithCertificateTenant(scoped, "acme"), false},
		{"no certificate", scoped, false},
	}
	for _, caller := range callers {
		t.Run(caller.name, func(t *testing.T) {
			_, err := svc.Execute(caller.ctx, "testdb", "SELECT 1")
			var sealed *service.BarrierSealedError
			if !errors.As(err, &sealed) {
				t.Fatalf("Execute = %v, want *service.BarrierSealedError", err)
			}
			if told := tenantseal.Told(err); told != caller.told {
				t.Fatalf("told = %v, want %v", told, caller.told)
			}
		})
	}
}

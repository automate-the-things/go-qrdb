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

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/tenantseal"
	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// reasonFor returns the reason the caller of ctx is told when the registry
// refuses its KV service.
func reasonFor(ctx context.Context, t *testing.T, r *restServiceRegistry, tenantID, db string) string {
	t.Helper()
	_, err := tenantseal.Resolve(ctx, r.KVService, tenantID, db)
	var sealed *service.BarrierSealedError
	if !errors.As(err, &sealed) {
		t.Fatalf("KVService = %v, want *service.BarrierSealedError", err)
	}
	if got := errclass.Classify(err); got != errclass.Unavailable {
		t.Fatalf("Classify() = %v, want Unavailable", got)
	}
	reason, _, _ := errclass.Refusal(err)
	return reason
}

// The registry refuses a tenant whose barrier is sealed, and the caller whose
// certificate names that tenant is told so. No other caller is.
func TestRegistry_TenantSealedReason(t *testing.T) {
	barriers := newEnforcerRegistry(t)
	if err := barriers.SealTenant("acme"); err != nil {
		t.Fatal(err)
	}
	r := &restServiceRegistry{barrierReg: barriers, systemTenant: "system"}
	bg := context.Background()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want string
	}{
		{"certificate of the tenant", tenantseal.WithCertificateTenant(bg, "acme"), replicaforward.ReasonTenantSealed},
		{"certificate of another tenant", tenantseal.WithCertificateTenant(bg, "vault"), ""},
		{"no certificate", bg, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := reasonFor(tc.ctx, t, r, "acme", "mydb"); got != tc.want {
				t.Fatalf("reason = %q, want %q", got, tc.want)
			}
		})
	}
}

// A refusal that does not rest on the tenant's own barrier carries no reason:
// the seal of one database, and the cluster's seal record.
func TestRegistry_TenantSealedReasonOnlyForTheTenantsBarrier(t *testing.T) {
	own := tenantseal.WithCertificateTenant(context.Background(), "acme")

	t.Run("one sealed database", func(t *testing.T) {
		r, db := newSealedDatabaseRegistry(t, "acme", "vaultdb")
		db.SetStatus(database.StatusSealed)
		if got := reasonFor(own, t, r, "acme", "vaultdb"); got != "" {
			t.Fatalf("reason = %q, want none", got)
		}
	})
	t.Run("the cluster record", func(t *testing.T) {
		cs := newTestClusterSeal()
		cs.Put(clusterseal.Record{Barrier: clusterseal.TenantBarrier("acme"), Epoch: 1, Sealed: true})
		r := &restServiceRegistry{barrierReg: newEnforcerRegistry(t), systemTenant: "system", clusterSeal: cs}
		if got := reasonFor(own, t, r, "acme", "mydb"); got != "" {
			t.Fatalf("reason = %q, want none", got)
		}
	})
}

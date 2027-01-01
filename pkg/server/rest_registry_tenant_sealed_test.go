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
	"time"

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

// The seal of one database does not seal its tenant, so its refusal carries no
// reason.
func TestRegistry_TenantSealedReasonNotForOneDatabase(t *testing.T) {
	own := tenantseal.WithCertificateTenant(context.Background(), "acme")
	r, db := newSealedDatabaseRegistry(t, "acme", "vaultdb")
	db.SetStatus(database.StatusSealed)
	if got := reasonFor(own, t, r, "acme", "vaultdb"); got != "" {
		t.Fatalf("reason = %q, want none", got)
	}
}

// unwipedEnforcer leaves a sealed tenant's barrier open on this node: the
// window between a read of its sealed record and the wipe of its key.
type unwipedEnforcer struct{ *SealEnforcer }

func (unwipedEnforcer) SealTenant(context.Context, string) error { return nil }

// stepClock is a clusterseal.Clock that a test moves by hand.
type stepClock struct{ now time.Time }

func (c *stepClock) Now() time.Time                         { return c.now }
func (c *stepClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// The cluster's seal record refuses its tenant on a node that still holds the
// key. The caller whose certificate names the tenant is told that it is sealed
// only where the record was read and says so.
func TestRegistry_TenantSealedReasonOfTheClusterRecord(t *testing.T) {
	acme := clusterseal.TenantBarrier("acme")
	read := func(m *clusterseal.Monitor) { m.Run(cancelledCtx()) }
	own := tenantseal.WithCertificateTenant(context.Background(), "acme")
	other := tenantseal.WithCertificateTenant(context.Background(), "vault")

	for _, tc := range []struct {
		name  string
		setup func(*reunsealKV, *clusterseal.Monitor, *stepClock)
		want  string
	}{
		{"read and sealed", func(_ *reunsealKV, m *clusterseal.Monitor, _ *stepClock) {
			read(m)
		}, replicaforward.ReasonTenantSealed},
		{"unread", func(*reunsealKV, *clusterseal.Monitor, *stepClock) {}, ""},
		{"unreadable", func(kv *reunsealKV, m *clusterseal.Monitor, _ *stepClock) {
			kv.m[clusterseal.RecordsPrefix+string(acme)] = []byte("{")
			read(m)
		}, ""},
		{"read before the node was cut off", func(_ *reunsealKV, m *clusterseal.Monitor, clock *stepClock) {
			read(m)
			clock.now = clock.now.Add(2 * clusterseal.DefaultLease)
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := &reunsealKV{m: map[string][]byte{}}
			clock := &stepClock{now: time.Now()}
			barriers := newEnforcerRegistry(t)
			monitor := func(self string) *clusterseal.Monitor {
				m, err := clusterseal.NewMonitor(clusterseal.Config{
					KV: kv, Gate: reunsealGate{}, Enforcer: unwipedEnforcer{&SealEnforcer{Barriers: barriers}},
					Self: self, Clock: clock,
					Members: func(context.Context) ([]string, error) { return []string{"1", "2"}, nil },
				})
				if err != nil {
					t.Fatal(err)
				}
				return m
			}
			// Another node records the seal; this one reads it, or does not.
			if _, err := monitor("2").Seal(context.Background(), acme, clusterseal.Principal{Name: "admin", Tenant: "acme"}); err != nil {
				t.Fatal(err)
			}
			here := monitor("1")
			tc.setup(kv, here, clock)
			if tb, err := barriers.GetTenant("acme"); err != nil || tb.IsSealed() {
				t.Fatalf("precondition: the tenant's barrier is open here (sealed here or %v)", err)
			}

			r := &restServiceRegistry{barrierReg: barriers, systemTenant: "system", clusterSeal: here}
			if got := reasonFor(own, t, r, "acme", "mydb"); got != tc.want {
				t.Fatalf("reason = %q, want %q", got, tc.want)
			}
			for name, ctx := range map[string]context.Context{"another tenant's certificate": other, "no certificate": context.Background()} {
				if got := reasonFor(ctx, t, r, "acme", "mydb"); got != "" {
					t.Fatalf("%s: reason = %q, want none", name, got)
				}
			}
		})
	}
}

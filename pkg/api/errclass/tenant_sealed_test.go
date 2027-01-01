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

package errclass

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/tenantseal"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// The refusal of a sealed tenant carries TENANT_SEALED, whether it was refused
// at authentication, at the store or at the service registry, to the caller
// whose certificate names that tenant. Every other caller gets the same class
// and no reason.
func TestRefusal_TenantSealed(t *testing.T) {
	refusals := map[string]func(ctx context.Context) error{
		"at authentication": func(ctx context.Context) error {
			return &authmw.StoreUnavailableError{Err: tenantseal.ForCaller(ctx, "vault", tenant.ErrTenantSealed)}
		},
		"at the store": func(ctx context.Context) error {
			return &wrappedError{tenantseal.ForCaller(ctx, "vault", tenant.ErrTenantSealed)}
		},
		"at the service registry": func(ctx context.Context) error {
			_, err := tenantseal.Resolve(ctx, func(tenantID, _ string) (service.KVServicer, error) {
				return nil, tenantseal.Sealed(tenantID, &service.BarrierSealedError{TenantID: tenantID})
			}, "vault", "app")
			return err
		},
	}
	callers := []struct {
		name string
		ctx  context.Context
		want string
	}{
		{"certificate of the tenant", tenantseal.WithCertificateTenant(context.Background(), "vault"), replicaforward.ReasonTenantSealed},
		{"certificate of another tenant", tenantseal.WithCertificateTenant(context.Background(), "acme"), ""},
		{"no certificate", context.Background(), ""},
	}
	for at, refuse := range refusals {
		for _, caller := range callers {
			t.Run(at+"/"+caller.name, func(t *testing.T) {
				err := refuse(caller.ctx)
				reason, md, ok := Refusal(err)
				if reason != caller.want || ok != (caller.want != "") || len(md) != 0 {
					t.Fatalf("Refusal() = %q, %v, %v; want %q and no metadata", reason, md, ok, caller.want)
				}
				if got := Classify(err); got != Unavailable {
					t.Fatalf("Classify() = %v, want Unavailable", got)
				}
			})
		}
	}
}

// A sealed tenant inside a refusal of another kind is not that refusal's
// reason: a decision the audit sink could not record, and an error of another
// class.
func TestRefusal_TenantSealedInsideAnotherRefusalCarriesNone(t *testing.T) {
	ctx := tenantseal.WithCertificateTenant(context.Background(), "vault")
	sealed := tenantseal.ForCaller(ctx, "vault", tenant.ErrTenantSealed)
	for name, err := range map[string]error{
		"audit sink":  &audit.GateError{Component: "authorize", Err: sealed},
		"other class": tenantseal.ForCaller(ctx, "vault", &user.IndexCompensationError{Op: "activate", Cause: errors.New("disk full")}),
	} {
		t.Run(name, func(t *testing.T) {
			if reason, md, ok := Refusal(err); ok || reason != "" || md != nil {
				t.Fatalf("Refusal() = %q, %v, %v; want none", reason, md, ok)
			}
		})
	}
}

// A node that drains is unavailable too, and is not a sealed tenant.
func TestRefusal_DrainingNodeIsNotTenantSealed(t *testing.T) {
	for name, err := range map[string]error{
		"drain error": &service.DrainError{Err: errors.New("leadership transfer")},
		"node closed": service.ErrNodeClosed,
	} {
		t.Run(name, func(t *testing.T) {
			if got := Classify(err); got != Unavailable {
				t.Fatalf("Classify() = %v, want Unavailable", got)
			}
			if reason, _, _ := Refusal(err); reason == replicaforward.ReasonTenantSealed {
				t.Fatalf("Refusal() = %q for a draining node", reason)
			}
		})
	}
}

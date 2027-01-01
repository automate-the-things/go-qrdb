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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// refusedQuotas answers every quota read with err.
type refusedQuotas struct{ err error }

func (q refusedQuotas) Quotas(context.Context, string) (*quota.Quotas, error) { return nil, q.err }

// refusingResolver answers every resolution with err.
type refusingResolver struct{ err error }

func (r refusingResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return nil, r.err
}

// TestBuildPolicyService_UnregisteredTenantTakesTheDefault: a tenant with no
// record, which the store resolver serves from its own prefix, creates
// policies up to the operator's default and no further.
func TestBuildPolicyService_UnregisteredTenantTakesTheDefault(t *testing.T) {
	tenants, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	resolver, err := tenant.NewStoreResolver(kvstoretest.NewGuardedMemoryStore(), nil, tenants)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	svc, err := buildPolicyService(resolver, tenants, &quota.Quotas{MaxABACPolicies: 1})
	if err != nil {
		t.Fatalf("buildPolicyService: %v", err)
	}
	ctx := tenant.WithTenantID(t.Context(), "guest")
	if _, err := svc.CreatePolicy(ctx, quotaTestPolicy("first")); err != nil {
		t.Fatalf("first policy of an unregistered tenant: %v", err)
	}
	var exceeded *quota.ExceededError
	if _, err := svc.CreatePolicy(ctx, quotaTestPolicy("second")); !errors.As(err, &exceeded) || exceeded.Limit != 1 {
		t.Fatalf("second policy under a default of 1 = %v, want *quota.ExceededError at 1", err)
	}
}

// TestPolicyLimits_RefusalsStand: a deleted tenant and a lookup that failed
// get no default limit, whichever of the two reads answers.
func TestPolicyLimits_RefusalsStand(t *testing.T) {
	errLookup := errors.New("store unreachable")
	deleted := &tenant.TenantDeletedError{TenantID: "gone"}
	served := oneStore{kvstoretest.NewGuardedMemoryStore()}
	for name, tc := range map[string]struct {
		quotas   error
		resolver tenant.StoreResolver
		want     error
	}{
		"deleted tenant":      {tenant.ErrTenantNotFound, refusingResolver{deleted}, deleted},
		"resolver lookup":     {tenant.ErrTenantNotFound, refusingResolver{errLookup}, errLookup},
		"quota record lookup": {errLookup, served, errLookup},
	} {
		t.Run(name, func(t *testing.T) {
			limits := policyLimits{tenants: refusedQuotas{tc.quotas}, resolver: tc.resolver, defaults: &quota.Quotas{MaxABACPolicies: 3}}
			got, err := limits.Quotas(t.Context(), "gone")
			if got != nil || !errors.Is(err, tc.want) {
				t.Fatalf("Quotas = %+v, %v; want the refusal %v", got, err, tc.want)
			}
		})
	}
}

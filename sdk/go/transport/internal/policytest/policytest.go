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

// Package policytest holds every SDK transport to one acceptance of the
// access-policy quota: the create beyond it returns *quota.ExceededError.
package policytest

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Tenant owns the policies of a Capped service.
const Tenant = "acme"

// Limit is the policy quota of a Capped service.
const Limit = 2

// capped is a PolicyService whose creates are made as Tenant.
type capped struct{ service.PolicyServicer }

func (c capped) CreatePolicy(ctx context.Context, p *abac.Policy) (*abac.Policy, error) {
	return c.PolicyServicer.CreatePolicy(tenant.WithTenantID(ctx, Tenant), p)
}

type oneStore struct{ store kvstore.KVStore }

func (o oneStore) Resolve(context.Context, string) (kvstore.KVStore, error) { return o.store, nil }

type limits struct{}

func (limits) Quotas(context.Context, string) (*quota.Quotas, error) {
	return &quota.Quotas{MaxABACPolicies: Limit}, nil
}

// Capped returns a real PolicyService that holds Tenant to Limit policies.
func Capped(t *testing.T) service.PolicyServicer {
	t.Helper()
	svc, err := service.NewPolicyService(oneStore{kvstoretest.NewGuardedMemoryStore()}, service.WithPolicyQuotas(limits{}))
	if err != nil {
		t.Fatal(err)
	}
	return capped{svc}
}

// RequireTypedRefusal fills a Capped service through a client's create and
// requires the next one to return the quota error the service returned.
func RequireTypedRefusal(t testing.TB, create func(context.Context, *abac.Policy) (*abac.Policy, error), policy func(name string) *abac.Policy) {
	t.Helper()
	for _, name := range []string{"p1", "p2"} {
		if _, err := create(t.Context(), policy(name)); err != nil {
			t.Fatalf("create %s within the quota: %v", name, err)
		}
	}
	_, err := create(t.Context(), policy("p3"))
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) {
		t.Fatalf("create beyond the quota = %v (%T), want *quota.ExceededError", err, err)
	}
	want := quota.ExceededError{TenantID: Tenant, Resource: quota.ResourceABACPolicies, Current: Limit, Limit: Limit}
	if *exceeded != want {
		t.Fatalf("refusal = %+v, want %+v", *exceeded, want)
	}
}

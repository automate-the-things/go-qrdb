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

package policytest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// recorder keeps the message of a failed check instead of failing its test.
type recorder struct {
	testing.TB
	failure string
}

func (r *recorder) Fatalf(format string, args ...any) {
	r.failure = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

type createFunc func(context.Context, *abac.Policy) (*abac.Policy, error)

// refusalFailure runs RequireTypedRefusal and returns what it failed with.
func refusalFailure(t *testing.T, create createFunc) string {
	t.Helper()
	r := &recorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		RequireTypedRefusal(r, create, named)
	}()
	<-done
	return r.failure
}

func named(name string) *abac.Policy {
	return &abac.Policy{
		Metadata: abac.PolicyMetadata{Name: name},
	}
}

// answers returns a create that gives errs in turn.
func answers(errs ...error) createFunc {
	return func(_ context.Context, p *abac.Policy) (*abac.Policy, error) {
		err := errs[0]
		errs = errs[1:]
		return p, err
	}
}

func TestRequireTypedRefusal(t *testing.T) {
	full := quota.ExceededError{TenantID: Tenant, Resource: quota.ResourceABACPolicies, Current: Limit, Limit: Limit}
	other := full
	other.TenantID = "globex"
	for _, tc := range []struct {
		name   string
		create createFunc
		want   string
	}{
		{"the typed refusal passes", answers(nil, nil, &full), ""},
		{"a create within the quota fails", answers(nil, errors.New("down")), "create p2 within the quota: down"},
		{"a create beyond the quota succeeds", answers(nil, nil, nil), "create beyond the quota"},
		{"the refusal has lost its type", answers(nil, nil, errors.New(full.Error())), "want *quota.ExceededError"},
		{"the refusal names another tenant", answers(nil, nil, &other), "globex"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := refusalFailure(t, tc.create)
			if (got == "") != (tc.want == "") || !strings.Contains(got, tc.want) {
				t.Fatalf("failure = %q, want %q", got, tc.want)
			}
		})
	}
}

// valid is a policy the service stores.
func valid(name string) *abac.Policy {
	p := named(name)
	p.APIVersion = "abac.qrdb.io/v1"
	p.Kind = abac.PolicyKind
	p.Spec = abac.PolicySpec{
		Subjects: abac.SubjectSelector{Roles: []string{"auditor"}},
		Rules: []abac.Rule{{
			Name:      "deny-secrets",
			Effect:    abac.EffectDeny,
			Actions:   []string{"read"},
			Resources: []string{"/secrets/**"},
		}},
	}
	return p
}

func TestCappedStoresACreateWithinTheLimitAsTenant(t *testing.T) {
	svc := Capped(t)
	created, err := svc.CreatePolicy(tenant.WithTenantID(t.Context(), "globex"), valid("p1"))
	if err != nil {
		t.Fatal(err)
	}
	stored, err := svc.GetPolicy(tenant.WithTenantID(t.Context(), Tenant), Tenant, "p1")
	if err != nil {
		t.Fatal(err)
	}
	if created.Metadata.Tenant != Tenant || !reflect.DeepEqual(stored, created) {
		t.Fatalf("created = %+v, stored = %+v, want one policy of %s", created, stored, Tenant)
	}
}

func TestCappedRefusesACreateOverTheLimit(t *testing.T) {
	svc := Capped(t)
	RequireTypedRefusal(t, svc.CreatePolicy, valid)
	page, err := svc.ListPolicies(tenant.WithTenantID(t.Context(), Tenant), Tenant, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Policies) != Limit {
		t.Fatalf("stored policies = %d, want %d", len(page.Policies), Limit)
	}
}

func TestOneStoreResolvesEveryTenantToItsStore(t *testing.T) {
	store := kvstoretest.NewGuardedMemoryStore()
	for _, id := range []string{Tenant, "globex", ""} {
		got, err := oneStore{store}.Resolve(t.Context(), id)
		if err != nil || got != kvstore.KVStore(store) {
			t.Fatalf("Resolve(%q) = %p, %v, want %p", id, got, err, store)
		}
	}
}

func TestLimitsHoldEveryTenantToThePolicyLimitAlone(t *testing.T) {
	want := quota.Quotas{MaxABACPolicies: Limit}
	for _, id := range []string{Tenant, "globex", ""} {
		got, err := limits{}.Quotas(t.Context(), id)
		if err != nil || got == nil || *got != want {
			t.Fatalf("Quotas(%q) = %+v, %v, want %+v", id, got, err, want)
		}
	}
}

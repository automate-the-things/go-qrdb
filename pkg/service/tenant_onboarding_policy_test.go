// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// policyTestKV is an in-memory barrierinit.KV whose guarded writes to keys
// under failPrefix fail with failErr.
type policyTestKV struct {
	mu         sync.Mutex
	m          map[string][]byte
	failPrefix string
	failErr    error
}

func (k *policyTestKV) Get(_ context.Context, key string) ([]byte, bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	v, ok := k.m[key]
	return v, ok, nil
}

func (k *policyTestKV) PutIf(_ context.Context, key string, expected, value []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.failErr != nil && strings.HasPrefix(key, k.failPrefix) {
		return false, k.failErr
	}
	if string(k.m[key]) != string(expected) {
		return false, nil
	}
	k.m[key] = value
	return true, nil
}

func (k *policyTestKV) Scan(_ context.Context, prefix string) (map[string][]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := map[string][]byte{}
	for key, v := range maps.All(k.m) {
		if strings.HasPrefix(key, prefix) {
			out[key] = v
		}
	}
	return out, nil
}

// fail makes guarded writes under prefix fail with err; nil heals them.
func (k *policyTestKV) fail(prefix string, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.failPrefix, k.failErr = prefix, err
}

// homeFunc is a bootstrap.HomeEnsurer over a function.
type homeFunc func(ctx context.Context, tenantID string) error

func (f homeFunc) EnsureHome(ctx context.Context, tenantID string) error { return f(ctx, tenantID) }

// policyOnboarding is an onboarding service over one system store holding the
// first admins' pins and the placement policies verified against them.
type policyOnboarding struct {
	kv       *policyTestKV
	pins     *barrierinit.Pins
	policies *placementpolicy.Service
	deps     TenantOnboardingDeps
}

func newPolicyOnboarding(t *testing.T) *policyOnboarding {
	t.Helper()
	kv := &policyTestKV{m: map[string][]byte{}}
	pins := barrierinit.NewPins(kv)
	policies := placementpolicy.NewService(placementpolicy.NewBook(kv, nil),
		func(ctx context.Context, tenantID string) (barrierinit.Anchors, error) {
			a, err := pins.Anchors(ctx, clusterseal.TenantBarrier(tenantID))
			a.At = time.Now()
			return a, err
		}, placementpolicy.DefaultAlgorithms(),
		func(context.Context) ([]string, error) { return []string{"node-1"}, nil }, nil, nil, nil)
	deps := newOnboardingDeps(t)
	deps.BarrierAnchors = pins
	deps.PlacementPolicies = policies
	return &policyOnboarding{kv: kv, pins: pins, policies: policies, deps: deps}
}

// policyRequest is a prefix tenant's create with a new admin's CSR and the
// placement policy that admin signed.
func policyRequest(t *testing.T, tenantID string) *OnboardTenantRequest {
	t.Helper()
	keyPEM, csrPEM, err := certtest.NewCSR("admin")
	if err != nil {
		t.Fatalf("admin CSR: %v", err)
	}
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		t.Fatal("admin key: no PEM block")
	}
	key, err := x509.ParseECPrivateKey(block.Bytes)
	if err != nil {
		t.Fatalf("admin key: %v", err)
	}
	signed, err := placementpolicy.Sign(key, placementpolicy.Policy{
		Tenant: tenantID, Epoch: 1, IssuedAt: time.Now().Add(-time.Minute).Unix(), Nodes: []string{"node-1"},
	})
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	raw, err := signed.Marshal()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return &OnboardTenantRequest{
		ID: tenantID, AdminUsername: "admin", AdminCSRPEM: csrPEM,
		IsolationType: tenant.IsolationPrefix, PlacementPolicy: raw,
	}
}

// The policy a prefix tenant is created with reads back verified: onboarding
// itself pins the first admin that signed it.
func TestOnboardTenant_CreatedPolicyVerifiesOnGet(t *testing.T) {
	ctx := context.Background()
	p := newPolicyOnboarding(t)
	result, err := NewTenantOnboardingService(p.deps).OnboardTenant(ctx, policyRequest(t, "acme"))
	if err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	got, found, err := p.policies.Get(ctx, "acme")
	if err != nil || !found || got.Epoch != 1 {
		t.Fatalf("Get after create = %+v, %v, %v; want the created policy", got, found, err)
	}
	pinned, err := p.pins.FirstAdmin(ctx, clusterseal.TenantBarrier("acme"))
	if err != nil || pinned != result.Admin.Thumbprint {
		t.Fatalf("pinned first admin = %q, %v; want %q", pinned, err, result.Admin.Thumbprint)
	}
}

// A tenant's home is the first thing placed for it, so its policy is readable
// before the home is ensured.
func TestOnboardTenant_PolicyIsRecordedBeforeTheHome(t *testing.T) {
	ctx := context.Background()
	p := newPolicyOnboarding(t)
	ensured := 0
	p.deps.Homes = homeFunc(func(ctx context.Context, tenantID string) error {
		ensured++
		if _, found, err := p.policies.Get(ctx, tenantID); err != nil || !found {
			t.Errorf("policy when the home is ensured: found %v, %v; want it recorded", found, err)
		}
		return nil
	})
	if _, err := NewTenantOnboardingService(p.deps).OnboardTenant(ctx, policyRequest(t, "acme")); err != nil {
		t.Fatalf("OnboardTenant: %v", err)
	}
	if ensured != 1 {
		t.Fatalf("EnsureHome ran %d times, want 1", ensured)
	}
}

// A policy that cannot be recorded undoes the create: no tenant is left
// active without the policy it asked for, and no home is placed for it.
func TestOnboardTenant_FailedPolicyClaimUndoesTheCreate(t *testing.T) {
	ctx := context.Background()
	p := newPolicyOnboarding(t)
	storeErr := errors.New("system store unavailable")
	p.kv.fail(placementpolicy.Prefix, storeErr)
	p.deps.Homes = homeFunc(func(context.Context, string) error {
		t.Error("a home was placed for a tenant whose policy was not recorded")
		return nil
	})
	_, err := NewTenantOnboardingService(p.deps).OnboardTenant(ctx, policyRequest(t, "acme"))
	var refused *TenantPlacementPolicyError
	if !errors.As(err, &refused) || refused.TenantID != "acme" || !errors.Is(err, storeErr) {
		t.Fatalf("OnboardTenant = %v; want *TenantPlacementPolicyError wrapping the store's error", err)
	}
	if info, err := p.deps.Tenants.GetTenant(ctx, "acme"); err == nil {
		t.Fatalf("the tenant remains after its create failed: %+v", info)
	}
}

// A provisioning that fails after the claim takes the policy back with the
// tenant.
func TestOnboardTenant_FailedHomeReleasesThePolicy(t *testing.T) {
	ctx := context.Background()
	p := newPolicyOnboarding(t)
	homeErr := errors.New("no quorum")
	p.deps.Homes = homeFunc(func(context.Context, string) error { return homeErr })
	if _, err := NewTenantOnboardingService(p.deps).OnboardTenant(ctx, policyRequest(t, "acme")); !errors.Is(err, homeErr) {
		t.Fatalf("OnboardTenant = %v; want the home's error", err)
	}
	if got, found, err := p.policies.Get(ctx, "acme"); err != nil || found {
		t.Fatalf("Get after an undone create = %+v, %v, %v; want no policy", got, found, err)
	}
	// The next policy of a tenant with that id is a first claim again.
	req := policyRequest(t, "acme")
	admin, err := adminPublicKey(req)
	if err != nil {
		t.Fatal(err)
	}
	created, err := p.policies.CheckCreate(ctx, "acme", req.PlacementPolicy, admin)
	if err != nil {
		t.Fatalf("CheckCreate: %v", err)
	}
	if err := p.policies.Claim(ctx, created); err != nil {
		t.Fatalf("claim after an undone create: %v", err)
	}
}

// The policy check reads cluster state, so the service's own bound covers it:
// a caller with no deadline still gets an answer.
func TestOnboardTenant_PolicyCheckIsBounded(t *testing.T) {
	p := newPolicyOnboarding(t)
	p.deps.Timeout = 20 * time.Millisecond
	bounded := true
	p.deps.PlacementPolicies = placementpolicy.NewService(placementpolicy.NewBook(p.kv, nil), nil,
		placementpolicy.DefaultAlgorithms(), func(ctx context.Context) ([]string, error) {
			if _, bounded = ctx.Deadline(); !bounded {
				return nil, context.DeadlineExceeded
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}, nil, nil, nil)
	_, err := NewTenantOnboardingService(p.deps).OnboardTenant(context.Background(), policyRequest(t, "acme"))
	if !bounded {
		t.Fatal("the policy check ran with no deadline")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("OnboardTenant = %v; want context.DeadlineExceeded", err)
	}
}

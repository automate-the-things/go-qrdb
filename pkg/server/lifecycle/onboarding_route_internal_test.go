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

package lifecycle

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// routeTenantServicer answers GetTenant from a fixed map and the cluster
// floor from floor, or floorErr when it is set.
type routeTenantServicer struct {
	fakeTenantServicer
	floor    tenant.ClusterIsolationPolicy
	floorErr error
}

func (f *routeTenantServicer) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	if f.floorErr != nil {
		return "", f.floorErr
	}
	return f.floor, nil
}

// routeResolver resolves every tenant to home and answers InHome with
// inHome / inHomeErr; resolveErr fails Resolve.
type routeResolver struct {
	home       kvstore.KVStore
	inHome     bool
	inHomeErr  error
	resolveErr error
}

func (r *routeResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	if r.resolveErr != nil {
		return nil, r.resolveErr
	}
	return r.home, nil
}

func (r *routeResolver) InHome(context.Context, string) (bool, error) {
	return r.inHome, r.inHomeErr
}

// recordingTrail records the events it is given and answers Query and the
// append-once question.
type recordingTrail struct {
	events     []audit.AuditEvent
	appendOnce bool
}

func (r *recordingTrail) Emit(_ context.Context, ev audit.AuditEvent) error {
	r.events = append(r.events, ev)
	return nil
}

func (r *recordingTrail) Query(context.Context, audit.Filter) (*audit.Page, error) {
	return &audit.Page{Total: len(r.events)}, nil
}

func (r *recordingTrail) Close() error { return nil }

func (r *recordingTrail) AppendOnceEnabled(context.Context, string) (bool, error) {
	return r.appendOnce, nil
}

// plainTrail is an audit.AuditLogger that does not answer the append-once
// question.
type plainTrail struct{ recordingTrail }

func (p *plainTrail) AppendOnceEnabled() {}

const (
	routeStrictTenant = "strict-co"
	routeSharedTenant = "shared-co"
)

func routeNode(floor tenant.ClusterIsolationPolicy, resolver tenant.StoreResolver) *Node {
	return &Node{
		Tenant: &routeTenantServicer{
			fakeTenantServicer: fakeTenantServicer{tenants: map[string]*tenant.TenantInfo{
				routeStrictTenant: {ID: routeStrictTenant, IsolationType: tenant.IsolationBarrier, IsolationPolicy: tenant.TenantIsolationPolicyStrict},
				routeSharedTenant: {ID: routeSharedTenant, IsolationType: tenant.IsolationPrefix},
			}},
			floor: floor,
		},
		StoreResolver: resolver,
	}
}

// TestOnboardingAuditRoute_StrictDecision pins which tenants' onboarding
// records stay inside the tenant: the system tenant never, a strict tenant
// always, and a tenant whose policy or floor cannot be read is treated as
// strict, so an unreadable policy never sends its record to platform storage.
func TestOnboardingAuditRoute_StrictDecision(t *testing.T) {
	ctx := context.Background()
	n := routeNode(tenant.ClusterIsolationPolicyOperatorAccess, plainResolver{})
	r := onboardingAuditRoute{node: n}

	if r.strict(ctx, tenantid.System) {
		t.Fatal("the system tenant is routed as strict")
	}
	if !r.strict(ctx, routeStrictTenant) {
		t.Fatal("a strict tenant is not routed as strict")
	}
	if r.strict(ctx, routeSharedTenant) {
		t.Fatal("a shared tenant under an operator-access floor is routed as strict")
	}
	if !r.strict(ctx, "unknown-co") {
		t.Fatal("a tenant whose record cannot be read is not routed as strict")
	}
	n.Tenant.(*routeTenantServicer).floorErr = errors.New("floor unreadable")
	if !r.strict(ctx, routeSharedTenant) {
		t.Fatal("a tenant whose cluster floor cannot be read is not routed as strict")
	}
}

// TestOnboardingAuditRoute_StrictHomeFailsClosed pins that a strict tenant
// whose home does not resolve, or cannot be read, gets the cause and no
// store: never a fallback to platform storage.
func TestOnboardingAuditRoute_StrictHomeFailsClosed(t *testing.T) {
	ctx := context.Background()
	inHomeErr := errors.New("home lookup failed")
	resolveErr := errors.New("home sealed")
	cases := []struct {
		name     string
		resolver tenant.StoreResolver
		want     error
	}{
		{"not a home locator", plainResolver{}, errNoTenantHome},
		{"home lookup fails", &routeResolver{inHomeErr: inHomeErr}, inHomeErr},
		{"not in a home", &routeResolver{inHome: false}, errNoTenantHome},
		{"home does not resolve", &routeResolver{inHome: true, resolveErr: resolveErr}, resolveErr},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := onboardingAuditRoute{node: routeNode(tenant.ClusterIsolationPolicyOperatorAccess, tc.resolver)}
			home, strict, err := r.strictHome(ctx, routeStrictTenant)
			if !strict || home != nil || !errors.Is(err, tc.want) {
				t.Fatalf("strictHome = (%v, %v, %v), want (nil, true, %v)", home, strict, err, tc.want)
			}
		})
	}
}

// TestOnboardingPendingStore_StrictTenantWithoutHomeRefusesEveryOp pins that
// every operation on a strict tenant's pending onboarding record is refused
// with StrictTenantOnboardingAuditError when the tenant has no home, and
// that the platform store is never touched.
func TestOnboardingPendingStore_StrictTenantWithoutHomeRefusesEveryOp(t *testing.T) {
	ctx := context.Background()
	platform := kvstore.NewMemoryKVStore()
	s := &onboardingPendingStore{
		route:    onboardingAuditRoute{node: routeNode(tenant.ClusterIsolationPolicyOperatorAccess, plainResolver{})},
		platform: tenantadmin.NewAuditKVStore(platform),
	}
	check := func(op string, err error) {
		t.Helper()
		var refused *StrictTenantOnboardingAuditError
		if !errors.As(err, &refused) || refused.TenantID != routeStrictTenant || !errors.Is(err, errNoTenantHome) {
			t.Fatalf("%s = %v, want a StrictTenantOnboardingAuditError wrapping errNoTenantHome", op, err)
		}
		if got := errclass.Classify(err); got != errclass.FailedPrecondition {
			t.Fatalf("%s refusal classifies as %s, want %s", op, got, errclass.FailedPrecondition)
		}
		if !strings.Contains(err.Error(), routeStrictTenant) {
			t.Fatalf("%s error %q does not name the tenant", op, err)
		}
	}
	check("Create", s.Create(ctx, routeStrictTenant, []byte("record")))
	_, err := s.Get(ctx, routeStrictTenant)
	check("Get", err)
	_, err = s.Delete(ctx, routeStrictTenant, []byte("record"))
	check("Delete", err)
	_, err = s.Replace(ctx, routeStrictTenant, []byte("record"), []byte("next"))
	check("Replace", err)

	keys, err := platform.List(ctx, "")
	if err != nil || len(keys) != 0 {
		t.Fatalf("platform storage holds %v (err=%v) after refused strict-tenant writes", keys, err)
	}
}

// TestOnboardingPendingStore_RoutesByTenant pins that a strict tenant's
// pending onboarding record lives in its home store and a shared tenant's on
// platform storage, through Create, Get, Replace and Delete.
func TestOnboardingPendingStore_RoutesByTenant(t *testing.T) {
	ctx := context.Background()
	home := kvstore.NewMemoryKVStore()
	platform := kvstore.NewMemoryKVStore()
	s := &onboardingPendingStore{
		route:    onboardingAuditRoute{node: routeNode(tenant.ClusterIsolationPolicyOperatorAccess, &routeResolver{home: home, inHome: true})},
		platform: tenantadmin.NewAuditKVStore(platform),
	}
	for _, tc := range []struct {
		tenantID   string
		holder     kvstore.KVStore
		notHolding kvstore.KVStore
	}{
		{routeStrictTenant, home, platform},
		{routeSharedTenant, platform, home},
	} {
		if err := s.Create(ctx, tc.tenantID, []byte("record")); err != nil {
			t.Fatalf("Create(%s): %v", tc.tenantID, err)
		}
		if got, err := tenantadmin.NewAuditKVStore(tc.holder).Get(ctx, tc.tenantID); err != nil || string(got) != "record" {
			t.Fatalf("%s's record is not where it is routed: %q (err=%v)", tc.tenantID, got, err)
		}
		if got, err := tenantadmin.NewAuditKVStore(tc.notHolding).Get(ctx, tc.tenantID); err != nil || got != nil {
			t.Fatalf("%s's record is in the store it is not routed to: %q (err=%v)", tc.tenantID, got, err)
		}
		if ok, err := s.Replace(ctx, tc.tenantID, []byte("record"), []byte("next")); err != nil || !ok {
			t.Fatalf("Replace(%s) = %v, %v", tc.tenantID, ok, err)
		}
		if got, err := s.Get(ctx, tc.tenantID); err != nil || string(got) != "next" {
			t.Fatalf("Get(%s) = %q, %v; want next", tc.tenantID, got, err)
		}
		if ok, err := s.Delete(ctx, tc.tenantID, []byte("next")); err != nil || !ok {
			t.Fatalf("Delete(%s) = %v, %v", tc.tenantID, ok, err)
		}
	}
}

// TestPendingAccountStore_StrictTenantWithoutHomeRefusesEveryOp pins that a
// strict tenant's pending admin and security officer are refused, naming the
// account, when the tenant has no home: never kept on platform storage.
func TestPendingAccountStore_StrictTenantKeepsUsernameAndFingerprintOnPlatformOnly(t *testing.T) {
	ctx := context.Background()
	n := routeNode(tenant.ClusterIsolationPolicyOperatorAccess, plainResolver{})
	platform := kvstore.NewMemoryKVStore()
	admins, sos := n.newPendingAccountStores(platform)
	notAfter := time.Now().Add(time.Hour).UTC()
	for _, tc := range []struct {
		store  tenantadmin.Store
		direct tenantadmin.Store
	}{{admins, tenantadmin.NewKVStore(platform)}, {sos, tenantadmin.NewSOKVStore(platform)}} {
		for _, tenantID := range []string{routeStrictTenant, routeSharedTenant} {
			full := &tenantadmin.Pending{Username: "first-admin", Thumbprint: "spki-tp", NotAfter: notAfter, Serial: "0a1b"}
			if err := tc.store.Create(ctx, tenantID, full); err != nil {
				t.Fatalf("Create(%s): %v", tenantID, err)
			}
			got, err := tc.direct.Get(ctx, tenantID)
			if err != nil || got == nil {
				t.Fatalf("platform record for %s = %v, %v", tenantID, got, err)
			}
			if got.Username != "first-admin" || got.Thumbprint != "spki-tp" {
				t.Fatalf("platform record for %s = %+v, want username and fingerprint", tenantID, got)
			}
			if tenantID == routeStrictTenant && (!got.NotAfter.IsZero() || got.Serial != "") {
				t.Fatalf("strict tenant's platform record holds more than username and fingerprint: %+v", got)
			}
			if tenantID == routeSharedTenant && (got.Serial != "0a1b" || !got.NotAfter.Equal(notAfter)) {
				t.Fatalf("shared tenant's platform record lost its certificate fields: %+v", got)
			}
			read, err := tc.store.Get(ctx, tenantID)
			if err != nil || read == nil {
				t.Fatalf("Get(%s) = %v, %v", tenantID, read, err)
			}
			if ok, err := tc.store.Delete(ctx, tenantID, read); err != nil || !ok {
				t.Fatalf("Delete(%s) = %v, %v", tenantID, ok, err)
			}
			if gone, err := tc.direct.Get(ctx, tenantID); err != nil || gone != nil {
				t.Fatalf("platform record for %s survives Delete: %v, %v", tenantID, gone, err)
			}
		}
	}
}

// TestOnboardingTrail_QueryAndAppendOnceFollowTheTenantsSink pins that the
// onboarding trail answers Query and the append-once question from the sink
// a tenant's events go to: no trail for a nil sink, the sink's own answer
// when it gives one, and append-once when the sink does not answer.
func TestOnboardingTrail_QueryAndAppendOnceFollowTheTenantsSink(t *testing.T) {
	ctx := context.Background()
	strict := &recordingTrail{appendOnce: false}
	n := routeNode(tenant.ClusterIsolationPolicyOperatorAccess, plainResolver{})
	tr := &onboardingTrail{route: onboardingAuditRoute{node: n}, strict: strict}

	page, err := tr.Query(ctx, audit.Filter{TenantID: routeSharedTenant})
	if err != nil || page == nil || page.Total != -1 {
		t.Fatalf("Query on a nil sink = %+v, %v; want Total -1", page, err)
	}
	if err := tr.Emit(ctx, audit.AuditEvent{TenantID: routeStrictTenant}); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	page, err = tr.Query(ctx, audit.Filter{TenantID: routeStrictTenant})
	if err != nil || page.Total != 1 {
		t.Fatalf("Query on the strict sink = %+v, %v; want the sink's one event", page, err)
	}
	if once, err := tr.AppendOnceEnabled(ctx, routeStrictTenant); err != nil || once {
		t.Fatalf("AppendOnceEnabled = %v, %v; want the strict sink's false", once, err)
	}

	tr.other = &plainTrail{}
	if once, err := tr.AppendOnceEnabled(ctx, routeSharedTenant); err != nil || !once {
		t.Fatalf("AppendOnceEnabled on a sink that does not answer = %v, %v; want true", once, err)
	}
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

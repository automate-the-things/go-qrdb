// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ---------------------------------------------------------------------------
// Harness
//
// The harness is built from the PRODUCTION resolver over the PRODUCTION
// in-memory store and the production tenant service. The whole claim of
// go-qrdb#393 is a property of what tenant.NewStoreResolver hands back for a
// given tenant, so a stub resolver here would be a test of the stub: it would
// pass whether or not the confinement it models exists.
// ---------------------------------------------------------------------------

// factorTenantHarness is a routed user auth-factor service over a real
// resolver, plus the shared store beneath it so a test can assert on physical
// keys.
type factorTenantHarness struct {
	shared  *kvstore.MemoryKVStore
	tenants tenant.TenantServicer
	reg     *seal.BarrierRegistry
	res     tenant.StoreResolver
	svc     UserAuthFactorServicer
}

// newFactorTenantHarness builds the harness and provisions the named prefix
// tenants.
func newFactorTenantHarness(t *testing.T, tenantIDs ...string) *factorTenantHarness {
	t.Helper()
	shared := kvstore.NewMemoryKVStore()
	tenants, reg, res := barrierTenantsWithRegistry(t, shared, tenantIDs...)
	svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{Resolver: res})
	if err != nil {
		t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
	}
	return &factorTenantHarness{shared: shared, tenants: tenants, reg: reg, res: res, svc: svc}
}

// ctxFor returns a context bound to the named tenant.
func ctxFor(id string) context.Context {
	return tenant.WithTenantID(context.Background(), id)
}

// ---------------------------------------------------------------------------
// The go-qrdb#393 gate
// ---------------------------------------------------------------------------

// TestRoutedFactorLookupDoesNotCrossTenants is the issue's reproduction, now
// asserting the fix: two tenants, the same (type, credential), and a login
// begun under tenant B must not resolve the factor enrolled under tenant A.
//
// Before the routing change this failed — the lookup key
// "__sys:auth/lookup/{type}/{credKeyHex}" carried no tenant and the service
// read none from its context, so both tenants addressed one record.
func TestRoutedFactorLookupDoesNotCrossTenants(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	cred := []byte("the-same-credential-blob")

	if err := h.svc.Add(ctxFor("acme"), 1001, mtlsFactor("factor-a", 1001, cred)); err != nil {
		t.Fatalf("Add under acme: %v", err)
	}

	got, err := h.svc.LookupByCredentialKey(ctxFor("globex"), auth.AuthFactorMTLS, cred)
	if err == nil {
		t.Fatalf("globex resolved acme's factor %q (user %d)", got.ID, got.UserID)
	}
	var notFound *auth.FactorNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("want *auth.FactorNotFoundError, got %T: %v", err, err)
	}

	// The enrolling tenant still resolves it, so the boundary is a boundary
	// and not an outage.
	own, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, cred)
	if err != nil {
		t.Fatalf("acme could not resolve its own factor: %v", err)
	}
	if own.ID != "factor-a" {
		t.Fatalf("acme resolved %q, want factor-a", own.ID)
	}
}

// TestRoutedFactorKeysCarryTheTenantNamespace pins the physical layout the
// routing produces: the records live under the tenant's identity namespace,
// which is the same prefix pkg/user's routed store writes under, and nothing
// is left at the flat root.
func TestRoutedFactorKeysCarryTheTenantNamespace(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	if err := h.svc.Add(ctxFor("acme"), 7, mtlsFactor("factor-ns", 7, []byte("cred-ns"))); err != nil {
		t.Fatalf("Add: %v", err)
	}

	home, err := h.res.Resolve(ctxFor("acme"), "acme")
	if err != nil {
		t.Fatalf("Resolve(acme): %v", err)
	}
	want := userFactorPrimaryPrefix + "factor-ns"
	if v, err := home.Get(context.Background(), want); err != nil || len(v) == 0 {
		t.Fatalf("no record at %q in acme's own store (err=%v)", want, err)
	}
	for _, prefix := range []string{userFactorPrimaryPrefix, tenant.IdentityNamespace("acme")} {
		leaked, err := h.shared.List(context.Background(), prefix)
		if err != nil {
			t.Fatalf("List(%q): %v", prefix, err)
		}
		if len(leaked) != 0 {
			t.Fatalf("routed Add wrote %d record(s) under %q in the shared store: %v", len(leaked), prefix, leaked)
		}
	}
}

// TestRoutedFactorEnrolmentIsNotBlockedByAnotherTenant asserts the other half
// of the shared keyspace: with one record per credential, tenant B enrolling
// the same credential collided with tenant A's record and was refused
// *auth.FactorAlreadyExistsError — which both denied a legitimate enrolment
// and disclosed a factor id belonging to another tenant.
func TestRoutedFactorEnrolmentIsNotBlockedByAnotherTenant(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	cred := []byte("a-credential-two-tenants-both-use")

	if err := h.svc.Add(ctxFor("acme"), 1, mtlsFactor("acme-factor", 1, cred)); err != nil {
		t.Fatalf("Add under acme: %v", err)
	}
	if err := h.svc.Add(ctxFor("globex"), 2, mtlsFactor("globex-factor", 2, cred)); err != nil {
		t.Fatalf("globex could not enrol the same credential: %v", err)
	}

	got, err := h.svc.LookupByCredentialKey(ctxFor("globex"), auth.AuthFactorMTLS, cred)
	if err != nil {
		t.Fatalf("globex lookup: %v", err)
	}
	if got.ID != "globex-factor" || got.UserID != 2 {
		t.Fatalf("globex resolved %q (user %d), want globex-factor (user 2)", got.ID, got.UserID)
	}
}

// TestRoutedFactorByIDStaysInTenant covers every by-id verb at once: a factor
// id is issued inside a tenant, and presenting it from another tenant finds
// nothing rather than acting on someone else's record.
func TestRoutedFactorByIDStaysInTenant(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	if err := h.svc.Add(ctxFor("acme"), 11, mtlsFactor("only-in-acme", 11, []byte("cred-by-id"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	intruder := ctxFor("globex")

	if _, err := h.svc.Get(intruder, "only-in-acme"); err == nil {
		t.Fatal("Get from another tenant returned a record")
	}
	if err := h.svc.Relabel(intruder, "only-in-acme", "stolen"); err == nil {
		t.Fatal("Relabel from another tenant succeeded")
	}
	if err := h.svc.Remove(intruder, "only-in-acme", true); err == nil {
		t.Fatal("Remove from another tenant succeeded")
	}
	if err := h.svc.Rotate(intruder, "only-in-acme", mtlsFactor("rotated", 11, []byte("new-cred"))); err == nil {
		t.Fatal("Rotate from another tenant succeeded")
	}
	if err := h.svc.MarkUsed(intruder, "only-in-acme", time.Now()); err == nil {
		t.Fatal("MarkUsed from another tenant succeeded")
	}

	// The owning tenant is unaffected by any of it.
	f, err := h.svc.Get(ctxFor("acme"), "only-in-acme")
	if err != nil {
		t.Fatalf("owning tenant Get: %v", err)
	}
	if f.Label != "mtls-only-in-acme" || f.RevokedAt != nil {
		t.Fatalf("record was modified across the boundary: %+v", f)
	}
}

// TestRoutedFactorListIsPerTenant asserts List enumerates only the caller's
// tenant, even when both tenants happen to use the same numeric user id.
func TestRoutedFactorListIsPerTenant(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	const sharedUserID = 42

	if err := h.svc.Add(ctxFor("acme"), sharedUserID, mtlsFactor("a1", sharedUserID, []byte("a-cred"))); err != nil {
		t.Fatalf("Add acme: %v", err)
	}
	if err := h.svc.Add(ctxFor("globex"), sharedUserID, mtlsFactor("g1", sharedUserID, []byte("g-cred"))); err != nil {
		t.Fatalf("Add globex: %v", err)
	}

	for _, tc := range []struct{ tenantID, wantID string }{
		{"acme", "a1"},
		{"globex", "g1"},
	} {
		got, err := h.svc.List(ctxFor(tc.tenantID), sharedUserID)
		if err != nil {
			t.Fatalf("List(%s): %v", tc.tenantID, err)
		}
		if len(got) != 1 || got[0].ID != tc.wantID {
			t.Fatalf("List(%s) = %v, want exactly [%s]", tc.tenantID, factorIDs(got), tc.wantID)
		}
	}
}

// TestRoutedHasActiveFactorIsPerTenant asserts the fail-closed active-factor
// gate is reached through the router and answers per tenant. A gate that read
// the flat keyspace would report another tenant's factor as this user's.
func TestRoutedHasActiveFactorIsPerTenant(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	checker, ok := h.svc.(ActiveFactorChecker)
	if !ok {
		t.Fatal("routed service is not an ActiveFactorChecker; the type assertion consumers make would skip the gate")
	}
	if err := h.svc.Add(ctxFor("acme"), 5, mtlsFactor("only-acme", 5, []byte("cred-active"))); err != nil {
		t.Fatalf("Add: %v", err)
	}

	has, err := checker.HasActiveFactor(ctxFor("acme"), 5)
	if err != nil || !has {
		t.Fatalf("acme HasActiveFactor = %v, %v; want true, nil", has, err)
	}
	has, err = checker.HasActiveFactor(ctxFor("globex"), 5)
	if err != nil {
		t.Fatalf("globex HasActiveFactor: %v", err)
	}
	if has {
		t.Fatal("globex sees acme's factor as an active factor of its own user 5")
	}
}

// TestRoutedAttestationRecorderReachesTheTenant asserts the in-process
// attestation path is reachable through the router and lands in the caller's
// tenant. AttestationRecorder is reached by type assertion, so a router that
// failed to implement it would silently remove the only way a verified
// attestation can be recorded.
func TestRoutedAttestationRecorderReachesTheTenant(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	recorder, ok := h.svc.(AttestationRecorder)
	if !ok {
		t.Fatal("routed service is not an AttestationRecorder")
	}
	attested := auth.VerifiedAttestation{Level: auth.AttestationLevelHardware}
	if err := recorder.AddAttested(ctxFor("acme"), 9, mtlsFactor("attested", 9, []byte("cred-attested")), attested); err != nil {
		t.Fatalf("AddAttested: %v", err)
	}
	if _, err := h.svc.Get(ctxFor("globex"), "attested"); err == nil {
		t.Fatal("an attested factor added under acme is readable from globex")
	}
	got, err := h.svc.Get(ctxFor("acme"), "attested")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Metadata[auth.MetadataAttestLevel] != string(auth.AttestationLevelHardware) {
		t.Fatalf("attestation not recorded: %v", got.Metadata)
	}
}

// TestRoutedFactorServiceReusesOneServicePerTenant asserts the per-tenant
// cache returns one instance per tenant. It matters beyond allocation: that
// instance owns the mutex serialising Add / Rotate / Remove within a tenant,
// so a router that rebuilt it per call would drop the serialization.
func TestRoutedFactorServiceReusesOneServicePerTenant(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	router, ok := h.svc.(*routingUserAuthFactorService)
	if !ok {
		t.Fatalf("harness built %T, want *routingUserAuthFactorService", h.svc)
	}
	first, err := router.serviceFor(ctxFor("acme"))
	if err != nil {
		t.Fatalf("serviceFor: %v", err)
	}
	second, err := router.serviceFor(ctxFor("acme"))
	if err != nil {
		t.Fatalf("serviceFor: %v", err)
	}
	if first != second {
		t.Fatal("the same tenant resolved two different per-tenant services")
	}
	other, err := router.serviceFor(ctxFor("globex"))
	if err != nil {
		t.Fatalf("serviceFor: %v", err)
	}
	if other == first {
		t.Fatal("two tenants share one per-tenant service")
	}
}

// ---------------------------------------------------------------------------
// Failure propagation and construction
// ---------------------------------------------------------------------------

// sealedResolver is a StoreResolver that refuses every tenant the way a
// dedicated-isolation tenant with a sealed barrier does.
type sealedResolver struct{}

func (sealedResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return nil, tenant.ErrTenantSealed
}

// TestRoutedFactorServiceFailsClosedOnSealedTenant asserts a resolver refusal
// reaches the caller on every verb rather than being folded into a not-found
// or, worse, a "no active factor" a security gate would read as permission to
// proceed.
func TestRoutedFactorServiceFailsClosedOnSealedTenant(t *testing.T) {
	svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{Resolver: sealedResolver{}})
	if err != nil {
		t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
	}
	ctx := ctxFor("sealed-tenant")

	checks := map[string]func() error{
		"Add":                   func() error { return svc.Add(ctx, 1, mtlsFactor("x", 1, []byte("c"))) },
		"Get":                   func() error { _, err := svc.Get(ctx, "x"); return err },
		"List":                  func() error { _, err := svc.List(ctx, 1); return err },
		"LookupByCredentialKey": func() error { _, e := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("c")); return e },
		"Remove":                func() error { return svc.Remove(ctx, "x", true) },
		"Delete":                func() error { return svc.Delete(ctx, "x", true) },
		"Rotate":                func() error { return svc.Rotate(ctx, "x", mtlsFactor("y", 1, []byte("d"))) },
		"Relabel":               func() error { return svc.Relabel(ctx, "x", "l") },
		"MarkUsed":              func() error { return svc.MarkUsed(ctx, "x", time.Now()) },
		"HasActiveFactor": func() error {
			_, e := svc.(ActiveFactorChecker).HasActiveFactor(ctx, 1)
			return e
		},
		"AddAttested": func() error {
			return svc.(AttestationRecorder).AddAttested(ctx, 1, mtlsFactor("x", 1, []byte("c")), auth.Unattested())
		},
		"RotateAttested": func() error {
			return svc.(AttestationRecorder).RotateAttested(ctx, "x", mtlsFactor("y", 1, []byte("d")), auth.Unattested())
		},
	}
	for name, call := range checks {
		if err := call(); !errors.Is(err, tenant.ErrTenantSealed) {
			t.Errorf("%s: want tenant.ErrTenantSealed, got %v", name, err)
		}
	}
}

// TestNewRoutingUserAuthFactorServiceRequiresResolver asserts the constructor
// refuses rather than producing a service with no tenant dimension.
func TestNewRoutingUserAuthFactorServiceRequiresResolver(t *testing.T) {
	svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{})
	if err == nil {
		t.Fatal("nil resolver was accepted")
	}
	if svc != nil {
		t.Fatal("a service was returned alongside the error")
	}
	var invalid *auth.InvalidFactorError
	if !errors.As(err, &invalid) {
		t.Fatalf("want *auth.InvalidFactorError, got %T", err)
	}
}

// TestUnroutedFactorServiceIsOneTenantsStore records the contract of the
// per-tenant service, which is what made go-qrdb#393 possible: it reads NO
// tenant from its context, by design, because the tenant is the store it was
// built over. This is the reproduction the issue described — the same
// assertion reversed — and it is kept so a future change that wires the bare
// service onto a shared store has to delete a test that says why not to.
func TestUnroutedFactorServiceIsOneTenantsStore(t *testing.T) {
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: newAFMockKV()})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	cred := []byte("the-same-credential-blob")
	if err := svc.Add(ctxFor("acme"), 1001, mtlsFactor("factor-a", 1001, cred)); err != nil {
		t.Fatalf("Add: %v", err)
	}
	got, err := svc.LookupByCredentialKey(ctxFor("globex"), auth.AuthFactorMTLS, cred)
	if err != nil {
		t.Fatalf("the per-tenant service is context-blind and must still resolve: %v", err)
	}
	if got.ID != "factor-a" {
		t.Fatalf("resolved %q, want factor-a", got.ID)
	}
}

// TestUnroutedFactorServiceAcceptsAKVStore asserts the per-tenant service
// builds over a kvstore.KVStore as well as a KVServicer — the narrowing that
// lets the router hand it a resolved store directly — and that a missing key
// reported as (nil, nil) rather than as an error still reads as absent.
func TestUnroutedFactorServiceAcceptsAKVStore(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: store})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService over a KVStore: %v", err)
	}
	if _, err := svc.Get(context.Background(), "absent"); err == nil {
		t.Fatal("an absent factor read back as present")
	}
	if err := svc.Add(context.Background(), 3, mtlsFactor("kvstore-factor", 3, []byte("c"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	got, err := svc.LookupByCredentialKey(context.Background(), auth.AuthFactorMTLS, []byte("c"))
	if err != nil {
		t.Fatalf("LookupByCredentialKey: %v", err)
	}
	if got.ID != "kvstore-factor" {
		t.Fatalf("resolved %q", got.ID)
	}
}

// factorIDs renders a factor slice as its ids, for failure messages.
func factorIDs(factors []*auth.AuthFactor) string {
	ids := make([]string, 0, len(factors))
	for _, f := range factors {
		ids = append(ids, f.ID)
	}
	return "[" + strings.Join(ids, " ") + "]"
}

// ---------------------------------------------------------------------------
// Routing by the USER id the call names
// ---------------------------------------------------------------------------

// TestRoutedFactorEnrolmentFollowsTheUsersTenant asserts an enrolment by a
// context naming no tenant never lands in an isolated tenant's store: the
// owning tenant's claim is in its own home, so the system index has nothing
// to route by, and the record stays with the caller. A composer that enrols
// for an isolated tenant's user does so on that tenant's context.
func TestRoutedFactorEnrolmentFollowsTheUsersTenant(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	owners, err := tenant.NewResolvedIdentityIndex(h.res)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}
	// acme is isolated (ruling 1897): its claim lives in its own home, and
	// the system index never names it.
	if _, err := owners.Record(context.Background(), tenant.IdentityUser, tenant.IdentityID(55), "acme"); err != nil {
		t.Fatalf("Record: %v", err)
	}
	if claim, ok, err := owners.Lookup(context.Background(), tenant.IdentityUser, tenant.IdentityID(55)); err != nil || ok {
		t.Fatalf("system index Lookup = %+v, %v, %v; want no claim for an isolated tenant's user", claim, ok, err)
	}

	cred := []byte("enrolled-without-a-tenant-context")
	// A privileged (system) context naming no tenant of its own does not
	// reach acme: the system-tenant lift was removed (owner ruling,
	// 2026-10-01), and with no claim to follow the enrolment stays in the
	// caller's own tenant.
	if err := h.svc.Add(context.Background(), 55, mtlsFactor("owner-routed", 55, cred)); err != nil {
		t.Fatalf("Add under the system tenant: %v", err)
	}
	if _, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, cred); err == nil {
		t.Fatal("a system-context enrolment resolved from acme")
	}
	if _, err := h.svc.LookupByCredentialKey(context.Background(), auth.AuthFactorMTLS, cred); err != nil {
		t.Fatalf("the enrolment does not resolve in the system tenant that made it: %v", err)
	}
}

// TestRoutedFactorEnrolmentRefusesAnotherTenantsUser asserts a tenant caller
// cannot bind a credential of its choosing to a user id owned by another
// tenant. Routing such a write to the caller's own tenant would leave the
// boundary resting on the downstream user lookup refusing the same read.
func TestRoutedFactorEnrolmentRefusesAnotherTenantsUser(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	owners, err := tenant.NewResolvedIdentityIndex(h.res)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}
	// Every customer tenant is isolated (ruling 1897), so its users are
	// claimed in its own home and never in the system index; the system
	// tenant's users are the ones the index names. A customer tenant
	// enrolling a credential for one of them is the cross-tenant write.
	if _, err := owners.Record(context.Background(), tenant.IdentityUser, tenant.IdentityID(66), tenantid.System); err != nil {
		t.Fatalf("Record: %v", err)
	}

	cred := []byte("a-credential-globex-chose")
	err = h.svc.Add(ctxFor("globex"), 66, mtlsFactor("forged", 66, cred))
	var denied *tenant.CrossTenantDeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("want *tenant.CrossTenantDeniedError, got %T: %v", err, err)
	}
	for _, tenantID := range []string{tenantid.System, "acme", "globex"} {
		if _, err := h.svc.LookupByCredentialKey(ctxFor(tenantID), auth.AuthFactorMTLS, cred); err == nil {
			t.Fatalf("the refused enrolment is resolvable under %s", tenantID)
		}
	}

	// The same refusal on the attested path, which is the other way a factor
	// is written.
	err = h.svc.(AttestationRecorder).AddAttested(ctxFor("globex"), 66,
		mtlsFactor("forged-attested", 66, []byte("another-cred")), auth.Unattested())
	if !errors.As(err, &denied) {
		t.Fatalf("AddAttested: want *tenant.CrossTenantDeniedError, got %T: %v", err, err)
	}
}

// TestRoutedFactorReadsOfAnotherTenantsUserFindNothing asserts the READ side
// takes the forgiving branch pkg/user's by-id reads take: a caller that may
// not reach the owning tenant is routed to its own, where it finds nothing.
// It must not error, and it must not disclose where the id lives.
func TestRoutedFactorReadsOfAnotherTenantsUserFindNothing(t *testing.T) {
	h := newFactorTenantHarness(t, "acme", "globex")
	owners, err := tenant.NewResolvedIdentityIndex(h.res)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}
	if _, err := owners.Record(context.Background(), tenant.IdentityUser, tenant.IdentityID(77), "acme"); err != nil {
		t.Fatalf("Record: %v", err)
	}
	if err := h.svc.Add(ctxFor("acme"), 77, mtlsFactor("acme-owned", 77, []byte("cred-77"))); err != nil {
		t.Fatalf("Add: %v", err)
	}

	factors, err := h.svc.List(ctxFor("globex"), 77)
	if err != nil {
		t.Fatalf("List from a foreign tenant errored: %v", err)
	}
	if len(factors) != 0 {
		t.Fatalf("List from a foreign tenant returned %s", factorIDs(factors))
	}
	has, err := h.svc.(ActiveFactorChecker).HasActiveFactor(ctxFor("globex"), 77)
	if err != nil {
		t.Fatalf("HasActiveFactor from a foreign tenant errored: %v", err)
	}
	if has {
		t.Fatal("a foreign tenant sees acme's user as having an active factor")
	}

	// The owning tenant still sees it.
	factors, err = h.svc.List(ctxFor("acme"), 77)
	if err != nil || len(factors) != 1 {
		t.Fatalf("owning tenant List = %v, %v", factorIDs(factors), err)
	}
}

// TestRoutedFactorUnindexedUserStaysWithTheCaller asserts a user id with no
// claim — a single-tenant composition records none — routes to the caller's
// own tenant on both the read and the write path, which is the behaviour that
// keeps an unrouted-looking deployment working.
func TestRoutedFactorUnindexedUserStaysWithTheCaller(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	cred := []byte("unindexed-user-credential")
	if err := h.svc.Add(ctxFor("acme"), 4242, mtlsFactor("unindexed", 4242, cred)); err != nil {
		t.Fatalf("Add for an unindexed user: %v", err)
	}
	got, err := h.svc.LookupByCredentialKey(ctxFor("acme"), auth.AuthFactorMTLS, cred)
	if err != nil {
		t.Fatalf("LookupByCredentialKey: %v", err)
	}
	if got.ID != "unindexed" {
		t.Fatalf("resolved %q", got.ID)
	}
	factors, err := h.svc.List(ctxFor("acme"), 4242)
	if err != nil || len(factors) != 1 {
		t.Fatalf("List = %v, %v", factorIDs(factors), err)
	}
}

// TestRoutedFactorZeroUserIDReachesTheStoresValidation asserts a zero user id
// is not turned into an index lookup: the store answers with its own
// validation error, as every other caller of it expects.
func TestRoutedFactorZeroUserIDReachesTheStoresValidation(t *testing.T) {
	h := newFactorTenantHarness(t, "acme")
	var invalid *auth.InvalidFactorError

	err := h.svc.Add(ctxFor("acme"), 0, mtlsFactor("zero", 0, []byte("c")))
	if !errors.As(err, &invalid) {
		t.Fatalf("Add: want *auth.InvalidFactorError, got %T: %v", err, err)
	}
	if _, err := h.svc.List(ctxFor("acme"), 0); !errors.As(err, &invalid) {
		t.Fatalf("List: want *auth.InvalidFactorError, got %T: %v", err, err)
	}
	if _, err := h.svc.(ActiveFactorChecker).HasActiveFactor(ctxFor("acme"), 0); !errors.As(err, &invalid) {
		t.Fatalf("HasActiveFactor: want *auth.InvalidFactorError, got %T: %v", err, err)
	}
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// spkiMtlsFactor builds an mtls factor carrying both the legacy
// SHA-256(cert) credential and the renewal-stable SPKI credential.
func spkiMtlsFactor(id string, userID uint64, cred, spki []byte) *auth.AuthFactor {
	f := mtlsFactor(id, userID, cred)
	f.SPKICredential = spki
	return f
}

// ---------------------------------------------------------------------------
// Add — SPKI lookup index
// ---------------------------------------------------------------------------

func TestAdd_writesSPKILookupIndex(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()

	spki := []byte("spki-digest-1")
	if err := svc.Add(ctx, 1, spkiMtlsFactor("f1", 1, []byte("cert-digest-1"), spki)); err != nil {
		t.Fatalf("Add: %v", err)
	}

	// Resolves through the SPKI key...
	f, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, spki)
	if err != nil {
		t.Fatalf("LookupByCredentialKey(spki): %v", err)
	}
	if f.ID != "f1" {
		t.Fatalf("SPKI lookup resolved %q, want f1", f.ID)
	}

	// ...and still through the legacy credential key.
	f, err = svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("cert-digest-1"))
	if err != nil {
		t.Fatalf("LookupByCredentialKey(credential): %v", err)
	}
	if f.ID != "f1" {
		t.Fatalf("credential lookup resolved %q, want f1", f.ID)
	}
}

func TestAdd_withoutSPKICredential_noSPKIIndex(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()

	if err := svc.Add(ctx, 1, mtlsFactor("f1", 1, []byte("cert-digest-1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}

	_, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("spki-digest-1"))
	var notFound *auth.FactorNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected FactorNotFoundError for absent SPKI index, got %v", err)
	}
}

func TestAdd_spkiCollisionRejected(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()

	spki := []byte("spki-digest-shared")
	if err := svc.Add(ctx, 1, spkiMtlsFactor("f1", 1, []byte("cert-digest-1"), spki)); err != nil {
		t.Fatalf("Add f1: %v", err)
	}

	err := svc.Add(ctx, 2, spkiMtlsFactor("f2", 2, []byte("cert-digest-2"), spki))
	var exists *auth.FactorAlreadyExistsError
	if !errors.As(err, &exists) {
		t.Fatalf("expected FactorAlreadyExistsError, got %v", err)
	}
	if exists.FactorID != "f1" {
		t.Fatalf("collision reported factor %q, want f1", exists.FactorID)
	}
}

func TestAdd_spkiCollisionRejectedEvenWhenRevoked(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()

	spki := []byte("spki-digest-shared")
	if err := svc.Add(ctx, 1, spkiMtlsFactor("f1", 1, []byte("cert-digest-1"), spki)); err != nil {
		t.Fatalf("Add f1: %v", err)
	}
	// Add a second active factor so Remove does not trip the last-factor
	// guard, then soft-delete f1.
	if err := svc.Add(ctx, 1, fido2Factor("f-keep", 1, []byte("fido2-cred"))); err != nil {
		t.Fatalf("Add f-keep: %v", err)
	}
	if err := svc.Remove(ctx, "f1", false); err != nil {
		t.Fatalf("Remove f1: %v", err)
	}

	// Index entries are not cleaned on soft-delete; the collision check
	// mirrors the pre-existing Credential behaviour.
	err := svc.Add(ctx, 2, spkiMtlsFactor("f2", 2, []byte("cert-digest-2"), spki))
	var exists *auth.FactorAlreadyExistsError
	if !errors.As(err, &exists) {
		t.Fatalf("expected FactorAlreadyExistsError against revoked factor, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Rotate — renewal with the same keypair
// ---------------------------------------------------------------------------

func TestRotate_sameSPKIRenewalRepointsIndex(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()

	spki := []byte("spki-digest-stable")
	if err := svc.Add(ctx, 1, spkiMtlsFactor("f1", 1, []byte("cert-digest-old"), spki)); err != nil {
		t.Fatalf("Add f1: %v", err)
	}

	// Renewal: new certificate (new Credential), same keypair (same SPKI).
	renewed := spkiMtlsFactor("f2", 1, []byte("cert-digest-new"), spki)
	if err := svc.Rotate(ctx, "f1", renewed); err != nil {
		t.Fatalf("Rotate: %v", err)
	}

	// The SPKI index now points at the new factor — login with the renewed
	// certificate keeps working through the renewal-stable key.
	f, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, spki)
	if err != nil {
		t.Fatalf("LookupByCredentialKey(spki) after rotate: %v", err)
	}
	if f.ID != "f2" {
		t.Fatalf("SPKI lookup resolved %q after rotate, want f2", f.ID)
	}

	// The new credential resolves too.
	f, err = svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("cert-digest-new"))
	if err != nil {
		t.Fatalf("LookupByCredentialKey(new credential): %v", err)
	}
	if f.ID != "f2" {
		t.Fatalf("new credential resolved %q, want f2", f.ID)
	}

	// The old credential's index still points at the revoked old factor.
	_, err = svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("cert-digest-old"))
	var revoked *auth.FactorRevokedError
	if !errors.As(err, &revoked) {
		t.Fatalf("expected FactorRevokedError via old credential, got %v", err)
	}
}

func TestRotate_spkiCollisionWithOtherFactorRejected(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()

	if err := svc.Add(ctx, 1, spkiMtlsFactor("f1", 1, []byte("cert-digest-1"), []byte("spki-a"))); err != nil {
		t.Fatalf("Add f1: %v", err)
	}
	if err := svc.Add(ctx, 1, spkiMtlsFactor("f2", 1, []byte("cert-digest-2"), []byte("spki-b"))); err != nil {
		t.Fatalf("Add f2: %v", err)
	}

	// Rotating f1 onto f2's SPKI must be rejected.
	err := svc.Rotate(ctx, "f1", spkiMtlsFactor("f3", 1, []byte("cert-digest-3"), []byte("spki-b")))
	var exists *auth.FactorAlreadyExistsError
	if !errors.As(err, &exists) {
		t.Fatalf("expected FactorAlreadyExistsError, got %v", err)
	}
	if exists.FactorID != "f2" {
		t.Fatalf("collision reported factor %q, want f2", exists.FactorID)
	}
}

// ---------------------------------------------------------------------------
// Persistence round trip
// ---------------------------------------------------------------------------

func TestGet_roundTripsSPKICredential(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()

	spki := []byte("spki-digest-1")
	if err := svc.Add(ctx, 1, spkiMtlsFactor("f1", 1, []byte("cert-digest-1"), spki)); err != nil {
		t.Fatalf("Add: %v", err)
	}
	f, err := svc.Get(ctx, "f1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(f.SPKICredential) != string(spki) {
		t.Fatalf("SPKICredential round trip mismatch: got %q", f.SPKICredential)
	}
}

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

// TableService's UserSequencer half -- the service side of PostgreSQL's
// CREATE SEQUENCE / nextval() / DROP SEQUENCE -- had no unit coverage. Its
// drop verb is the sibling of the collection leak go-qrdb#411 reports:
// DROP SEQUENCE is the only caller of ResetUserSequence, so routing it to
// SequenceServicer.Delete reclaims the counter key with no change to
// anything a SQL client can observe.

func TestTableService_NextUserSequenceValue_StartsAtOneAndAdvances(t *testing.T) {
	svc, _ := newTestTableService()
	ctx := context.Background()

	first, err := svc.NextUserSequenceValue(ctx, "shop", "order_id_seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(1), first, "sequences materialize on first use and start at 1")

	second, err := svc.NextUserSequenceValue(ctx, "shop", "order_id_seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(2), second)
}

// TestTableService_NextUserSequenceValue_NamespacedAwayFromInternalCounters
// keeps a client-named sequence off an internal allocator's key. A client
// naming its sequence "__tableid" must not be able to read, advance or drop
// the TableID counter.
func TestTableService_NextUserSequenceValue_NamespacedAwayFromInternalCounters(t *testing.T) {
	svc, store := newTestTableService()
	ctx := context.Background()

	_, err := svc.NextUserSequenceValue(ctx, "shop", tableIDSequenceName)
	require.NoError(t, err)

	_, err = store.Get(ctx, tableSequenceKey("shop", UserSequenceName(tableIDSequenceName)))
	require.NoError(t, err, "the client sequence must live under the client namespace")

	_, err = store.Get(ctx, tableSequenceKey("shop", tableIDSequenceName))
	var notFound *KeyNotFoundError
	require.ErrorAs(t, err, &notFound, "naming a client sequence after an internal counter must not touch that counter's key")
}

// TestTableService_ResetUserSequence_ReclaimsTheCounterKey is the point of
// the change: DROP SEQUENCE used to write a zero counter, leaving a key per
// dropped sequence behind forever.
func TestTableService_ResetUserSequence_ReclaimsTheCounterKey(t *testing.T) {
	svc, store := newTestTableService()
	ctx := context.Background()
	key := tableSequenceKey("shop", UserSequenceName("order_id_seq"))

	_, err := svc.NextUserSequenceValue(ctx, "shop", "order_id_seq")
	require.NoError(t, err)
	_, err = store.Get(ctx, key)
	require.NoError(t, err)

	require.NoError(t, svc.ResetUserSequence(ctx, "shop", "order_id_seq"))

	_, err = store.Get(ctx, key)
	var notFound *KeyNotFoundError
	require.ErrorAs(t, err, &notFound, "DROP SEQUENCE must reclaim the counter key, not zero it")
}

// TestTableService_ResetUserSequence_ObservableEffectIsUnchanged is the
// control: under materialize-on-first-use, delete and reset leave the same
// state as far as a SQL client is concerned, which is why reclaiming the
// key is not a behaviour change.
func TestTableService_ResetUserSequence_ObservableEffectIsUnchanged(t *testing.T) {
	svc, _ := newTestTableService()
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		_, err := svc.NextUserSequenceValue(ctx, "shop", "order_id_seq")
		require.NoError(t, err)
	}

	require.NoError(t, svc.ResetUserSequence(ctx, "shop", "order_id_seq"))

	again, err := svc.NextUserSequenceValue(ctx, "shop", "order_id_seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(1), again, "a re-created sequence starts at 1, exactly as drop-and-recreate does in PostgreSQL")
}

func TestTableService_ResetUserSequence_UnknownSequenceIsSuccess(t *testing.T) {
	svc, _ := newTestTableService()
	ctx := context.Background()

	require.NoError(t, svc.ResetUserSequence(ctx, "shop", "never_created"),
		"DROP SEQUENCE on a name nothing ever allocated from is a no-op, not an error")
	require.NoError(t, svc.ResetUserSequence(ctx, "shop", "never_created"))
}

func TestTableService_ResetUserSequence_SiblingSequencesSurvive(t *testing.T) {
	svc, _ := newTestTableService()
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		_, err := svc.NextUserSequenceValue(ctx, "shop", "keep_seq")
		require.NoError(t, err)
	}
	_, err := svc.NextUserSequenceValue(ctx, "shop", "drop_seq")
	require.NoError(t, err)

	require.NoError(t, svc.ResetUserSequence(ctx, "shop", "drop_seq"))

	next, err := svc.NextUserSequenceValue(ctx, "shop", "keep_seq")
	require.NoError(t, err)
	assert.Equal(t, uint64(4), next, "dropping one client sequence must not disturb another")
}

func TestTableService_ResetUserSequence_Validation(t *testing.T) {
	svc, _ := newTestTableService()
	ctx := context.Background()

	var emptyDB *SequenceEmptyDatabaseError
	assert.ErrorAs(t, svc.ResetUserSequence(ctx, "", "order_id_seq"), &emptyDB)
}

func TestUserSequenceName_IsPrefixed(t *testing.T) {
	assert.Equal(t, "__usq:order_id_seq", UserSequenceName("order_id_seq"))
	assert.Equal(t, "__usq:", UserSequenceName(""))
}

// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// interposingStore runs before once, just ahead of the first guarded batch
// that writes a factor primary: the point where a writer has read the record
// and decided its write, but the write has not landed.
type interposingStore struct {
	*kvstoretest.GuardedMemoryStore
	before func()
}

func (s *interposingStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if s.before != nil {
		for _, w := range writes {
			if !w.Delete && strings.HasPrefix(w.Key, userFactorPrimaryPrefix) {
				before := s.before
				s.before = nil
				before()
				break
			}
		}
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// A Relabel or MarkUsed that read the factor before a Purge -- run here by a
// second service over the same store, as another node would, so the service
// mutex does not order them -- fails its guard after the Purge, and its retry
// finds the factor gone. The purged credential is never recreated.
func TestFactorUpdate_ReadBeforePurge_CannotRecreatePurgedFactor(t *testing.T) {
	cases := map[string]func(UserAuthFactorServicer, context.Context) error{
		"Relabel": func(svc UserAuthFactorServicer, ctx context.Context) error {
			return svc.Relabel(ctx, "f1", "renamed")
		},
		"MarkUsed": func(svc UserAuthFactorServicer, ctx context.Context) error {
			return svc.MarkUsed(ctx, "f1", time.Now().UTC())
		},
	}
	for name, update := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			kv := &interposingStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
			newSvc := func() UserAuthFactorServicer {
				svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{
					KV:               kv,
					UserStateUpdater: newStubUserStateUpdater(),
				})
				if err != nil {
					t.Fatalf("NewUserAuthFactorService: %v", err)
				}
				return svc
			}
			writer, purgingNode := newSvc(), newSvc()
			if err := writer.Add(ctx, 1, mtlsFactor("f1", 1, []byte("k1"))); err != nil {
				t.Fatalf("Add: %v", err)
			}

			purged := -1
			kv.before = func() {
				n, err := purgingNode.(UserAuthFactorPurger).Purge(ctx, 1)
				if err != nil {
					t.Errorf("Purge: %v", err)
				}
				purged = n
			}
			err := update(writer, ctx)
			if purged != 1 {
				t.Fatalf("Purge under the update removed %d factors, want 1", purged)
			}
			if !errors.Is(err, auth.ErrFactorNotFound) {
				t.Fatalf("%s after Purge = %v, want ErrFactorNotFound", name, err)
			}
			assertNoPrimary(t, kv, "f1")
			if _, err := writer.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("k1")); !errors.Is(err, auth.ErrFactorNotFound) {
				t.Fatalf("credential after the refused %s = %v, want ErrFactorNotFound", name, err)
			}
		})
	}
}

// A sealed set refuses Relabel and MarkUsed outright, even with the factor's
// primary still in place, as a part-way Purge leaves it.
func TestFactorUpdate_RefusesSealedSet(t *testing.T) {
	ctx := context.Background()
	svc, _ := newPurger(t)
	if err := svc.Add(ctx, 1, mtlsFactor("f1", 1, []byte("k1"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	store := svc.(*userAuthFactorService)
	if _, err := store.commitFactorSet(ctx, store.atomicStore(), 1, func(set *factorSet) error {
		set.Sealed = true
		return nil
	}); err != nil {
		t.Fatalf("seal: %v", err)
	}
	var sealed *FactorSetSealedError
	if err := svc.Relabel(ctx, "f1", "renamed"); !errors.As(err, &sealed) {
		t.Fatalf("Relabel of a sealed set = %v, want FactorSetSealedError", err)
	}
	if err := svc.MarkUsed(ctx, "f1", time.Now().UTC()); !errors.As(err, &sealed) {
		t.Fatalf("MarkUsed of a sealed set = %v, want FactorSetSealedError", err)
	}
	got, err := svc.Get(ctx, "f1")
	if err != nil || got.Label == "renamed" || got.LastUsedAt != nil {
		t.Fatalf("factor after the refused updates = %+v, %v; want unchanged", got, err)
	}
}

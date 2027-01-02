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
	"log/slog"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// ---------------------------------------------------------------------------
// In-test stubs
// ---------------------------------------------------------------------------

// wiringTestAuthFactorSvc is a no-op AuthFactorServicer used to verify that
// an explicitly supplied service is not replaced by ensureAuthFactorService.
type wiringTestAuthFactorSvc struct{ service.AuthFactorServicer }

// ---------------------------------------------------------------------------
// Fake authfactors.Factor for wiring tests — no real crypto, no real I/O.
// ---------------------------------------------------------------------------

// fakeAuthFactor is a trivial authfactors.Factor implementation used only to
// populate a FactorRegistry in unit tests. It never performs real
// cryptographic operations.
type fakeAuthFactor struct{ name string }

func (f *fakeAuthFactor) Name() string { return f.name }

func (f *fakeAuthFactor) Enroll(_ context.Context, _ *authfactors.EnrollParams) (*authfactors.Enrollment, error) {
	return &authfactors.Enrollment{
		EnrollmentID: "enroll-1",
		FactorName:   f.name,
		EnrolledAt:   time.Now().UTC(),
	}, nil
}

func (f *fakeAuthFactor) Challenge(_ context.Context, _ *authfactors.Enrollment) (*authfactors.Challenge, error) {
	return &authfactors.Challenge{
		ChallengeID:  "challenge-1",
		EnrollmentID: "enroll-1",
		Nonce:        []byte("nonce"),
		ExpiresAt:    time.Now().Add(time.Minute).UTC(),
	}, nil
}

func (f *fakeAuthFactor) Verify(_ context.Context, _ *authfactors.Challenge, _ *authfactors.Response) error {
	return nil
}

var _ authfactors.Factor = (*fakeAuthFactor)(nil)

// newPopulatedRegistry returns a FactorRegistry with one fake factor registered.
func newPopulatedRegistry() *authfactors.FactorRegistry {
	reg := authfactors.NewFactorRegistry()
	_ = reg.Register(&fakeAuthFactor{name: "fake"})
	return reg
}

// ---------------------------------------------------------------------------
// TestEnsureAuthFactorService_WithFactorRegistry
//
// Start() with a populated FactorRegistry AND a tenant store resolver, and no
// explicit WithAuthFactorService, must construct s.opts.authFactorSvc
// automatically.
// ---------------------------------------------------------------------------

func TestEnsureAuthFactorService_WithFactorRegistry(t *testing.T) {
	t.Parallel()

	reg := newPopulatedRegistry()
	cfg := testConfig(t, false, false) // no protocols → Start() exits quickly

	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithFactorRegistry(reg),
		WithTenantStoreResolver(newWiringStoreResolver(t)),
	)

	if err := srv.Start(); err != nil {
		t.Fatalf("Start() with FactorRegistry: %v", err)
	}
	defer srv.Stop()

	if srv.opts.authFactorSvc == nil {
		t.Fatal("ensureAuthFactorService: authFactorSvc is nil after Start() with FactorRegistry")
	}
}

// ---------------------------------------------------------------------------
// TestEnsureAuthFactorService_NoResolverFailsConstruction
//
// go-qrdb#464 refusal: with a FactorRegistry but NO tenant store resolver,
// Start() FAILS with ErrAuthFactorTenantRoutingRequired rather than booting
// successfully with the surface silently omitted. WithFactorRegistry's own
// contract promises every transport exposes this surface automatically;
// succeeding here would break that promise silently — every transport would
// answer Unimplemented despite the caller having asked for the capability.
// ---------------------------------------------------------------------------

func TestEnsureAuthFactorService_NoResolverFailsConstruction(t *testing.T) {
	t.Parallel()

	reg := newPopulatedRegistry()
	cfg := testConfig(t, false, false)

	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithFactorRegistry(reg))

	err := srv.Start()
	if !errors.Is(err, ErrAuthFactorTenantRoutingRequired) {
		t.Fatalf("Start() without a resolver = %v, want ErrAuthFactorTenantRoutingRequired", err)
	}
	srv.Stop()

	if srv.opts.authFactorSvc != nil {
		t.Fatal("ensureAuthFactorService: a service was constructed with no tenant routing")
	}
}

// TestEnsureAuthFactorService_NoRegistryNoResolverStartsCleanly proves the
// failure above is conditioned on WithFactorRegistry having been supplied,
// not on the resolver's mere absence: a composition that never asked for the
// auth-factor surface (no FactorRegistry) must still start cleanly with no
// resolver at all — there is nothing here for it to have promised.
func TestEnsureAuthFactorService_NoRegistryNoResolverStartsCleanly(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t, false, false)
	srv := New(cfg, newMockKVService(), &mockAdminService{})

	if err := srv.Start(); err != nil {
		t.Fatalf("Start() without a registry or a resolver: %v", err)
	}
	defer srv.Stop()

	if srv.opts.authFactorSvc != nil {
		t.Fatal("ensureAuthFactorService: a service was constructed with no FactorRegistry")
	}
}

// ---------------------------------------------------------------------------
// TestEnsureAuthFactorService_RoutedServiceIsTenantScoped
//
// Verifies the auto-constructed service is the ROUTED one, by exercising the
// boundary rather than the type: a custodian factor enrolled under one tenant
// must not resolve a challenge issued under another. A wiring that silently
// reverted to the unrouted service would satisfy a non-nil check and fail
// this.
// ---------------------------------------------------------------------------

func TestEnsureAuthFactorService_RoutedServiceIsTenantScoped(t *testing.T) {
	t.Parallel()

	reg := newPopulatedRegistry()
	cfg := testConfig(t, false, false)
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithFactorRegistry(reg),
		WithTenantStoreResolver(newWiringStoreResolver(t)),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start(): %v", err)
	}
	defer srv.Stop()

	svc := srv.opts.authFactorSvc
	if svc == nil {
		t.Fatal("no auth-factor service was constructed")
	}

	acme := tenant.WithTenantID(context.Background(), "acme")
	globex := tenant.WithTenantID(context.Background(), "globex")

	enrollment, err := svc.EnrollFactor(acme, "fake", "custodian-1", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}

	if _, err := svc.ChallengeFactor(globex, enrollment.EnrollmentID); err == nil {
		t.Fatal("the auto-constructed service resolved an enrollment across tenants")
	}
	if _, err := svc.ChallengeFactor(acme, enrollment.EnrollmentID); err != nil {
		t.Fatalf("the enrolling tenant cannot resolve its own enrollment: %v", err)
	}
}

// ---------------------------------------------------------------------------
// TestEnsureAuthFactorService_NoRegistry
//
// Start() without any FactorRegistry must leave authFactorSvc nil.
// ---------------------------------------------------------------------------

func TestEnsureAuthFactorService_NoRegistry(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t, false, false)
	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))

	if err := srv.Start(); err != nil {
		t.Fatalf("Start() without FactorRegistry: %v", err)
	}
	defer srv.Stop()

	if srv.opts.authFactorSvc != nil {
		t.Fatal("ensureAuthFactorService: authFactorSvc should be nil when no FactorRegistry provided")
	}
}

// ---------------------------------------------------------------------------
// TestEnsureAuthFactorService_ExplicitServiceRetained
//
// When both WithAuthFactorService and WithFactorRegistry are supplied, the
// explicit instance must be retained unchanged (not replaced).
// ---------------------------------------------------------------------------

func TestEnsureAuthFactorService_ExplicitServiceRetained(t *testing.T) {
	t.Parallel()

	explicit := &wiringTestAuthFactorSvc{}
	reg := newPopulatedRegistry()
	cfg := testConfig(t, false, false)

	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithAuthFactorService(explicit),
		WithFactorRegistry(reg),
	)

	if err := srv.Start(); err != nil {
		t.Fatalf("Start() with explicit service + registry: %v", err)
	}
	defer srv.Stop()

	if srv.opts.authFactorSvc != service.AuthFactorServicer(explicit) {
		t.Fatal("ensureAuthFactorService: explicit AuthFactorServicer was replaced by auto-constructed one")
	}
}

// ---------------------------------------------------------------------------
// TestResolveCryptoOptions_SurfacesAuthFactorService
//
// ResolveCryptoOptions must include an explicit AuthFactorServicer in the
// returned CryptoOptions when one was passed via WithAuthFactorService.
// ---------------------------------------------------------------------------

func TestResolveCryptoOptions_SurfacesAuthFactorService(t *testing.T) {
	t.Parallel()

	svc := &wiringTestAuthFactorSvc{}
	crypto := ResolveCryptoOptions(WithAuthFactorService(svc))

	if crypto.AuthFactorService == nil {
		t.Fatal("ResolveCryptoOptions: AuthFactorService is nil despite WithAuthFactorService")
	}
	if crypto.AuthFactorService != service.AuthFactorServicer(svc) {
		t.Fatal("ResolveCryptoOptions: AuthFactorService is not the supplied instance")
	}
}

// TestResolveCryptoOptions_AuthFactorServiceNilWhenAbsent verifies that
// ResolveCryptoOptions returns nil AuthFactorService when none is supplied.
func TestResolveCryptoOptions_AuthFactorServiceNilWhenAbsent(t *testing.T) {
	t.Parallel()

	crypto := ResolveCryptoOptions()
	if crypto.AuthFactorService != nil {
		t.Fatal("ResolveCryptoOptions: expected nil AuthFactorService when option not supplied")
	}
}

// newWiringStoreResolver returns the PRODUCTION tenant store resolver over an
// in-memory store. The wiring under test turns on whether a resolver is
// present, and on the routed service it produces actually working, so a stub
// resolver would test the stub.
func newWiringStoreResolver(t *testing.T) tenant.StoreResolver {
	t.Helper()
	store := kvstore.NewMemoryKVStore()
	tenants, err := tenant.NewKVTenantService(store, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	resolver, err := tenant.NewStoreResolver(store, nil, tenants)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	return resolver
}

// ---------------------------------------------------------------------------
// In-test stubs
// ---------------------------------------------------------------------------

// wiringTestUserAuthFactorSvc is a no-op UserAuthFactorServicer used to
// verify that an explicitly supplied service is not replaced by
// ensureUserAuthFactorService.
type wiringTestUserAuthFactorSvc struct{ service.UserAuthFactorServicer }

// stubUserServiceForFactorWiring is a minimal user.UserServicer used only to
// satisfy the ensureUserAuthFactorService gate (userSvc != nil). No method is
// ever invoked by these tests.
type stubUserServiceForFactorWiring struct{ user.UserServicer }

// ---------------------------------------------------------------------------
// WithUserAuthFactorService
// ---------------------------------------------------------------------------

// TestWithUserAuthFactorService verifies that WithUserAuthFactorService
// stores the provided UserAuthFactorServicer on serverOptions.
func TestWithUserAuthFactorService(t *testing.T) {
	t.Parallel()
	svc := &wiringTestUserAuthFactorSvc{}
	var opts serverOptions
	WithUserAuthFactorService(svc)(&opts)
	if opts.userAuthFactorSvc != service.UserAuthFactorServicer(svc) {
		t.Error("WithUserAuthFactorService did not store the provided service")
	}
}

// TestWithUserAuthFactorService_ViaNewServer verifies the option propagates
// through New().
func TestWithUserAuthFactorService_ViaNewServer(t *testing.T) {
	svc := &wiringTestUserAuthFactorSvc{}
	cfg := testConfig(t, false, false)
	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithUserAuthFactorService(svc))
	if srv.opts.userAuthFactorSvc != service.UserAuthFactorServicer(svc) {
		t.Error("WithUserAuthFactorService not propagated via New()")
	}
}

// ---------------------------------------------------------------------------
// ensureUserAuthFactorService wiring
//
// This is the daemon-side analogue of sdk/go/node.go's buildLoginOpts: the
// M14 service is auto-constructed from the same KV servicer whenever a User
// service is configured and no explicit instance was supplied.
// ---------------------------------------------------------------------------

// TestEnsureUserAuthFactorService_WithUserService verifies that Start()
// auto-constructs userAuthFactorSvc when a User service AND a tenant store
// resolver are configured and no explicit UserAuthFactorServicer was supplied.
func TestEnsureUserAuthFactorService_WithUserService(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t, false, false) // no protocols → Start() exits quickly
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithUserService(&stubUserServiceForFactorWiring{}),
		WithTenantStoreResolver(newWiringStoreResolver(t)),
	)

	if err := srv.Start(); err != nil {
		t.Fatalf("Start() with WithUserService: %v", err)
	}
	defer srv.Stop()

	if srv.opts.userAuthFactorSvc == nil {
		t.Fatal("ensureUserAuthFactorService: userAuthFactorSvc is nil after Start() with WithUserService")
	}
}

// TestEnsureUserAuthFactorService_NoUserService verifies that Start() leaves
// userAuthFactorSvc nil when no User service is configured — mirroring
// sdk/go/node.go's buildEmbeddedOpts, which only wires the login ceremony
// when svcNode.User != nil.
func TestEnsureUserAuthFactorService_NoUserService(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t, false, false)
	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA),
		WithTenantStoreResolver(newWiringStoreResolver(t)))

	if err := srv.Start(); err != nil {
		t.Fatalf("Start() without WithUserService: %v", err)
	}
	defer srv.Stop()

	if srv.opts.userAuthFactorSvc != nil {
		t.Fatal("ensureUserAuthFactorService: userAuthFactorSvc should be nil when no User service configured")
	}
}

// TestEnsureUserAuthFactorService_ExplicitServiceRetained verifies that when
// both WithUserAuthFactorService and WithUserService are supplied, the
// explicit instance is retained unchanged (not replaced by auto-construction).
func TestEnsureUserAuthFactorService_ExplicitServiceRetained(t *testing.T) {
	t.Parallel()

	explicit := &wiringTestUserAuthFactorSvc{}
	cfg := testConfig(t, false, false)

	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithUserAuthFactorService(explicit),
		WithUserService(&stubUserServiceForFactorWiring{}),
		WithTenantStoreResolver(newWiringStoreResolver(t)),
	)

	if err := srv.Start(); err != nil {
		t.Fatalf("Start() with explicit service + user service: %v", err)
	}
	defer srv.Stop()

	if srv.opts.userAuthFactorSvc != service.UserAuthFactorServicer(explicit) {
		t.Fatal("ensureUserAuthFactorService: explicit UserAuthFactorServicer was replaced by auto-constructed one")
	}
}

// TestEnsureUserAuthFactorService_NoResolverFailsClosed verifies the
// go-qrdb#393 refusal: with a User service but NO tenant store resolver,
// Start() constructs no auth-factor service at all rather than one serving
// every tenant out of a single keyspace. The surface is withheld; it is never
// served unrouted.
func TestEnsureUserAuthFactorService_NoResolverFailsClosed(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t, false, false)
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithUserService(&stubUserServiceForFactorWiring{}),
	)

	if err := srv.Start(); err != nil {
		t.Fatalf("Start() without a resolver: %v", err)
	}
	defer srv.Stop()

	if srv.opts.userAuthFactorSvc != nil {
		t.Fatal("ensureUserAuthFactorService: a service was constructed with no tenant routing")
	}
}

// TestEnsureUserAuthFactorService_RoutedServiceIsTenantScoped verifies the
// auto-constructed service is the ROUTED one, by exercising the boundary
// rather than the type: a factor enrolled under one tenant must not resolve a
// lookup made under another. A wiring that silently reverted to the unrouted
// service would satisfy a non-nil check and fail this.
func TestEnsureUserAuthFactorService_RoutedServiceIsTenantScoped(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t, false, false)
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithUserService(&stubUserServiceForFactorWiring{}),
		WithTenantStoreResolver(newWiringStoreResolver(t)),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start(): %v", err)
	}
	defer srv.Stop()

	svc := srv.opts.userAuthFactorSvc
	if svc == nil {
		t.Fatal("no auth-factor service was constructed")
	}
	cred := []byte("wiring-credential")
	acme := tenant.WithTenantID(context.Background(), "acme")
	globex := tenant.WithTenantID(context.Background(), "globex")
	if err := svc.Add(acme, 1, &auth.AuthFactor{
		ID: "wired", UserID: 1, Type: auth.AuthFactorMTLS, Credential: cred,
	}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if _, err := svc.LookupByCredentialKey(globex, auth.AuthFactorMTLS, cred); err == nil {
		t.Fatal("the auto-constructed service resolved across tenants")
	}
	if _, err := svc.LookupByCredentialKey(acme, auth.AuthFactorMTLS, cred); err != nil {
		t.Fatalf("the enrolling tenant cannot resolve its own factor: %v", err)
	}
}

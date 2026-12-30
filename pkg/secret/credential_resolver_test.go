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

package secret_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secret"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// fakeRetriever implements CredentialRetriever for unit tests.
type fakeRetriever struct {
	fn     func(ctx context.Context, name string) ([]byte, error)
	called bool
}

func (f *fakeRetriever) CredentialRetrieveBuffer(ctx context.Context, name string) (*secure.Buffer, error) {
	f.called = true
	v, err := f.fn(ctx, name)
	if err != nil {
		return nil, err
	}
	return secure.NewBufferFromBytes(v)
}

// mustBuffer returns a protected buffer holding s.
func mustBuffer(t *testing.T, s string) *secure.Buffer {
	t.Helper()
	buf, err := secure.NewBufferFromBytes([]byte(s))
	if err != nil {
		t.Fatalf("NewBufferFromBytes: %v", err)
	}
	return buf
}

// bufferString reads buf's value and destroys it.
func bufferString(t *testing.T, buf *secure.Buffer) string {
	t.Helper()
	defer buf.Destroy()
	var s string
	if err := buf.WithBytes(func(b []byte) error {
		s = string(b)
		return nil
	}); err != nil {
		t.Fatalf("WithBytes: %v", err)
	}
	return s
}

func testDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// ---------- CredentialResolver ----------

func TestCredentialResolver_Resolves(t *testing.T) {
	retrieve := func(_ context.Context, name string) (*secure.Buffer, error) {
		if name == "db-password" {
			return mustBuffer(t, "super-secret"), nil
		}
		return nil, errors.New("not found")
	}
	res := secret.NewCredentialResolver(retrieve)

	sv, err := res.Resolve(context.Background(), "credential://db-password")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if plain := plaintextOf(t, sv); plain != "super-secret" {
		t.Errorf("got %q, want super-secret", plain)
	}
	if sv.Strategy != secret.StrategyCredential {
		t.Errorf("strategy = %s, want credential", sv.Strategy)
	}
}

func TestCredentialResolver_EmptyName(t *testing.T) {
	res := secret.NewCredentialResolver(func(_ context.Context, _ string) (*secure.Buffer, error) {
		return mustBuffer(t, "v"), nil
	})

	_, err := res.Resolve(context.Background(), "credential://")
	var ive *secret.InvalidSecretURIError
	if !errors.As(err, &ive) {
		t.Fatalf("expected InvalidSecretURIError, got %T: %v", err, err)
	}
}

func TestCredentialResolver_RetrieveError(t *testing.T) {
	backendErr := errors.New("vault sealed")
	res := secret.NewCredentialResolver(func(_ context.Context, _ string) (*secure.Buffer, error) {
		return nil, backendErr
	})

	_, err := res.Resolve(context.Background(), "credential://db-password")
	var rfe *secret.ResolutionFailedError
	if !errors.As(err, &rfe) {
		t.Fatalf("expected ResolutionFailedError, got %T: %v", err, err)
	}
	if rfe.Scheme != "credential" {
		t.Errorf("scheme = %q, want credential", rfe.Scheme)
	}
	if !errors.Is(err, backendErr) {
		t.Error("Unwrap chain must reach the underlying backend error")
	}
}

func TestCredentialResolver_NotFound(t *testing.T) {
	res := secret.NewCredentialResolver(func(_ context.Context, _ string) (*secure.Buffer, error) {
		return nil, credentials.ErrCredentialNotFound
	})

	_, err := res.Resolve(context.Background(), "credential://missing")
	var nfe *secret.SecretNotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected SecretNotFoundError, got %T: %v", err, err)
	}
	if nfe.Scheme != "credential" || nfe.Name != "missing" {
		t.Errorf("SecretNotFoundError = %+v, want scheme=credential name=missing", nfe)
	}
}

func TestCredentialResolver_NilCtx(t *testing.T) {
	res := secret.NewCredentialResolver(func(_ context.Context, _ string) (*secure.Buffer, error) {
		return mustBuffer(t, "v"), nil
	})
	_, err := res.Resolve(nil, "credential://x") //nolint:staticcheck
	if !errors.Is(err, secret.ErrNilContext) {
		t.Errorf("expected ErrNilContext, got %v", err)
	}
}

func TestCredentialResolver_CanResolve(t *testing.T) {
	res := secret.NewCredentialResolver(nil)
	if !res.CanResolve("credential://x") {
		t.Error("expected CanResolve=true for credential:// prefix")
	}
	if res.CanResolve("kms://x") {
		t.Error("expected CanResolve=false for non-credential scheme")
	}
	if res.CanResolve("plain-value") {
		t.Error("expected CanResolve=false for plain value")
	}
}

func TestCredentialResolver_NilRetrieve(t *testing.T) {
	res := secret.NewCredentialResolver(nil)
	_, err := res.Resolve(context.Background(), "credential://db-password")
	var rfe *secret.ResolutionFailedError
	if !errors.As(err, &rfe) {
		t.Fatalf("nil retrieve must return ResolutionFailedError, got %T: %v", err, err)
	}
}

func TestCredentialResolverFromServicer(t *testing.T) {
	svc := &fakeRetriever{
		fn: func(_ context.Context, name string) ([]byte, error) {
			return []byte("val-" + name), nil
		},
	}
	res := secret.CredentialResolverFromServicer(svc)

	sv, err := res.Resolve(context.Background(), "credential://mykey")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if plain := plaintextOf(t, sv); plain != "val-mykey" {
		t.Errorf("got %q, want val-mykey", plain)
	}
}

// ---------- Protected-memory hand-off ----------

func TestNewSecretValueFromBuffer_SealsAndConsumesBuffer(t *testing.T) {
	buf := mustBuffer(t, "hunter2")

	sv, err := secret.NewSecretValueFromBuffer(context.Background(), "credential://x", buf, secret.StrategyCredential)
	if err != nil {
		t.Fatalf("NewSecretValueFromBuffer: %v", err)
	}
	defer sv.Clear()

	if got := plaintextOf(t, sv); got != "hunter2" {
		t.Errorf("plaintext = %q, want hunter2", got)
	}
	if sv.Strategy != secret.StrategyCredential {
		t.Errorf("strategy = %s, want credential", sv.Strategy)
	}
	if err := buf.WithBytes(func([]byte) error { return nil }); err == nil {
		t.Error("the source buffer must be consumed (destroyed) by NewSecretValueFromBuffer")
	}
}

func TestNewSecretValueFromBuffer_NilBufferFailsClosed(t *testing.T) {
	sv, err := secret.NewSecretValueFromBuffer(context.Background(), "credential://x", nil, secret.StrategyCredential)
	var sfe *secret.SealFailedError
	if !errors.As(err, &sfe) {
		t.Fatalf("expected SealFailedError, got %T: %v", err, err)
	}
	if sv != nil {
		t.Error("a failed seal must not return a SecretValue")
	}
}

func TestCredentialResolver_DestroysRetrievedBuffer(t *testing.T) {
	var retrieved *secure.Buffer
	res := secret.NewCredentialResolver(func(_ context.Context, _ string) (*secure.Buffer, error) {
		retrieved = mustBuffer(t, "once")
		return retrieved, nil
	})

	sv, err := res.Resolve(context.Background(), "credential://k")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	defer sv.Clear()

	if got := plaintextOf(t, sv); got != "once" {
		t.Errorf("plaintext = %q, want once", got)
	}
	if err := retrieved.WithBytes(func([]byte) error { return nil }); err == nil {
		t.Error("Resolve must destroy the buffer the retrieve function returned")
	}
}

func TestCredentialResolver_NilBufferWithoutErrorFailsClosed(t *testing.T) {
	res := secret.NewCredentialResolver(func(_ context.Context, _ string) (*secure.Buffer, error) {
		return nil, nil
	})

	_, err := res.Resolve(context.Background(), "credential://k")
	var rfe *secret.ResolutionFailedError
	if !errors.As(err, &rfe) {
		t.Fatalf("expected ResolutionFailedError, got %T: %v", err, err)
	}
}

// TestCredentialResolver_FailedRetrieveDestroysItsBuffer pins the cr1548a
// fix: a retrieve that fails yet hands back a buffer has that buffer
// destroyed, for a missing credential and for any other failure alike.
func TestCredentialResolver_FailedRetrieveDestroysItsBuffer(t *testing.T) {
	for _, cause := range []error{credentials.ErrCredentialNotFound, errors.New("backend down")} {
		var handed *secure.Buffer
		r := secret.NewCredentialResolver(func(context.Context, string) (*secure.Buffer, error) {
			buf, err := secure.NewBufferFromBytes([]byte("partial"))
			if err != nil {
				t.Fatalf("NewBufferFromBytes: %v", err)
			}
			handed = buf
			return buf, cause
		})
		if _, err := r.Resolve(context.Background(), "credential://db"); err == nil {
			t.Fatalf("cause %v: Resolve succeeded, want an error", cause)
		}
		if handed == nil || handed.IsAlive() {
			t.Fatalf("cause %v: the buffer a failing retrieve returned was not destroyed", cause)
		}
	}
}

// memoryHomes is a tenant.HomeStoreSource with one in-memory store per tenant.
type memoryHomes struct {
	mu     sync.Mutex
	stores map[string]*kvstoretest.GuardedMemoryStore
}

func (h *memoryHomes) EnsureHome(ctx context.Context, tenantID string) error {
	_, err := h.HomeStore(ctx, tenantID)
	return err
}

func (h *memoryHomes) HomeStore(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	store, ok := h.stores[tenantID]
	if !ok {
		store = kvstoretest.NewGuardedMemoryStore()
		h.stores[tenantID] = store
	}
	return store, nil
}

// tenantRetrieveFixture is a node with a system credential store and two
// tenants, acme and globex, each with a barrier of its own, whose credentials
// are written through the credential service's verbs.
type tenantRetrieveFixture struct {
	registry *seal.BarrierRegistry
	homes    *memoryHomes
	system   *credentials.CredentialService
	svc      service.CredentialServicer
}

func newTenantRetrieveFixture(t *testing.T) *tenantRetrieveFixture {
	t.Helper()
	ctx := context.Background()
	logger := testDiscardLogger()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("sys-pass"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	sysBarrier, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "system/root"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := sysBarrier.Initialize(ctx, seal.MustCredentials(ctx, []byte("sys-pass"))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	registry, err := seal.NewBarrierRegistry(logger, sysBarrier)
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	for _, id := range []string{"acme", "globex"} {
		ts, err := seal.NewSoftwareStrategy(ctx, []byte(id+"-pass"))
		if err != nil {
			t.Fatalf("NewSoftwareStrategy(%s): %v", id, err)
		}
		tb, err := registry.RegisterTenant(ctx, id, seal.NewMemoryBackend(), seal.BarrierConfig{}, ts)
		if err != nil {
			t.Fatalf("RegisterTenant(%s): %v", id, err)
		}
		if err := tb.Barrier().Initialize(ctx, seal.MustCredentials(ctx, []byte(id+"-pass"))); err != nil {
			t.Fatalf("Initialize(%s): %v", id, err)
		}
	}
	system, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, sysBarrier, logger)
	if err != nil {
		t.Fatalf("NewCredentialService: %v", err)
	}
	homes := &memoryHomes{stores: make(map[string]*kvstoretest.GuardedMemoryStore)}
	svc := service.NewCredentialService(system, service.WithCredentialTenantBarriers(registry))
	svc.(*service.CredentialService).SetTenantHomes(homes)
	return &tenantRetrieveFixture{registry: registry, homes: homes, system: system, svc: svc}
}

func (f *tenantRetrieveFixture) store(t *testing.T, ctx context.Context, name, value string) {
	t.Helper()
	if err := f.svc.CredentialStore(ctx, name, []byte(value)); err != nil {
		t.Fatalf("CredentialStore(%s): %v", name, err)
	}
}

// The tenant-scoped retrieve is no way round the hosting program's reserved
// names: the system store refuses one, a tenant's store does not.
func TestNewTenantScopedCredentialRetrieve_ReservedNameRefused(t *testing.T) {
	f := newTenantRetrieveFixture(t)
	system := context.Background()
	acme := tenant.WithTenantID(system, "acme")
	credentials.WithReservedPrefixes("app/")(f.system)
	if err := f.system.StoreCredential(system, "app/key", []byte("host")); err != nil {
		t.Fatal(err)
	}
	f.store(t, acme, "app/key", "acme-secret")

	retrieve := secret.NewTenantScopedCredentialRetrieve(f.registry, f.homes, f.system, nil)
	if _, err := retrieve(system, "app/key"); !errors.Is(err, credentials.ErrReservedCredentialName) {
		t.Errorf("system scope read a reserved name: err = %v", err)
	}
	buf, err := retrieve(acme, "app/key")
	if err != nil {
		t.Fatalf("acme reads its own credential: %v", err)
	}
	if got := bufferString(t, buf); got != "acme-secret" {
		t.Errorf("acme read %q, want its own value", got)
	}
	for scope, ctx := range map[string]context.Context{"system": system, "acme": acme} {
		if _, err := retrieve(ctx, credentials.ServicePrincipalNamePrefix+"id/cred"); !errors.Is(err, credentials.ErrReservedCredentialName) {
			t.Errorf("%s scope read a service principal's secret: err = %v", scope, err)
		}
	}
}

// The tenant-scoped retrieve reads the store the credential service's verbs
// write for the context's tenant: a tenant reads its own value, never another
// tenant's or the system's value of the same name, and a context with no
// tenant reads the system store.
func TestNewTenantScopedCredentialRetrieve_TenantIsolation(t *testing.T) {
	f := newTenantRetrieveFixture(t)
	system := context.Background()
	acme := tenant.WithTenantID(system, "acme")
	globex := tenant.WithTenantID(system, "globex")
	f.store(t, acme, "db-pass", "acme-secret")
	f.store(t, system, "db-pass", "system-secret")
	f.store(t, globex, "api-key", "globex-key")

	retrieve := secret.NewTenantScopedCredentialRetrieve(f.registry, f.homes, f.system, nil)

	buf, err := retrieve(acme, "db-pass")
	if err != nil {
		t.Fatalf("acme reads its own credential: %v", err)
	}
	if got := bufferString(t, buf); got != "acme-secret" {
		t.Errorf("acme read %q, want its own value", got)
	}

	buf, err = retrieve(system, "db-pass")
	if err != nil {
		t.Fatalf("system scope reads the system store: %v", err)
	}
	if got := bufferString(t, buf); got != "system-secret" {
		t.Errorf("system scope read %q, want the system value", got)
	}

	// globex has no db-pass of its own: neither acme's nor the system's.
	if buf, err := retrieve(globex, "db-pass"); !errors.Is(err, credentials.ErrCredentialNotFound) {
		if buf != nil {
			buf.Destroy()
		}
		t.Errorf("globex read another store's db-pass: err = %v", err)
	}
	// acme cannot read globex's credential.
	if buf, err := retrieve(acme, "api-key"); !errors.Is(err, credentials.ErrCredentialNotFound) {
		if buf != nil {
			buf.Destroy()
		}
		t.Errorf("acme read globex's api-key: err = %v", err)
	}
	// The system scope cannot read a tenant's credential.
	if buf, err := retrieve(system, "api-key"); !errors.Is(err, credentials.ErrCredentialNotFound) {
		if buf != nil {
			buf.Destroy()
		}
		t.Errorf("system scope read globex's api-key: err = %v", err)
	}
}

// A caller-supplied tenantIDFromCtx decides the scope: it is not overridden
// by the context's tenant, and reporting no tenant selects the system store.
func TestNewTenantScopedCredentialRetrieve_TenantIDFromCtx(t *testing.T) {
	f := newTenantRetrieveFixture(t)
	system := context.Background()
	f.store(t, tenant.WithTenantID(system, "globex"), "db-pass", "globex-secret")
	f.store(t, system, "db-pass", "system-secret")

	asGlobex := secret.NewTenantScopedCredentialRetrieve(f.registry, f.homes, f.system,
		func(context.Context) (string, bool) { return "globex", true })
	buf, err := asGlobex(system, "db-pass")
	if err != nil {
		t.Fatalf("globex retrieve: %v", err)
	}
	if got := bufferString(t, buf); got != "globex-secret" {
		t.Errorf("read %q, want globex's value", got)
	}

	noTenant := secret.NewTenantScopedCredentialRetrieve(f.registry, f.homes, f.system,
		func(context.Context) (string, bool) { return "", false })
	buf, err = noTenant(tenant.WithTenantID(system, "globex"), "db-pass")
	if err != nil {
		t.Fatalf("system retrieve: %v", err)
	}
	if got := bufferString(t, buf); got != "system-secret" {
		t.Errorf("read %q, want the system value", got)
	}
}

// A tenant request whose tenant store cannot be reached fails: it never
// falls back to the system store, even when the system holds the name.
func TestNewTenantScopedCredentialRetrieve_UnreachableTenantStoreFails(t *testing.T) {
	f := newTenantRetrieveFixture(t)
	system := context.Background()
	f.store(t, system, "db-pass", "system-secret")

	cases := []struct {
		name     string
		retrieve secret.CredentialRetrieveFunc
		tenantID string
		cause    error
	}{
		{"unknown tenant", secret.NewTenantScopedCredentialRetrieve(f.registry, f.homes, f.system, nil), "initech", seal.ErrTenantNotFound},
		{"no barrier registry", secret.NewTenantScopedCredentialRetrieve(nil, f.homes, f.system, nil), "acme", nil},
		{"no home store source", secret.NewTenantScopedCredentialRetrieve(f.registry, nil, f.system, nil), "acme", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf, err := tc.retrieve(tenant.WithTenantID(system, tc.tenantID), "db-pass")
			if buf != nil {
				buf.Destroy()
				t.Error("an unreachable tenant store returned a value")
			}
			if !errors.Is(err, secret.ErrTenantCredentialStoreUnavailable) {
				t.Fatalf("err = %v, want ErrTenantCredentialStoreUnavailable", err)
			}
			if tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Errorf("err = %v, want it to wrap %v", err, tc.cause)
			}
		})
	}
}

// A sealed tenant barrier refuses its tenant's reads rather than serving
// them from the system store.
func TestNewTenantScopedCredentialRetrieve_SealedTenantFails(t *testing.T) {
	f := newTenantRetrieveFixture(t)
	system := context.Background()
	acme := tenant.WithTenantID(system, "acme")
	f.store(t, acme, "db-pass", "acme-secret")
	f.store(t, system, "db-pass", "system-secret")
	tb, err := f.registry.GetTenant("acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if err := tb.Barrier().Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}

	retrieve := secret.NewTenantScopedCredentialRetrieve(f.registry, f.homes, f.system, nil)
	buf, err := retrieve(acme, "db-pass")
	if buf != nil {
		buf.Destroy()
		t.Error("a sealed tenant returned a value")
	}
	if !errors.Is(err, secret.ErrTenantCredentialStoreUnavailable) || !errors.Is(err, seal.ErrBarrierSealed) {
		t.Fatalf("err = %v, want ErrTenantCredentialStoreUnavailable wrapping ErrBarrierSealed", err)
	}
}

// A retrieve built without a system credential service fails closed rather
// than panicking, for a system-scope and a tenant-scope request alike.
func TestNewTenantScopedCredentialRetrieve_NilSystemService(t *testing.T) {
	retrieve := secret.NewTenantScopedCredentialRetrieve(nil, nil, nil, nil)
	for _, ctx := range []context.Context{context.Background(), tenant.WithTenantID(context.Background(), "acme")} {
		if _, err := retrieve(ctx, "name"); !errors.Is(err, secret.ErrNilSystemCredentialService) {
			t.Fatalf("err = %v, want ErrNilSystemCredentialService", err)
		}
	}
}

// The retrieve plugs into a CredentialResolver: a credential:// reference
// under a tenant context resolves to the tenant's own value.
func TestNewTenantScopedCredentialRetrieve_ResolvesThroughCredentialResolver(t *testing.T) {
	f := newTenantRetrieveFixture(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	f.store(t, acme, "db-pass", "acme-secret")

	resolver := secret.NewCredentialResolver(secret.NewTenantScopedCredentialRetrieve(f.registry, f.homes, f.system, nil))
	sv, err := resolver.Resolve(acme, "credential://db-pass")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if got := plaintextOf(t, sv); got != "acme-secret" {
		t.Errorf("resolved %q, want acme's value", got)
	}
}

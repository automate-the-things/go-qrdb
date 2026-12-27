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

package tenantobjects

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// errInjected is the failure a test puts into a store or a home source.
var errInjected = errors.New("injected failure")

// recordStore is the tenant service's store, with failures a test turns on.
type recordStore struct {
	*seal.MemoryBackend
	failGet    string // a Get of a key with this substring fails
	failDelete bool
}

func (s *recordStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.failGet != "" && strings.Contains(key, s.failGet) {
		return nil, errInjected
	}
	return s.MemoryBackend.Get(ctx, key)
}

func (s *recordStore) Delete(ctx context.Context, key string) error {
	if s.failDelete {
		return errInjected
	}
	return s.MemoryBackend.Delete(ctx, key)
}

// homeSource hands every isolated tenant one store, or err.
type homeSource struct {
	store kvstore.KVStore
	err   error
}

func (h *homeSource) EnsureHome(context.Context, string) error { return h.err }

func (h *homeSource) HomeStore(context.Context, string) (kvstore.KVStore, error) {
	return h.store, h.err
}

// countingResolver counts the resolutions the real resolver is asked for.
type countingResolver struct {
	tenant.StoreResolver
	calls int
}

func (r *countingResolver) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	r.calls++
	return r.StoreResolver.Resolve(ctx, tenantID)
}

// refusingRecords reports every tenant as one this node will not serve.
type refusingRecords struct {
	tenantRecords
	refusal error
}

func (r refusingRecords) GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error) {
	info, err := r.tenantRecords.GetTenant(ctx, tenantID)
	if err == nil {
		info.Refusal = r.refusal
	}
	return info, err
}

// failingResolver fails every resolution with err.
type failingResolver struct{ err error }

func (r failingResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return nil, r.err
}

// gateFixture is a gate over the real tenant service, barrier registry and
// store resolver.
type gateFixture struct {
	gate     *Gate
	svc      *tenant.TenantService
	registry *seal.BarrierRegistry
	records  *recordStore
	stores   *countingResolver
	home     *homeSource
}

func newGateFixture(t *testing.T) *gateFixture {
	t.Helper()
	registry, _, allocator := sealtest.PooledRegistry(t, sealtest.UnsealedBarrier(t))
	records := &recordStore{MemoryBackend: seal.NewMemoryBackend()}
	svc, err := tenant.NewTenantService(records, registry, slog.New(slog.DiscardHandler),
		tenant.WithVolumeAllocator(allocator))
	require.NoError(t, err)
	resolver, err := tenant.NewStoreResolver(kvstore.NewMemoryKVStore(), registry, svc)
	require.NoError(t, err)
	home := &homeSource{store: kvstore.NewMemoryKVStore()}
	router, ok := resolver.(tenant.HomeRouter)
	require.True(t, ok, "the resolver takes no home source")
	router.SetHomeStoreSource(home)
	stores := &countingResolver{StoreResolver: resolver}
	gate, err := newGate(stores, svc)
	require.NoError(t, err)
	return &gateFixture{gate: gate, svc: svc, registry: registry, records: records, stores: stores, home: home}
}

func (f *gateFixture) create(t *testing.T, id string, isolation tenant.IsolationType) {
	t.Helper()
	_, err := f.svc.CreateTenant(t.Context(), id, id, isolation, tenanttest.FirstAdmin())
	require.NoError(t, err)
	if isolation == tenant.IsolationBarrier {
		require.NoError(t, f.registry.InitializeTenant(t.Context(), id, seal.Credentials{}))
	}
}

// requireSealed asserts err is the sealed refusal for id and matches both
// sentinels.
func requireSealed(t *testing.T, err error, id string) {
	t.Helper()
	var sealed *TenantSealedError
	require.ErrorAs(t, err, &sealed)
	assert.Equal(t, id, sealed.TenantID)
	assert.ErrorIs(t, err, tenant.ErrTenantSealed)
	assert.ErrorIs(t, err, seal.ErrTenantSealed)
}

func TestPrefixNeverPrefixesAnotherTenant(t *testing.T) {
	ids := []string{
		"", "a", "acme", "acme2", "acme-", "acme.", "acme.x", "acme/", "acme/x", "acme//", "acme%", "acme%2f",
		"acme%2fx", "acme\\x", "ACME", "Acme", "%", "%%", "%25", "/", "//", ".", "..", "...", "./acme", "../acme",
		"t", "t/acme", " ", "acme ", "acme\x00", "caf\u00e9", "cafe\u0301", "\xff", "\xff\xfe",
	}
	// Every id of up to three of the bytes the escape treats specially.
	alphabet := []string{"a", "A", "/", ".", "%", "2", "f", "\\"}
	for _, x := range alphabet {
		for _, y := range alphabet {
			ids = append(ids, x+y)
			for _, z := range alphabet {
				ids = append(ids, x+y+z)
			}
		}
	}
	seen := make(map[string]struct{}, len(ids))
	for _, a := range ids {
		if _, dup := seen[a]; dup {
			continue
		}
		seen[a] = struct{}{}
		for _, b := range ids {
			if a != b && strings.HasPrefix(Prefix(b), Prefix(a)) {
				t.Errorf("the prefix of %q (%s) starts the prefix of %q (%s)", a, Prefix(a), b, Prefix(b))
			}
		}
	}
}

func TestPrefixEscapesSeparators(t *testing.T) {
	for id, want := range map[string]string{
		"acme":       "t/acme/",
		"acme-1_b.c": "t/acme-1_b.c/",
		"acme/x":     "t/acme%2fx/",
		"acme\\x":    "t/acme%5cx/",
		"acme%2fx":   "t/acme%252fx/",
		".":          "t/%2e/",
		"..":         "t/%2e%2e/",
		"../acme":    "t/%2e.%2facme/",
		"acme.":      "t/acme%2e/",
		"Acme":       "t/%41cme/",
		"":           "t/%/",
	} {
		assert.Equal(t, want, Prefix(id), "Prefix(%q)", id)
	}
	for c := range 256 {
		id := string([]byte{byte(c)})
		segment := strings.TrimSuffix(strings.TrimPrefix(Prefix(id), "t/"), "/")
		assert.NotContains(t, segment, "/", "Prefix(%q)", id)
		assert.NotContains(t, segment, "\\", "Prefix(%q)", id)
		require.NoError(t, checkObjectKey(segment), "Prefix(%q) is a dot segment", id)
	}
}

func TestObjectKeyDotSegmentsRefused(t *testing.T) {
	for _, key := range []string{
		"", ".", "..", "../other/k", "a/../../other/k", "a/..", "a/.", "./a", "a/./b", "/..", "a//../b",
		"..\\other", "a\\..\\b", "a/..\\b",
	} {
		var refused *objectKeyError
		require.ErrorAs(t, checkObjectKey(key), &refused, "checkObjectKey(%q)", key)
		assert.Equal(t, key, refused.key)
		assert.Contains(t, refused.Error(), "refused")
	}
	for _, key := range []string{"a", "a/b.txt", ".hidden", "a/..b", "a/b..", "...", "a/.../b", "a b", "%2e%2e/a"} {
		assert.NoError(t, checkObjectKey(key), "checkObjectKey(%q)", key)
	}
}

func TestGateRefusesUnknownTenant(t *testing.T) {
	f := newGateFixture(t)

	// The resolver answers an id with no record with the shared store.
	store, err := f.stores.StoreResolver.Resolve(t.Context(), "ghost")
	require.NoError(t, err)
	require.NotNil(t, store)

	require.ErrorIs(t, f.gate.Admit(t.Context(), "ghost"), tenant.ErrTenantNotFound)
	require.ErrorIs(t, f.gate.Admit(t.Context(), ""), tenant.ErrEmptyTenantID)
	var badChar *tenant.InvalidTenantIDCharError
	require.ErrorAs(t, f.gate.Admit(t.Context(), "acme/x"), &badChar)
	assert.Zero(t, f.stores.calls, "a store was resolved for an id with no record")
}

func TestGateAdmitsRegisteredTenant(t *testing.T) {
	f := newGateFixture(t)
	f.create(t, "shared", tenant.IsolationPrefix)
	f.create(t, "vault", tenant.IsolationBarrier)
	require.NoError(t, f.gate.Admit(t.Context(), "shared"))
	require.NoError(t, f.gate.Admit(t.Context(), "vault"))
	assert.Equal(t, 2, f.stores.calls)
}

func TestGateRefusesDeletedTenant(t *testing.T) {
	f := newGateFixture(t)
	f.create(t, "acme", tenant.IsolationPrefix)
	require.NoError(t, f.gate.Admit(t.Context(), "acme"))
	admitted := f.stores.calls

	// The deletion writes its tombstone and then fails to remove the record.
	f.records.failDelete = true
	require.ErrorIs(t, f.svc.DeleteTenant(t.Context(), "acme"), errInjected)
	_, err := f.svc.GetTenant(t.Context(), "acme")
	require.NoError(t, err, "the record is meant to be there still")
	var deleted *tenant.TenantDeletedError
	require.ErrorAs(t, f.gate.Admit(t.Context(), "acme"), &deleted)
	assert.Equal(t, "acme", deleted.TenantID)

	f.records.failDelete = false
	require.NoError(t, f.svc.DeleteTenant(t.Context(), "acme"))
	_, err = f.svc.GetTenant(t.Context(), "acme")
	require.ErrorIs(t, err, tenant.ErrTenantNotFound)
	deleted = nil
	require.ErrorAs(t, f.gate.Admit(t.Context(), "acme"), &deleted)
	assert.Equal(t, "acme", deleted.TenantID)
	assert.Equal(t, admitted, f.stores.calls, "a store was resolved for a deleted tenant")
}

func TestGateSealedMatchesBothSentinels(t *testing.T) {
	f := newGateFixture(t)
	f.create(t, "vault", tenant.IsolationBarrier)
	require.NoError(t, f.gate.Admit(t.Context(), "vault"))

	require.NoError(t, f.registry.SealTenant("vault"))
	err := f.gate.Admit(t.Context(), "vault")
	requireSealed(t, err, "vault")
	assert.Contains(t, err.Error(), "vault")
	assert.NotErrorIs(t, err, tenant.ErrTenantNotFound)

	assert.NotEmpty(t, (&TenantSealedError{TenantID: "vault"}).Error())
}

func TestGateUnreachableHomeMatchesSealed(t *testing.T) {
	f := newGateFixture(t)
	f.create(t, "vault", tenant.IsolationBarrier)

	f.home.err = errInjected
	err := f.gate.Admit(t.Context(), "vault")
	requireSealed(t, err, "vault")
	require.ErrorIs(t, err, errInjected, "the cause is lost")
	var home *tenant.TenantHomeUnavailableError
	require.ErrorAs(t, err, &home)

	f.home.err = nil
	require.NoError(t, f.gate.Admit(t.Context(), "vault"))
}

func TestGateNodeRefusalMatchesSealed(t *testing.T) {
	f := newGateFixture(t)
	f.create(t, "acme", tenant.IsolationPrefix)
	gate, err := newGate(f.stores, refusingRecords{tenantRecords: f.svc, refusal: errInjected})
	require.NoError(t, err)

	err = gate.Admit(t.Context(), "acme")
	requireSealed(t, err, "acme")
	require.ErrorIs(t, err, errInjected)
	assert.Zero(t, f.stores.calls)
}

func TestGateUnreadableRecordRefused(t *testing.T) {
	f := newGateFixture(t)
	f.create(t, "acme", tenant.IsolationPrefix)
	for _, key := range []string{"__sys:tenants/", "__sys:tenants-deleted/"} {
		f.records.failGet = key
		require.ErrorIs(t, f.gate.Admit(t.Context(), "acme"), errInjected, "failing reads of %q", key)
	}
	assert.Zero(t, f.stores.calls, "a store was resolved for a tenant whose record was not read")
	f.records.failGet = ""
	require.NoError(t, f.gate.Admit(t.Context(), "acme"))
}

func TestGateResolverFailureRefused(t *testing.T) {
	f := newGateFixture(t)
	f.create(t, "acme", tenant.IsolationPrefix)
	gate, err := newGate(failingResolver{err: errInjected}, f.svc)
	require.NoError(t, err)

	err = gate.Admit(t.Context(), "acme")
	require.ErrorIs(t, err, errInjected)
	assert.NotErrorIs(t, err, tenant.ErrTenantSealed)
}

func TestNewGateNilArguments(t *testing.T) {
	f := newGateFixture(t)
	_, err := newGate(nil, f.svc)
	require.ErrorIs(t, err, tenant.ErrNilStore)
	_, err = newGate(f.stores, nil)
	require.ErrorIs(t, err, tenant.ErrNilTenantServicer)
}

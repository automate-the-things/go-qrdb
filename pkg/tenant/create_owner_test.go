package tenant

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ownerTestServices returns a fresh instance of each tenant service.
func ownerTestServices(t *testing.T) map[string]TenantServicer {
	t.Helper()
	sealed, _ := newTestService(t)
	kv, err := NewKVTenantService(kvstore.NewMemoryKVStore(), testLogger())
	require.NoError(t, err)
	return map[string]TenantServicer{"seal": sealed, "kv": kv}
}

// interruptCreate leaves acme provisioning, as a process that died while its
// first admin was bound does.
func interruptCreate(t *testing.T, svc TenantServicer, isolation IsolationType, opts ...CreateTenantOption) {
	t.Helper()
	die := FirstAdminBinderFunc(func(context.Context, *TenantInfo) error { panic("crash") })
	require.PanicsWithValue(t, "crash", func() {
		_, err := svc.CreateTenant(context.Background(), "acme", "Acme", isolation, append(opts, WithFirstAdmin(die))...)
		require.NoError(t, err, "the create ended before the crash")
	})
	info, err := svc.GetTenant(context.Background(), "acme")
	require.NoError(t, err)
	require.Equal(t, StatusProvisioning, info.Status)
}

func TestCreateTenant_OwnerResumesItsInterruptedCreate(t *testing.T) {
	for name, svc := range ownerTestServices(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			interruptCreate(t, svc, IsolationPrefix, WithCreateOwner("seed/1"))

			var boundIn string
			info, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithCreateOwner("seed/1"),
				WithFirstAdmin(FirstAdminBinderFunc(func(bctx context.Context, _ *TenantInfo) error {
					boundIn = FromContext(bctx)
					return nil
				})))
			require.NoError(t, err)
			assert.Equal(t, StatusActive, info.Status)
			assert.Equal(t, "acme", boundIn)
			stored, owner, err := svc.(CreateOwnerReader).GetTenantWithOwner(ctx, "acme")
			require.NoError(t, err)
			assert.Equal(t, StatusActive, stored.Status)
			assert.Equal(t, "seed/1", owner)

			_, err = svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithCreateOwner("seed/1"), testFirstAdmin())
			assert.ErrorIs(t, err, ErrTenantAlreadyExists, "a second create of the owner's active tenant")
		})
	}
}

func TestCreateTenant_InterruptedCreateIsNotResumedForAnyoneElse(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second []CreateTenantOption
		isolation     IsolationType
	}{
		{"another owner", []CreateTenantOption{WithCreateOwner("seed/1")}, []CreateTenantOption{WithCreateOwner("seed/2")}, IsolationPrefix},
		{"no owner on the second create", []CreateTenantOption{WithCreateOwner("seed/1")}, nil, IsolationPrefix},
		{"no owner on the record", nil, []CreateTenantOption{WithCreateOwner("seed/1")}, IsolationPrefix},
		{"no owner on either", nil, nil, IsolationPrefix},
		{"barrier isolation", []CreateTenantOption{WithCreateOwner("seed/1")}, []CreateTenantOption{WithCreateOwner("seed/1")}, IsolationBarrier},
	} {
		for name, svc := range ownerTestServices(t) {
			if tc.isolation == IsolationBarrier && name == "kv" {
				continue // the KV service keeps no per-tenant barrier
			}
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				interruptCreate(t, svc, tc.isolation, tc.first...)
				bound := false
				_, err := svc.CreateTenant(context.Background(), "acme", "Other", tc.isolation, append(tc.second,
					WithFirstAdmin(FirstAdminBinderFunc(func(context.Context, *TenantInfo) error {
						bound = true
						return nil
					})))...)
				require.ErrorIs(t, err, ErrTenantAlreadyExists)
				assert.False(t, bound, "a refused create bound an admin")
				info, err := svc.GetTenant(context.Background(), "acme")
				require.NoError(t, err)
				assert.Equal(t, StatusProvisioning, info.Status)
				assert.Equal(t, "Acme", info.Name)
			})
		}
	}
}

func TestCreateTenant_ResumeWhoseBindFailsIsUndone(t *testing.T) {
	for name, svc := range ownerTestServices(t) {
		t.Run(name, func(t *testing.T) {
			interruptCreate(t, svc, IsolationPrefix, WithCreateOwner("seed/1"))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var calls int
			_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithCreateOwner("seed/1"),
				WithFirstAdmin(failingBinder(cancel, &calls)))
			requireBindError(t, err, "acme")
			assert.Equal(t, 1, calls)
			_, err = svc.GetTenant(context.Background(), "acme")
			assert.ErrorIs(t, err, ErrTenantNotFound)
		})
	}
}

// crashingSealStore and crashingKVStore die on either side of the write that
// commits a tenant record.
type crashingSealStore struct {
	*seal.MemoryBackend
	before, after bool
}

func (s *crashingSealStore) PutIfAllAbsent(ctx context.Context, key string, data []byte, fences ...string) (bool, error) {
	return crashAround(s.before, s.after, func() (bool, error) {
		return s.MemoryBackend.PutIfAllAbsent(ctx, key, data, fences...)
	})
}

type crashingKVStore struct {
	*kvstore.MemoryKVStore
	before, after bool
}

func (s *crashingKVStore) PutIfAllAbsent(ctx context.Context, key string, data []byte, fences ...string) (bool, error) {
	return crashAround(s.before, s.after, func() (bool, error) {
		return s.MemoryKVStore.PutIfAllAbsent(ctx, key, data, fences...)
	})
}

func crashAround(before, after bool, commit func() (bool, error)) (bool, error) {
	if before {
		panic("crash")
	}
	ok, err := commit()
	if after {
		panic("crash")
	}
	return ok, err
}

// scanner is the whole-store read of both memory stores.
type scanner interface {
	Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error
}

// crashServices returns each tenant service over a store that crashes as
// asked, with that store.
func crashServices(t *testing.T, before, after bool) map[string]struct {
	svc   TenantServicer
	store scanner
} {
	t.Helper()
	sealStore := &crashingSealStore{MemoryBackend: seal.NewMemoryBackend(), before: before, after: after}
	sealed, err := NewTenantService(sealStore, newTestBarrierRegistry(t), testLogger())
	require.NoError(t, err)
	kvStore := &crashingKVStore{MemoryKVStore: kvstore.NewMemoryKVStore(), before: before, after: after}
	kv, err := NewKVTenantService(kvStore, testLogger())
	require.NoError(t, err)
	return map[string]struct {
		svc   TenantServicer
		store scanner
	}{"seal": {sealed, sealStore}, "kv": {kv, kvStore}}
}

// keysNaming lists the keys of store whose key or value contains owner.
func keysNaming(t *testing.T, store scanner, owner string) []string {
	t.Helper()
	var keys []string
	require.NoError(t, store.Scan(context.Background(), "", func(key string, value []byte) error {
		if bytes.Contains([]byte(key), []byte(owner)) || bytes.Contains(value, []byte(owner)) {
			keys = append(keys, key)
		}
		return nil
	}))
	return keys
}

// A crash leaves the owner and the tenant record both stored or both absent.
func TestCreateTenant_CrashNeverPartsTheOwnerFromTheRecord(t *testing.T) {
	const owner = "seed-owner-1"
	for _, tc := range []struct {
		name          string
		before, after bool
	}{{"before the commit", true, false}, {"after the commit", false, true}} {
		for name, f := range crashServices(t, tc.before, tc.after) {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				ctx := context.Background()
				require.PanicsWithValue(t, "crash", func() {
					_, err := f.svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithCreateOwner(owner), testFirstAdmin())
					require.NoError(t, err, "the create ended before the crash")
				})
				info, got, err := f.svc.(CreateOwnerReader).GetTenantWithOwner(ctx, "acme")
				if tc.before {
					require.ErrorIs(t, err, ErrTenantNotFound)
					assert.Empty(t, keysNaming(t, f.store, owner), "an owner without its record")
					return
				}
				require.NoError(t, err)
				assert.Equal(t, StatusProvisioning, info.Status)
				assert.Equal(t, owner, got)
				assert.Equal(t, []string{metadataPrefix + "acme"}, keysNaming(t, f.store, owner))
			})
		}
	}
}

// The owner survives every rewrite of the record, and goes with the tenant.
func TestCreateOwner_LivesAndDiesWithTheRecord(t *testing.T) {
	const owner = "seed-owner-1"
	for removal, remove := range map[string]func(context.Context, TenantServicer) error{
		"undo":   func(ctx context.Context, svc TenantServicer) error { return svc.UndoCreateTenant(ctx, "acme") },
		"delete": func(ctx context.Context, svc TenantServicer) error { return svc.DeleteTenant(ctx, "acme") },
	} {
		for name, f := range crashServices(t, false, false) {
			t.Run(removal+"/"+name, func(t *testing.T) {
				ctx := context.Background()
				reader := f.svc.(CreateOwnerReader)
				_, err := f.svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithCreateOwner(owner), testFirstAdmin())
				require.NoError(t, err)
				_, err = f.svc.UpdateTenant(ctx, "acme", TenantPatch{Name: "Renamed"})
				require.NoError(t, err)
				info, got, err := reader.GetTenantWithOwner(ctx, "acme")
				require.NoError(t, err)
				assert.Equal(t, "Renamed", info.Name)
				assert.Equal(t, owner, got)

				_, err = f.svc.CreateTenant(ctx, "globex", "Globex", IsolationPrefix, testFirstAdmin())
				require.NoError(t, err)
				_, got, err = reader.GetTenantWithOwner(ctx, "globex")
				require.NoError(t, err)
				assert.Empty(t, got, "a tenant created without an owner")

				require.NoError(t, remove(ctx, f.svc))
				_, _, err = reader.GetTenantWithOwner(ctx, "acme")
				require.ErrorIs(t, err, ErrTenantNotFound)
				assert.Empty(t, keysNaming(t, f.store, owner), "the owner outlived its tenant")
			})
		}
	}
}

func TestGetTenantWithOwner_Refusals(t *testing.T) {
	ctx := context.Background()
	for name, f := range crashServices(t, false, false) {
		t.Run(name, func(t *testing.T) {
			reader := f.svc.(CreateOwnerReader)
			_, _, err := reader.GetTenantWithOwner(ctx, "")
			require.ErrorIs(t, err, ErrEmptyTenantID)

			record := []byte(`{"id":"acme","create_owner":7}`)
			switch store := f.store.(type) {
			case *crashingSealStore:
				require.NoError(t, store.Put(ctx, metadataPrefix+"acme", record))
			case *crashingKVStore:
				require.NoError(t, store.Put(ctx, metadataPrefix+"acme", record))
			}
			var serr *StoreError
			_, _, err = reader.GetTenantWithOwner(ctx, "acme")
			require.ErrorAs(t, err, &serr, "an owner that does not decode read as no owner")
			_, err = f.svc.UpdateTenant(ctx, "acme", TenantPatch{Name: "Renamed"})
			require.ErrorAs(t, err, &serr, "a rewrite dropped an owner it could not read")
		})
	}
}

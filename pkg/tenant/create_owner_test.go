package tenant

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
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
			stored, err := svc.GetTenant(ctx, "acme")
			require.NoError(t, err)
			assert.Equal(t, StatusActive, stored.Status)
			assert.Equal(t, "seed/1", stored.CreateOwner)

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

package main

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

var errBootstrapSeam = errors.New("bootstrap seam: forced failure")

// restoreBootstrapSeams snapshots every bootstrapUserRoleStores constructor
// seam and puts them back when the test ends.
func restoreBootstrapSeams(t *testing.T) {
	t.Helper()
	snowflake, guarded, namespaced, index := newSnowflakeGeneratorFn, guardedKVServiceAdapterFn, namespacedKVStoreFn, identityIndexFn
	userStore, userRevoker, groupRevoker, roleStore := userStoreFn, userRoleRevokerFn, groupRoleRevokerFn, roleStoreFn
	writeSO, writeAdmin, soAuth, firstBoot, clearAdmin := writeIssuedSystemSOFn, writeIssuedAdminCertFn, soAuthenticatorFn, runFirstBootFn, clearPendingAdminCertFn
	resolver, userRouting, groupRoutingRevoker, roleRouting := storeResolverFn, userRoutingServiceFn, groupRoutingRoleRevokerFn, roleRoutingServiceFn
	membership, groupRouting, groupStore := groupMembershipFn, groupRoutingServiceFn, groupStoreFn
	t.Cleanup(func() {
		newSnowflakeGeneratorFn, guardedKVServiceAdapterFn, namespacedKVStoreFn, identityIndexFn = snowflake, guarded, namespaced, index
		userStoreFn, userRoleRevokerFn, groupRoleRevokerFn, roleStoreFn = userStore, userRevoker, groupRevoker, roleStore
		writeIssuedSystemSOFn, writeIssuedAdminCertFn, soAuthenticatorFn, runFirstBootFn, clearPendingAdminCertFn = writeSO, writeAdmin, soAuth, firstBoot, clearAdmin
		storeResolverFn, userRoutingServiceFn, groupRoutingRoleRevokerFn, roleRoutingServiceFn = resolver, userRouting, groupRoutingRevoker, roleRouting
		groupMembershipFn, groupRoutingServiceFn, groupStoreFn = membership, groupRouting, groupStore
	})
}

// onCall reports true on exactly the nth call (1-based).
func onCall(n int) func() bool {
	calls := 0
	return func() bool {
		calls++
		return calls == n
	}
}

// nonAtomicKVStore hides every method beyond kvstore.KVStore, so the value
// does not satisfy kvstore.AtomicKVStore.
type nonAtomicKVStore struct{ kvstore.KVStore }

func runSeamedBootstrap(t *testing.T, tenantSvc tenant.TenantServicer, auditLogger audit.AuditLogger) (*mgmtBootstrapResult, error) {
	t.Helper()
	system := make(map[string][]byte)
	mock := newMockKVStore(system)
	return bootstrapUserRoleStores(context.Background(), mock, mock, newMockTransactionServicer(system), &mockRaftNode{}, testLeaderWait, 1, 1,
		tenantSvc, false, nil, seal.StrategyPassphrase, auditLogger, auth.MTLSBindingEnrolled, nil, nil, nil, soTrustSeams{})
}

func TestBootstrapUserRoleStores_ConstructorSeamFailures(t *testing.T) {
	cases := []struct {
		name     string
		noTenant bool
		audit    bool
		install  func(fail func() bool)
		n        int
		wantStep string
	}{
		{name: "snowflake", n: 1, wantStep: "user id generator", install: func(fail func() bool) {
			real := newSnowflakeGeneratorFn
			newSnowflakeGeneratorFn = func(id uint64) (*dao.SnowflakeGenerator, error) {
				if fail() {
					return nil, errBootstrapSeam
				}
				return real(id)
			}
		}},
		{name: "boot adapter", n: 1, wantStep: "boot store adapter", install: installGuardedFailure},
		{name: "runtime adapter", n: 2, wantStep: "runtime store adapter", install: installGuardedFailure},
		{name: "boot adapter not guarded", n: 1, wantStep: "boot store adapter", install: func(fail func() bool) {
			real := guardedKVServiceAdapterFn
			guardedKVServiceAdapterFn = func(svc service.KVServicer, tx service.TransactionServicer, reg kvstore.EntityRegisterer, lookup kvstore.LookupFunc) (kvstore.KVStore, error) {
				store, err := real(svc, tx, reg, lookup)
				if err == nil && fail() {
					return nonAtomicKVStore{store}, nil
				}
				return store, err
			}
		}},
		{name: "boot namespace", n: 1, wantStep: "boot store namespace", install: installNamespaceFailure},
		{name: "system namespace", n: 2, wantStep: "system store namespace", install: installNamespaceFailure},
		{name: "boot store not atomic", n: 1, wantStep: "boot store atomic", install: func(fail func() bool) {
			real := namespacedKVStoreFn
			namespacedKVStoreFn = func(inner kvstore.KVStore, prefix string) (kvstore.KVStore, error) {
				store, err := real(inner, prefix)
				if err == nil && fail() {
					return nonAtomicKVStore{store}, nil
				}
				return store, err
			}
		}},
		{name: "boot index", n: 1, wantStep: "boot placement index", install: func(fail func() bool) {
			real := identityIndexFn
			identityIndexFn = func(store kvstore.KVStore) (tenant.IdentityIndex, error) {
				if fail() {
					return nil, errBootstrapSeam
				}
				return real(store)
			}
		}},
		{name: "system index", n: 2, wantStep: "system placement index", install: func(fail func() bool) {
			real := identityIndexFn
			identityIndexFn = func(store kvstore.KVStore) (tenant.IdentityIndex, error) {
				if fail() {
					return nil, errBootstrapSeam
				}
				return real(store)
			}
		}},
		{name: "boot user store", n: 1, wantStep: "boot user store", install: installUserStoreFailure},
		{name: "user store", n: 2, wantStep: "user store", install: installUserStoreFailure},
		{name: "boot holders", n: 1, wantStep: "boot role holder revoker", install: installUserRevokerFailure},
		{name: "holders", n: 2, wantStep: "role holder revoker", install: installUserRevokerFailure},
		{name: "routed holders", n: 3, wantStep: "routed role holder revoker", install: installUserRevokerFailure},
		{name: "boot group holders", n: 1, wantStep: "boot group role holder revoker", install: installGroupRevokerFailure},
		{name: "group holders", n: 2, wantStep: "group role holder revoker", install: installGroupRevokerFailure},
		{name: "boot role store", n: 1, wantStep: "boot role store", install: installRoleStoreFailure},
		{name: "role store", n: 2, wantStep: "role store", install: installRoleStoreFailure},
		{name: "pending system SO", n: 1, wantStep: "pending system SO", install: func(fail func() bool) {
			writeIssuedSystemSOFn = func(context.Context, *ceremony.CeremonyService, firstboot.PendingAdminCertStore, func(error) bool) error {
				return errBootstrapSeam
			}
		}},
		{name: "pending admin credential", n: 1, wantStep: "pending admin credential", install: func(fail func() bool) {
			writeIssuedAdminCertFn = func(context.Context, *ceremony.CeremonyService, firstboot.PendingAdminCertStore, func(error) bool) error {
				return errBootstrapSeam
			}
		}},
		{name: "SO PIN store", n: 1, audit: true, wantStep: "first-boot SO PIN store", install: func(fail func() bool) {
			soAuthenticatorFn = func(kvstore.KVStore, audit.AuditLogger, *slog.Logger, ...auth.SOOption) (*auth.SOAuthenticator, error) {
				return nil, errBootstrapSeam
			}
		}},
		{name: "store resolver", n: 1, wantStep: "store resolver", install: func(fail func() bool) {
			storeResolverFn = func(kvstore.KVStore, *seal.BarrierRegistry, tenant.TenantServicer) (tenant.StoreResolver, error) {
				return nil, errBootstrapSeam
			}
		}},
		{name: "routed users", n: 1, wantStep: "routed user store", install: func(fail func() bool) {
			userRoutingServiceFn = func(tenant.StoreResolver, dao.IDGenerator, ...user.Option) (user.UserServicer, error) {
				return nil, errBootstrapSeam
			}
		}},
		{name: "routed group holders", n: 1, wantStep: "routed group role holder revoker", install: func(fail func() bool) {
			groupRoutingRoleRevokerFn = func(tenant.StoreResolver) (role.HolderRevoker, error) {
				return nil, errBootstrapSeam
			}
		}},
		{name: "routed roles", n: 1, wantStep: "routed role store", install: func(fail func() bool) {
			roleRoutingServiceFn = func(tenant.StoreResolver, ...role.Option) (role.RoleServicer, error) {
				return nil, errBootstrapSeam
			}
		}},
		{name: "group membership", n: 1, wantStep: "group membership", install: func(fail func() bool) {
			groupMembershipFn = func(user.UserServicer) (*user.GroupMembership, error) {
				return nil, errBootstrapSeam
			}
		}},
		{name: "routed group store", n: 1, wantStep: "group store", install: func(fail func() bool) {
			groupRoutingServiceFn = func(tenant.StoreResolver, ...group.Option) (group.GroupServicer, error) {
				return nil, errBootstrapSeam
			}
		}},
		{name: "plain group store", n: 1, noTenant: true, wantStep: "group store", install: func(fail func() bool) {
			// First boot needs a tenant service; the plain group store is
			// the branch taken without one, so first boot is stubbed out.
			runFirstBootFn = func(context.Context, raftNode, time.Duration, uint64, user.UserServicer, role.RoleServicer, tenant.TenantServicer, bool, *seal.BarrierRegistry, seal.StrategyID, auth.MTLSBindingPolicy, firstboot.PendingAdminCertStore, ceremony.CeremonyCA, []byte, firstboot.SOPINSetter, soTrustSeams) error {
				return nil
			}
			groupStoreFn = func(kvstore.KVStore, ...group.Option) (group.GroupServicer, error) {
				return nil, errBootstrapSeam
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			restoreBootstrapSeams(t)
			tc.install(onCall(tc.n))
			var tenantSvc tenant.TenantServicer = &mockTenantServicer{}
			if tc.noTenant {
				tenantSvc = nil
			}
			var logger audit.AuditLogger
			if tc.audit {
				logger = audit.NewNoopLogger()
			}
			mgmt, err := runSeamedBootstrap(t, tenantSvc, logger)
			if mgmt != nil {
				t.Fatalf("got a result alongside the forced failure")
			}
			var abe *AuthBootstrapError
			if !errors.As(err, &abe) {
				t.Fatalf("err = %v, want *AuthBootstrapError", err)
			}
			if abe.Step != tc.wantStep {
				t.Fatalf("step = %q, want %q (err %v)", abe.Step, tc.wantStep, err)
			}
		})
	}
}

func TestBootstrapUserRoleStores_FirstBootFailureReturned(t *testing.T) {
	restoreBootstrapSeams(t)
	runFirstBootFn = func(context.Context, raftNode, time.Duration, uint64, user.UserServicer, role.RoleServicer, tenant.TenantServicer, bool, *seal.BarrierRegistry, seal.StrategyID, auth.MTLSBindingPolicy, firstboot.PendingAdminCertStore, ceremony.CeremonyCA, []byte, firstboot.SOPINSetter, soTrustSeams) error {
		return errBootstrapSeam
	}
	mgmt, err := runSeamedBootstrap(t, &mockTenantServicer{}, nil)
	if mgmt != nil || !errors.Is(err, errBootstrapSeam) {
		t.Fatalf("mgmt = %v, err = %v; want the first-boot error", mgmt, err)
	}
}

func TestBootstrapUserRoleStores_ClearPendingAdminFailureIsNotFatal(t *testing.T) {
	restoreBootstrapSeams(t)
	cleared := false
	clearPendingAdminCertFn = func(context.Context, firstboot.PendingAdminCertStore) error {
		cleared = true
		return errBootstrapSeam
	}
	mgmt, err := runSeamedBootstrap(t, &mockTenantServicer{}, nil)
	if err != nil || mgmt == nil {
		t.Fatalf("mgmt = %v, err = %v; want a booted result", mgmt, err)
	}
	if !cleared {
		t.Fatal("the pending admin record clear was never attempted")
	}
}

func installGuardedFailure(fail func() bool) {
	real := guardedKVServiceAdapterFn
	guardedKVServiceAdapterFn = func(svc service.KVServicer, tx service.TransactionServicer, reg kvstore.EntityRegisterer, lookup kvstore.LookupFunc) (kvstore.KVStore, error) {
		if fail() {
			return nil, errBootstrapSeam
		}
		return real(svc, tx, reg, lookup)
	}
}

func installNamespaceFailure(fail func() bool) {
	real := namespacedKVStoreFn
	namespacedKVStoreFn = func(inner kvstore.KVStore, prefix string) (kvstore.KVStore, error) {
		if fail() {
			return nil, errBootstrapSeam
		}
		return real(inner, prefix)
	}
}

func installUserStoreFailure(fail func() bool) {
	real := userStoreFn
	userStoreFn = func(store kvstore.KVStore, idgen dao.IDGenerator, opts ...user.Option) (user.UserServicer, error) {
		if fail() {
			return nil, errBootstrapSeam
		}
		return real(store, idgen, opts...)
	}
}

func installUserRevokerFailure(fail func() bool) {
	real := userRoleRevokerFn
	userRoleRevokerFn = func(svc user.UserServicer) (*user.RoleRevoker, error) {
		if fail() {
			return nil, errBootstrapSeam
		}
		return real(svc)
	}
}

func installGroupRevokerFailure(fail func() bool) {
	real := groupRoleRevokerFn
	groupRoleRevokerFn = func(kv kvstore.KVStore) (role.HolderRevoker, error) {
		if fail() {
			return nil, errBootstrapSeam
		}
		return real(kv)
	}
}

func installRoleStoreFailure(fail func() bool) {
	real := roleStoreFn
	roleStoreFn = func(store kvstore.KVStore, opts ...role.Option) (role.RoleServicer, error) {
		if fail() {
			return nil, errBootstrapSeam
		}
		return real(store, opts...)
	}
}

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

package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// releaseFaultKV holds tenant records whose reads and swaps a test can fail.
type releaseFaultKV struct {
	*kvstore.MemoryKVStore
	onGet  func() error
	onSwap func(swap func() (bool, error)) (bool, error)
}

func (f *releaseFaultKV) Get(ctx context.Context, key string) ([]byte, error) {
	if f.onGet != nil {
		if err := f.onGet(); err != nil {
			return nil, err
		}
	}
	return f.MemoryKVStore.Get(ctx, key)
}

func (f *releaseFaultKV) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	swap := func() (bool, error) { return f.MemoryKVStore.CompareAndSwap(ctx, key, expected, next) }
	if f.onSwap != nil {
		return f.onSwap(swap)
	}
	return swap()
}

type noRoleHolders struct{}

func (noRoleHolders) RevokeRole(context.Context, string, string) (int, error) { return 0, nil }

// deadlineIndex is an identity index that keeps no claims. It refuses a lookup
// whose context has ended, as a replicated store does.
type deadlineIndex struct{ tenant.IdentityIndex }

func (deadlineIndex) Record(context.Context, tenant.IdentityKind, string, string) (string, error) {
	return "", nil
}

func (deadlineIndex) Lookup(ctx context.Context, _ tenant.IdentityKind, _ string) (tenant.Claim, bool, error) {
	return tenant.Claim{}, false, ctx.Err()
}

// releaseFixture is a tenant "acme" with a user and a role store metered
// through its record.
type releaseFixture struct {
	kv      *releaseFaultKV
	tenants tenant.TenantServicer
	logs    *bytes.Buffer
	// deleteLimit is the deadline of the caller of a delete.
	deleteLimit time.Duration
	roles       role.RoleServicer
	// stopNode ends the context the releases run under.
	stopNode context.CancelFunc
	// create makes an object of the resource and returns its delete.
	create map[quota.Resource]func(t *testing.T, name string) (remove func() error)
}

func newReleaseFixture(t *testing.T, limit int64) *releaseFixture {
	t.Helper()
	ctx := tenant.WithTenantID(context.Background(), "acme")
	f := &releaseFixture{kv: &releaseFaultKV{MemoryKVStore: kvstore.NewMemoryKVStore()}, logs: &bytes.Buffer{}, deleteLimit: time.Hour}
	var err error
	if f.tenants, err = tenant.NewKVTenantService(f.kv, discardLog()); err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	firstAdmin := tenant.WithFirstAdmin(tenant.FirstAdminBinderFunc(
		func(context.Context, *tenant.TenantInfo) error { return nil }))
	if _, err := f.tenants.CreateTenant(ctx, "acme", "Acme", "", firstAdmin); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := f.tenants.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxUsers: limit, MaxRoles: limit}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	nodeCtx, stopNode := context.WithCancel(context.Background())
	t.Cleanup(stopNode)
	f.stopNode = stopNode
	userQuota, roleQuota, err := IdentityQuotaOptions(nodeCtx, f.tenants, slog.New(slog.NewTextHandler(f.logs, nil)))
	if err != nil {
		t.Fatalf("IdentityQuotaOptions: %v", err)
	}
	idGen, err := dao.NewSnowflakeGenerator(1)
	if err != nil {
		t.Fatalf("NewSnowflakeGenerator: %v", err)
	}
	store := kvstore.NewMemoryKVStore()
	index := deadlineIndex{}
	users, err := user.NewStore(store, idGen, userQuota, user.WithIdentityIndex(index))
	if err != nil {
		t.Fatalf("user.NewStore: %v", err)
	}
	roles, err := role.NewStore(store, roleQuota, role.WithHolderRevoker(noRoleHolders{}), role.WithIdentityIndex(index))
	if err != nil {
		t.Fatalf("role.NewStore: %v", err)
	}
	f.roles = roles
	f.create = map[quota.Resource]func(*testing.T, string) func() error{
		quota.ResourceUsers: func(t *testing.T, name string) func() error {
			t.Helper()
			u, err := users.CreateUser(ctx, &user.CreateUserRequest{Username: name, TenantID: "acme", WithoutEmailLoginKey: true})
			if err != nil {
				t.Fatalf("CreateUser(%s): %v", name, err)
			}
			return func() error {
				dctx, cancel := context.WithTimeout(ctx, f.deleteLimit)
				defer cancel()
				return users.DeleteUser(dctx, u.ID)
			}
		},
		quota.ResourceRoles: func(t *testing.T, name string) func() error {
			t.Helper()
			r, err := roles.CreateRole(ctx, &role.CreateRoleRequest{
				Name: name, TenantID: "acme", Permissions: []permission.Permission{permission.UsersRead},
			})
			if err != nil {
				t.Fatalf("CreateRole(%s): %v", name, err)
			}
			return func() error {
				dctx, cancel := context.WithTimeout(ctx, f.deleteLimit)
				defer cancel()
				return roles.DeleteRole(dctx, r.ID)
			}
		},
	}
	return f
}

func (f *releaseFixture) requireUsage(t *testing.T, resource quota.Resource, want int64) {
	t.Helper()
	got, err := f.tenants.GetQuotaUsage(context.Background(), "acme", resource)
	if err != nil || got != want {
		t.Fatalf("%s usage = %d (%v), want %d", resource, got, err, want)
	}
}

// reserveOne takes a slot as a create that has not written its object yet.
func (f *releaseFixture) reserveOne(t *testing.T, resource quota.Resource) {
	t.Helper()
	if _, err := f.tenants.IncrementQuotaUsage(context.Background(), "acme", resource, 1); err != nil {
		t.Fatalf("IncrementQuotaUsage: %v", err)
	}
}

// letReleasesEnd outlasts the time limit of every release begun so far. It
// runs in a synctest bubble.
func letReleasesEnd() {
	time.Sleep(database.DropRollbackTimeout + time.Second)
	synctest.Wait()
}

// requireLogged checks that the release was logged want times, each with its
// tenant and resource.
func (f *releaseFixture) requireLogged(t *testing.T, resource quota.Resource, want int) {
	t.Helper()
	logs := f.logs.String()
	if strings.Count(logs, "\n") != want || strings.Count(logs, "tenant_id=acme resource="+resource.String()+" ") != want {
		t.Fatalf("logs = %q, want %d lines with the tenant and %s", logs, want, resource)
	}
}

func forEachIdentityResource(t *testing.T, test func(t *testing.T, resource quota.Resource)) {
	t.Helper()
	for _, resource := range []quota.Resource{quota.ResourceUsers, quota.ResourceRoles} {
		t.Run(resource.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { test(t, resource) })
		})
	}
}

// A stored tenant whose role counter holds a slot for the built-in Owner can
// create as many custom roles as its limit names. The slot of a create in
// progress stays taken.
func TestIdentityQuota_AnOlderRecordFreesTheOwnersSlot(t *testing.T) {
	for name, tc := range map[string]struct {
		record string
		usage  int64 // with the one role that fits
	}{
		"Owner alone": {
			record: `{"id":"acme","name":"Acme","isolation_type":"prefix","status":"active","quotas":{"max_roles":1,"current_roles":1}}`,
			usage:  1,
		},
		"a create in progress": {
			record: `{"id":"acme","name":"Acme","isolation_type":"prefix","status":"active","quotas":{"max_roles":2,"current_roles":2}}`,
			usage:  2,
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := tenant.WithTenantID(context.Background(), "acme")
				f := newReleaseFixture(t, 1)
				owner := role.OwnerRole("acme")
				if _, err := f.roles.CreateRole(ctx, &role.CreateRoleRequest{
					ID: owner.ID, Name: owner.Name, TenantID: "acme", Permissions: owner.Permissions,
				}); err != nil {
					t.Fatalf("CreateRole(%s): %v", owner.Name, err)
				}
				if err := f.kv.Put(ctx, tenant.MetadataKey("acme"), []byte(tc.record)); err != nil {
					t.Fatalf("Put: %v", err)
				}

				remove := f.create[quota.ResourceRoles](t, "one")
				f.requireUsage(t, quota.ResourceRoles, tc.usage)
				requireRefused := func(name string) {
					t.Helper()
					_, err := f.roles.CreateRole(ctx, &role.CreateRoleRequest{
						Name: name, TenantID: "acme", Permissions: []permission.Permission{permission.UsersRead},
					})
					var exceeded *quota.ExceededError
					if !errors.As(err, &exceeded) {
						t.Fatalf("create past the limit = %v, want a *quota.ExceededError", err)
					}
				}
				requireRefused("two")

				// The slot is freed once: a create that takes the place of
				// the deleted role is not mistaken for Owner.
				if err := remove(); err != nil {
					t.Fatalf("delete: %v", err)
				}
				letReleasesEnd()
				f.reserveOne(t, quota.ResourceRoles)
				requireRefused("three")
				f.requireUsage(t, quota.ResourceRoles, tc.usage)
			})
		})
	}
}

// A release whose first write provably changed nothing is tried again, and
// the slot is usable afterwards.
func TestIdentityQuota_AFailedReleaseIsRepeated(t *testing.T) {
	// failFirst answers fail for the first n calls and nil from then on.
	failFirst := func(n int, fail error) func() error {
		return func() error {
			if n--; n >= 0 {
				return fail
			}
			return nil
		}
	}
	for name, arm := range map[string]func(kv *releaseFaultKV){
		"record unreadable": func(kv *releaseFaultKV) {
			kv.onGet = failFirst(1, errors.New("injected read failure"))
		},
		"write refused": func(kv *releaseFaultKV) {
			refuse := failFirst(1, &service.CommandConflictError{Message: "injected refusal"})
			kv.onSwap = func(swap func() (bool, error)) (bool, error) {
				if err := refuse(); err != nil {
					return false, err
				}
				return swap()
			}
		},
		"write not applied": func(kv *releaseFaultKV) {
			refuse := failFirst(1, &kvstore.NotAppliedError{Err: errors.New("injected refusal")})
			kv.onSwap = func(swap func() (bool, error)) (bool, error) {
				if err := refuse(); err != nil {
					return false, err
				}
				return swap()
			}
		},
		"every swap lost": func(kv *releaseFaultKV) {
			// The tenant service gives up after eight lost swaps.
			lose := failFirst(8, errors.New("lost"))
			kv.onSwap = func(swap func() (bool, error)) (bool, error) {
				if lose() != nil {
					return false, nil
				}
				return swap()
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			forEachIdentityResource(t, func(t *testing.T, resource quota.Resource) {
				f := newReleaseFixture(t, 1)
				remove := f.create[resource](t, "one")
				f.requireUsage(t, resource, 1)
				arm(f.kv)
				if err := remove(); err != nil {
					t.Fatalf("delete: %v", err)
				}
				letReleasesEnd()
				f.requireUsage(t, resource, 0)
				f.requireLogged(t, resource, 0)
				f.create[resource](t, "two")
			})
		})
	}
}

// A decrement whose answer was lost may have committed, so it is not repeated:
// a second one would free the slot of the object that is still there.
func TestIdentityQuota_AReleaseOfUnknownOutcomeIsNotRepeated(t *testing.T) {
	for name, tc := range map[string]struct {
		commits bool
		err     error
		usage   int64
	}{
		"committed":     {commits: true, err: &service.ProposeError{Err: errors.New("answer lost")}, usage: 1},
		"not committed": {err: &service.ProposeError{Err: errors.New("answer lost")}, usage: 2},
		"unmarked":      {commits: true, err: errors.New("unclassified"), usage: 1},
		// The marker of an inner error does not settle an unknown outcome.
		"refusal inside":     {commits: true, err: &service.ProposeError{Err: &service.CommandConflictError{Message: "inner"}}, usage: 1},
		"not applied inside": {commits: true, err: &service.ProposeError{Err: &kvstore.NotAppliedError{Err: errors.New("inner")}}, usage: 1},
	} {
		t.Run(name, func(t *testing.T) {
			forEachIdentityResource(t, func(t *testing.T, resource quota.Resource) {
				f := newReleaseFixture(t, 4)
				remove := f.create[resource](t, "one")
				f.create[resource](t, "two")
				swaps := 0
				f.kv.onSwap = func(swap func() (bool, error)) (bool, error) {
					swaps++
					if tc.commits {
						if swapped, err := swap(); err != nil || !swapped {
							t.Errorf("swap = %t, %v", swapped, err)
						}
					}
					return false, tc.err
				}
				if err := remove(); err != nil {
					t.Fatalf("delete: %v", err)
				}
				letReleasesEnd()
				if swaps != 1 {
					t.Fatalf("swaps = %d, want 1", swaps)
				}
				f.requireUsage(t, resource, tc.usage)
				f.requireLogged(t, resource, 1)

				// A create in progress holds a slot and no object yet. The
				// next create leaves that slot alone.
				f.kv.onSwap = nil
				f.reserveOne(t, resource)
				f.create[resource](t, "three")
				f.requireUsage(t, resource, tc.usage+2)
				f.requireLogged(t, resource, 1)
			})
		})
	}
}

// refuseSwap answers every swap with a refusal that wrote nothing.
func refuseSwap(func() (bool, error)) (bool, error) {
	return false, &service.CommandConflictError{Message: "injected refusal"}
}

// A queued unit whose own return has an unknown outcome leaves the queue, so
// it is not returned twice.
func TestIdentityQuota_AnOwedUnitOfUnknownOutcomeIsDropped(t *testing.T) {
	forEachIdentityResource(t, func(t *testing.T, resource quota.Resource) {
		f := newReleaseFixture(t, 5)
		remove := f.create[resource](t, "one")
		f.create[resource](t, "two")
		f.kv.onSwap = refuseSwap
		if err := remove(); err != nil {
			t.Fatalf("delete: %v", err)
		}
		letReleasesEnd()
		f.requireUsage(t, resource, 2)
		f.kv.onSwap = nil
		f.reserveOne(t, resource)

		// The return commits and its answer is lost.
		f.kv.onSwap = func(swap func() (bool, error)) (bool, error) {
			f.kv.onSwap = nil
			if swapped, err := swap(); err != nil || !swapped {
				t.Errorf("swap = %t, %v", swapped, err)
			}
			return false, &service.ProposeError{Err: errors.New("answer lost")}
		}
		f.create[resource](t, "three")
		f.requireUsage(t, resource, 3)
		f.create[resource](t, "four")
		f.requireUsage(t, resource, 4)
		f.requireLogged(t, resource, 2)
	})
}

// A create that ends while it returns an owed unit, with every swap so far
// lost, leaves the unit to the next create.
func TestIdentityQuota_AnOwedUnitOutlivesACancelledCreate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newReleaseFixture(t, 2)
		q := &identityQuota{start: startUntilCleanup(t)}
		if err := q.bind(f.tenants, discardLog()); err != nil {
			t.Fatalf("bind: %v", err)
		}
		fillToLimit(t, q, 0, 2)
		f.kv.onSwap = refuseSwap
		q.Release(context.Background(), "acme", quota.ResourceUsers)
		letReleasesEnd()

		ctx, cancel := context.WithCancel(context.Background())
		f.kv.onSwap = func(func() (bool, error)) (bool, error) {
			cancel()
			return false, nil
		}
		if err := q.Reserve(ctx, "acme", quota.ResourceUsers, holds(1)); err == nil {
			t.Fatal("a create whose context ended took a slot, want an error")
		}
		f.kv.onSwap = nil
		fillToLimit(t, q, 1, 2)
	})
}

// A release that keeps failing holds up nobody, ends with its time limit and
// is logged once.
func TestIdentityQuota_AReleaseThatKeepsFailingIsLoggedOnce(t *testing.T) {
	forEachIdentityResource(t, func(t *testing.T, resource quota.Resource) {
		f := newReleaseFixture(t, 1)
		remove := f.create[resource](t, "one")
		swaps := 0
		f.kv.onSwap = func(func() (bool, error)) (bool, error) {
			swaps++
			return false, &service.CommandConflictError{Message: "injected refusal"}
		}
		start := time.Now()
		if err := remove(); err != nil {
			t.Fatalf("delete: %v", err)
		}
		if took := time.Since(start); took != 0 {
			t.Fatalf("the delete waited %s for the retries, want no wait", took)
		}
		letReleasesEnd()
		// The pause grows to a second, so the tries stay few.
		if swaps < 30 || swaps > 40 {
			t.Fatalf("swaps = %d, want 30 to 40 within the limit", swaps)
		}
		f.requireUsage(t, resource, 1)
		f.requireLogged(t, resource, 1)
	})
}

// A release that outlasts the caller's deadline does not fail the delete.
func TestIdentityQuota_ASlowReleaseDoesNotFailTheDelete(t *testing.T) {
	forEachIdentityResource(t, func(t *testing.T, resource quota.Resource) {
		f := newReleaseFixture(t, 1)
		f.deleteLimit = 5 * time.Second
		remove := f.create[resource](t, "one")
		f.kv.onSwap = func(func() (bool, error)) (bool, error) {
			return false, &service.CommandConflictError{Message: "injected refusal"}
		}
		if err := remove(); err != nil {
			t.Fatalf("delete: %v", err)
		}
		letReleasesEnd()
		f.requireLogged(t, resource, 1)
	})
}

// A record store that hangs does not hold up a delete: the caller has its
// answer before its own deadline, and the slot is returned once.
func TestIdentityQuota_ADeleteAnswersBeforeItsDeadline(t *testing.T) {
	for _, limit := range []time.Duration{500 * time.Millisecond, 5 * time.Second} {
		t.Run(limit.String(), func(t *testing.T) {
			forEachIdentityResource(t, func(t *testing.T, resource quota.Resource) {
				f := newReleaseFixture(t, 2)
				f.deleteLimit = limit
				f.create[resource](t, "one")
				remove := f.create[resource](t, "two")
				swaps := 0
				f.kv.onSwap = func(swap func() (bool, error)) (bool, error) {
					swaps++
					time.Sleep(20 * time.Second)
					return swap()
				}
				start := time.Now()
				if err := remove(); err != nil {
					t.Fatalf("delete: %v", err)
				}
				if took := time.Since(start); took >= limit {
					t.Fatalf("the delete took %s, want less than its deadline of %s", took, limit)
				}
				letReleasesEnd()
				if swaps != 1 {
					t.Fatalf("swaps = %d, want 1", swaps)
				}
				f.requireUsage(t, resource, 1)
				f.requireLogged(t, resource, 0)
			})
		})
	}
}

// The retries end with the node. A delete after that returns its slot itself.
func TestIdentityQuota_ReleasesEndWithTheNode(t *testing.T) {
	forEachIdentityResource(t, func(t *testing.T, resource quota.Resource) {
		f := newReleaseFixture(t, 2)
		first, second := f.create[resource](t, "one"), f.create[resource](t, "two")
		swaps := 0
		f.kv.onSwap = func(swap func() (bool, error)) (bool, error) {
			swaps++
			return refuseSwap(swap)
		}
		if err := first(); err != nil {
			t.Fatalf("delete: %v", err)
		}
		time.Sleep(time.Second)
		f.stopNode()
		synctest.Wait()
		f.requireLogged(t, resource, 1)
		before := swaps
		letReleasesEnd()
		if before < 2 || swaps != before {
			t.Fatalf("swaps = %d when the node stopped and %d later, want at least 2 and no more later", before, swaps)
		}

		f.kv.onSwap = nil
		if err := second(); err != nil {
			t.Fatalf("delete after the stop: %v", err)
		}
		f.requireUsage(t, resource, 1)
		f.requireLogged(t, resource, 1)
	})
}

// A tenant without a record took no slot, so there is nothing to give back.
func TestIdentityQuota_ReleaseWithoutATenantRecordIsSilent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newReleaseFixture(t, 1)
		q := &identityQuota{start: startUntilCleanup(t)}
		if err := q.bind(f.tenants, slog.New(slog.NewTextHandler(f.logs, nil))); err != nil {
			t.Fatalf("bind: %v", err)
		}
		q.Release(context.Background(), "nobody", quota.ResourceUsers)
		letReleasesEnd()
		if f.logs.Len() != 0 {
			t.Fatalf("logs = %q, want none", f.logs)
		}
	})
}

// errReturn proves that a decrement changed nothing.
var errReturn error = &kvstore.NotAppliedError{Err: errors.New("record store unavailable")}

// quotaTenants is what identityQuota uses of a tenant service.
type quotaTenants interface {
	tenant.TenantServicer
	quota.QuotaProvider
	CountQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, count func(context.Context) (int64, error)) error
}

// failingReturns is a tenant service over a real record store whose
// decrements run beforeReturn first and do not happen when it fails.
type failingReturns struct {
	quotaTenants
	beforeReturn func() error
}

func (f *failingReturns) DecrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*tenant.TenantInfo, error) {
	if err := f.beforeReturn(); err != nil {
		return nil, err
	}
	return f.quotaTenants.DecrementQuotaUsage(ctx, tenantID, resource, delta)
}

// newFailingReturns returns the quota of tenant acme, limited to maxUsers,
// and the buffer it logs to.
func newFailingReturns(t *testing.T, maxUsers int64, beforeReturn func() error) (*identityQuota, *failingReturns, *bytes.Buffer) {
	t.Helper()
	ctx := context.Background()
	svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), discardLog())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxUsers: maxUsers}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	tenants := &failingReturns{quotaTenants: svc.(quotaTenants), beforeReturn: beforeReturn}
	var logs bytes.Buffer
	q := &identityQuota{start: startUntilCleanup(t)}
	if err := q.bind(tenants, slog.New(slog.NewTextHandler(&logs, nil))); err != nil {
		t.Fatalf("bind: %v", err)
	}
	return q, tenants, &logs
}

// failWhile fails every return while failing is set.
func failWhile(failing *atomic.Bool) func() error {
	return func() error {
		if failing.Load() {
			return errReturn
		}
		return nil
	}
}

// fillToLimit creates users for a tenant that holds held of them, and
// requires that exactly limit fit.
func fillToLimit(t *testing.T, q *identityQuota, held, limit int64) {
	t.Helper()
	for ; held < limit; held++ {
		if err := q.Reserve(context.Background(), "acme", quota.ResourceUsers, holds(held)); err != nil {
			t.Fatalf("create with %d of %d held: %v", held, limit, err)
		}
	}
	var exceeded *quota.ExceededError
	err := q.Reserve(context.Background(), "acme", quota.ResourceUsers, holds(held))
	if !errors.As(err, &exceeded) || exceeded.Current != limit || exceeded.Limit != limit {
		t.Fatalf("create past the limit = %v, want a *quota.ExceededError for %d of %d", err, limit, limit)
	}
}

func TestIdentityQuota_FailedReleaseIsGivenBackBeforeTheNextCreate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 3
		var failing atomic.Bool
		q, tenants, logs := newFailingReturns(t, limit, failWhile(&failing))
		fillToLimit(t, q, 0, limit)

		failing.Store(true)
		q.Release(context.Background(), "acme", quota.ResourceUsers)
		letReleasesEnd()
		for _, want := range []string{"level=WARN", "quota units not returned", "tenant_id=acme", "resource=" + quota.ResourceUsers.String(), errReturn.Error()} {
			if !strings.Contains(logs.String(), want) {
				t.Errorf("the failed release logged %q, want it to contain %q", logs.String(), want)
			}
		}

		failing.Store(false)
		fillToLimit(t, q, limit-1, limit)
		if got, err := tenants.GetQuotaUsage(context.Background(), "acme", quota.ResourceUsers); err != nil || got != limit {
			t.Fatalf("usage = %d, %v, want %d", got, err, limit)
		}
	})
}

// Units stay owed while the store keeps failing, and all of them come back.
func TestIdentityQuota_OwedUnitsSurviveAFailedRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 3
		var failing atomic.Bool
		q, _, logs := newFailingReturns(t, limit, failWhile(&failing))
		fillToLimit(t, q, 0, limit)
		failing.Store(true)
		q.Release(context.Background(), "acme", quota.ResourceUsers)
		q.Release(context.Background(), "acme", quota.ResourceUsers)
		letReleasesEnd()

		var exceeded *quota.ExceededError
		if err := q.Reserve(context.Background(), "acme", quota.ResourceUsers, holds(1)); !errors.As(err, &exceeded) {
			t.Fatalf("create while the units cannot be returned = %v, want a *quota.ExceededError", err)
		}
		if got := strings.Count(logs.String(), "quota units not returned"); got != 3 {
			t.Fatalf("logged %d failed returns, want one for each release and one for the create:\n%s", got, logs)
		}
		failing.Store(false)
		fillToLimit(t, q, 1, limit)
	})
}

// A tenant without a record has no counter, so nothing is owed or logged.
func TestIdentityQuota_ReleaseWithoutATenantRecordOwesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, _, logs := newFailingReturns(t, 1, func() error { return nil })
		q.Release(context.Background(), "nobody", quota.ResourceUsers)
		letReleasesEnd()
		if logs.Len() != 0 || len(q.owed) != 0 {
			t.Fatalf("release logged %q and owes %d entries, want neither", logs, len(q.owed))
		}
	})
}

// A create that arrives while an owed unit is being returned waits for it
// instead of being refused, but no longer than its own context lasts.
func TestIdentityQuota_CreateWaitsForAnOwedUnitInReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		returning, proceed := make(chan struct{}), make(chan struct{})
		var failing atomic.Bool
		q, _, _ := newFailingReturns(t, 2, func() error {
			if failing.Load() {
				return errReturn
			}
			close(returning)
			<-proceed
			return nil
		})
		fillToLimit(t, q, 0, 2)
		failing.Store(true)
		q.Release(context.Background(), "acme", quota.ResourceUsers)
		q.Release(context.Background(), "acme", quota.ResourceUsers)
		letReleasesEnd()
		failing.Store(false)

		results := make(chan error, 2)
		create := func() {
			results <- q.Reserve(context.Background(), "acme", quota.ResourceUsers, holds(0))
		}
		go create()
		select {
		case <-returning:
		case err := <-results:
			t.Fatalf("the create ended with %v before the owed units were returned", err)
		}
		cancelled, cancel := context.WithCancel(context.Background())
		cancel()
		if err := q.Reserve(cancelled, "acme", quota.ResourceUsers, holds(0)); err == nil {
			t.Error("a create whose context ended took a slot, want an error")
		}
		go create()
		close(proceed)
		for range 2 {
			if err := <-results; err != nil {
				t.Errorf("create beside the return: %v", err)
			}
		}
	})
}

// Creates and deletes run side by side while every other return fails: the
// tenant never holds more than its limit, and afterwards can still fill it.
func TestIdentityQuota_FailingReleasesNeverExceedTheLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			limit   = 3
			workers = 8
			rounds  = 25
		)
		var calls atomic.Int64
		q, _, _ := newFailingReturns(t, limit, func() error {
			if calls.Add(1)%2 == 1 {
				return errReturn
			}
			return nil
		})
		var held, created atomic.Int64
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for range rounds {
					err := q.Reserve(context.Background(), "acme", quota.ResourceUsers, func(context.Context) (int64, error) {
						return held.Load(), nil
					})
					var exceeded *quota.ExceededError
					var contended *tenant.ConcurrentUpdateError
					if errors.As(err, &exceeded) || errors.As(err, &contended) {
						continue
					}
					if err != nil {
						t.Errorf("Reserve: %v", err)
						return
					}
					created.Add(1)
					if now := held.Add(1); now > limit {
						t.Errorf("the tenant holds %d users, want at most %d", now, limit)
					}
					held.Add(-1)
					q.Release(context.Background(), "acme", quota.ResourceUsers)
				}
			})
		}
		wg.Wait()
		if created.Load() <= limit {
			t.Fatalf("%d creates succeeded, want more than the limit of %d", created.Load(), limit)
		}
		letReleasesEnd()
		calls.Store(1) // the next return succeeds
		fillToLimit(t, q, 0, limit)
	})
}

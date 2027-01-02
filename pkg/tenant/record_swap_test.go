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

package tenant

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// quotaUsageSetter is SetQuotaUsage, which both services implement outside
// TenantServicer.
type quotaUsageSetter interface {
	SetQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, value int64) (*TenantInfo, error)
}

var (
	_ quotaUsageSetter = (*TenantService)(nil)
	_ quotaUsageSetter = (*kvTenantService)(nil)
)

// recordWrites are the tenant record writes other than UpdateTenant, each of
// which rewrites the whole record and so must commit against the record it
// read.
var recordWrites = map[string]func(ctx context.Context, svc TenantServicer) (*TenantInfo, error){
	"UpdateQuotas": func(ctx context.Context, svc TenantServicer) (*TenantInfo, error) {
		return svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxKeys: 100})
	},
	"UpdateEntitlements": func(ctx context.Context, svc TenantServicer) (*TenantInfo, error) {
		return svc.UpdateEntitlements(ctx, "acme", &quota.Entitlements{})
	},
	"IncrementQuotaUsage": func(ctx context.Context, svc TenantServicer) (*TenantInfo, error) {
		return svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceKeys, 2)
	},
	"DecrementQuotaUsage": func(ctx context.Context, svc TenantServicer) (*TenantInfo, error) {
		return svc.DecrementQuotaUsage(ctx, "acme", quota.ResourceKeys, 1)
	},
	"SetQuotaUsage": func(ctx context.Context, svc TenantServicer) (*TenantInfo, error) {
		return svc.(quotaUsageSetter).SetQuotaUsage(ctx, "acme", quota.ResourceKeys, 7)
	},
}

func TestRecordWrites_KeepAConcurrentSuspension(t *testing.T) {
	for write, do := range recordWrites {
		for name, c := range racedServices(t) {
			t.Run(write+"/"+name, func(t *testing.T) {
				ctx := context.Background()
				c.commitStatus(t, StatusSuspended)

				got, err := do(ctx, c.svc)
				if err != nil {
					t.Fatalf("%s: %v", write, err)
				}
				if got.Status != StatusSuspended {
					t.Fatalf("%s returned status %s, want suspended", write, got.Status)
				}
				stored, err := c.svc.GetTenant(ctx, "acme")
				if err != nil {
					t.Fatalf("GetTenant: %v", err)
				}
				if stored.Status != StatusSuspended {
					t.Fatalf("stored status %s after %s, want suspended", stored.Status, write)
				}
				want := statusChange{tenantID: "acme", from: StatusActive, to: StatusSuspended, settled: 1}
				if len(c.auditor.changes) != 1 || *c.auditor.changes[0] != want {
					t.Fatalf("audited %v, want only the suspension", c.auditor.changes)
				}
			})
		}
	}
}

func TestIncrementQuotaUsage_LimitCheckedAgainstCommittedUsage(t *testing.T) {
	for name, c := range racedServices(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			if _, err := c.svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxKeys: 1}); err != nil {
				t.Fatalf("UpdateQuotas: %v", err)
			}
			c.race.write = func() {
				if _, err := c.svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceKeys, 1); err != nil {
					t.Errorf("racing IncrementQuotaUsage: %v", err)
				}
			}

			_, err := c.svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceKeys, 1)
			var exceeded *QuotaExceededError
			if !errors.As(err, &exceeded) {
				t.Fatalf("IncrementQuotaUsage err = %v, want *QuotaExceededError", err)
			}
			if exceeded.Current != 1 || exceeded.Limit != 1 {
				t.Fatalf("exceeded = %+v, want current 1 of limit 1", exceeded)
			}
			usage, err := c.svc.GetQuotaUsage(ctx, "acme", quota.ResourceKeys)
			if err != nil {
				t.Fatalf("GetQuotaUsage: %v", err)
			}
			if usage != 1 {
				t.Fatalf("usage = %d, want 1: only the racing increment fits", usage)
			}
		})
	}
}

// TestUpdateQuotas_KeepsUsage: an update names limits only, so reapplying a
// cap after a SQLite database was created keeps that database counted and
// the cap still refuses a second one (#1716 Codex P1).
func TestCountQuotaUsage_RaisesNeverLowersAndRecounts(t *testing.T) {
	for name, c := range racedServices(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			svc := c.svc.(interface {
				CountQuotaUsage(context.Context, string, quota.Resource, func(context.Context) (int64, error)) error
			})
			usage := func(want int64) {
				t.Helper()
				if got, err := c.svc.GetQuotaUsage(ctx, "acme", quota.ResourceDatabases); err != nil || got != want {
					t.Fatalf("usage = %d, %v, want %d", got, err, want)
				}
			}
			held := int64(2)
			count := func(context.Context) (int64, error) { return held, nil }
			if err := svc.CountQuotaUsage(ctx, "acme", quota.ResourceDatabases, count); err != nil {
				t.Fatalf("CountQuotaUsage: %v", err)
			}
			usage(2)

			held = 1
			if err := svc.CountQuotaUsage(ctx, "acme", quota.ResourceDatabases, count); err != nil {
				t.Fatalf("CountQuotaUsage: %v", err)
			}
			usage(2)

			// A drop commits between the count and its write: the stale
			// count of 3 must not be recorded.
			held = 3
			c.race.write = func() {
				held = 1
				if _, err := c.svc.DecrementQuotaUsage(ctx, "acme", quota.ResourceDatabases, 1); err != nil {
					t.Errorf("racing DecrementQuotaUsage: %v", err)
				}
			}
			if err := svc.CountQuotaUsage(ctx, "acme", quota.ResourceDatabases, count); err != nil {
				t.Fatalf("CountQuotaUsage: %v", err)
			}
			usage(1)

			refused := errors.New("catalog unreadable")
			err := svc.CountQuotaUsage(ctx, "acme", quota.ResourceDatabases, func(context.Context) (int64, error) { return 9, refused })
			if !errors.Is(err, refused) {
				t.Fatalf("CountQuotaUsage err = %v, want the count's error", err)
			}
			usage(1)
		})
	}
}

// An older record holds a role slot for the built-in Owner. The first count
// frees that one slot and no other, and no later count or write undoes it.
func TestCountQuotaUsage_FreesTheOwnersRoleSlotOnce(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		recorded, existing, counted int64
	}{
		{"Owner alone", 1, 0, 0},
		{"Owner and a create in flight", 2, 0, 1},
		{"Owner and a custom role", 2, 1, 1},
		{"no slot for Owner", 1, 1, 1},
		{"roles that predate the metering", 1, 3, 3},
		{"nothing recorded", 0, 0, 0},
	} {
		for name, c := range racedServices(t) {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				ctx := context.Background()
				svc := c.svc.(interface {
					quotaUsageSetter
					CountQuotaUsage(context.Context, string, quota.Resource, func(context.Context) (int64, error)) error
				})
				count := func(existing, want int64) {
					t.Helper()
					if err := svc.CountQuotaUsage(ctx, "acme", quota.ResourceRoles, func(context.Context) (int64, error) { return existing, nil }); err != nil {
						t.Fatalf("CountQuotaUsage: %v", err)
					}
					if got, err := c.svc.GetQuotaUsage(ctx, "acme", quota.ResourceRoles); err != nil || got != want {
						t.Fatalf("usage = %d, %v, want %d", got, err, want)
					}
				}
				if tc.recorded > 0 {
					if _, err := svc.SetQuotaUsage(ctx, "acme", quota.ResourceRoles, tc.recorded); err != nil {
						t.Fatalf("SetQuotaUsage: %v", err)
					}
				}
				count(tc.existing, tc.counted)

				// A create in flight is not taken for Owner, whatever else
				// is written to the record in between.
				for write, do := range recordWrites {
					if _, err := do(ctx, c.svc); err != nil {
						t.Fatalf("%s: %v", write, err)
					}
				}
				if _, err := c.svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceRoles, 1); err != nil {
					t.Fatalf("IncrementQuotaUsage: %v", err)
				}
				count(tc.existing, tc.counted+1)
			})
		}
	}
}

// Of two first counts only one frees the slot, and a create that reserved
// beside them keeps its own.
func TestCountQuotaUsage_ConcurrentFirstCountsFreeOneSlot(t *testing.T) {
	for name, c := range racedServices(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			svc := c.svc.(interface {
				quotaUsageSetter
				CountQuotaUsage(context.Context, string, quota.Resource, func(context.Context) (int64, error)) error
			})
			none := func(context.Context) (int64, error) { return 0, nil }
			if _, err := svc.SetQuotaUsage(ctx, "acme", quota.ResourceRoles, 1); err != nil {
				t.Fatalf("SetQuotaUsage: %v", err)
			}
			// The racing create brings the counter back to the value the
			// first count read.
			c.race.write = func() {
				if err := svc.CountQuotaUsage(ctx, "acme", quota.ResourceRoles, none); err != nil {
					t.Errorf("racing CountQuotaUsage: %v", err)
				}
				if _, err := c.svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceRoles, 1); err != nil {
					t.Errorf("racing IncrementQuotaUsage: %v", err)
				}
			}
			if err := svc.CountQuotaUsage(ctx, "acme", quota.ResourceRoles, none); err != nil {
				t.Fatalf("CountQuotaUsage: %v", err)
			}
			if got, err := c.svc.GetQuotaUsage(ctx, "acme", quota.ResourceRoles); err != nil || got != 1 {
				t.Fatalf("usage = %d, %v, want 1 for the racing create", got, err)
			}
		})
	}
}

// A count that records no usage gives the record no quotas, so the tenant
// keeps inheriting the default limits.
func TestCountQuotaUsage_ACountOfNoRolesStoresNoQuotas(t *testing.T) {
	for name, c := range racedServices(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			svc := c.svc.(interface {
				CountQuotaUsage(context.Context, string, quota.Resource, func(context.Context) (int64, error)) error
			})
			if err := svc.CountQuotaUsage(ctx, "acme", quota.ResourceRoles, func(context.Context) (int64, error) { return 0, nil }); err != nil {
				t.Fatalf("CountQuotaUsage: %v", err)
			}
			if info, err := c.svc.GetTenant(ctx, "acme"); err != nil || info.Quotas != nil {
				t.Fatalf("record = %+v, %v, want no quotas", info, err)
			}
		})
	}
}

func TestUpdateQuotas_KeepsUsage(t *testing.T) {
	for name, c := range racedServices(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			limits := &quota.Quotas{MaxSQLiteDatabases: 1}
			if _, err := c.svc.UpdateQuotas(ctx, "acme", limits); err != nil {
				t.Fatalf("UpdateQuotas: %v", err)
			}
			if _, err := c.svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceSQLiteDatabases, 1); err != nil {
				t.Fatalf("IncrementQuotaUsage: %v", err)
			}
			if _, err := c.svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxSQLiteDatabases: 1}); err != nil {
				t.Fatalf("second UpdateQuotas: %v", err)
			}
			usage, err := c.svc.GetQuotaUsage(ctx, "acme", quota.ResourceSQLiteDatabases)
			if err != nil {
				t.Fatalf("GetQuotaUsage: %v", err)
			}
			if usage != 1 {
				t.Fatalf("usage after reapplying the cap = %d, want 1", usage)
			}
			_, err = c.svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceSQLiteDatabases, 1)
			var exceeded *QuotaExceededError
			if !errors.As(err, &exceeded) {
				t.Fatalf("second create err = %v, want *QuotaExceededError", err)
			}
			if limits.CurrentSQLiteDatabases != 0 {
				t.Fatalf("UpdateQuotas wrote usage into the caller's limits")
			}
		})
	}
}

// TestIncrementQuotaUsage_KeepsInheritedCap is round 18 finding #5: a
// tenant with no quotas of its own is held to the operator defaults, and the
// first usage it records must not replace them with zero limits. The checker
// is the one the SQLite admission gate builds (quota.Service over the tenant
// service, counting the persisted usage).
func TestIncrementQuotaUsage_KeepsInheritedCap(t *testing.T) {
	ctx := context.Background()
	defaults := &quota.Quotas{MaxSQLiteDatabases: 1, MaxDatabases: 7}
	svc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger(), WithDefaultQuotas(defaults))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	lim, err := quota.NewService(svc, nil)
	if err != nil {
		t.Fatalf("quota.NewService: %v", err)
	}
	lim.RegisterCounter(quota.ResourceSQLiteDatabases, func(ctx context.Context, tenantID string) (int64, error) {
		return svc.GetQuotaUsage(ctx, tenantID, quota.ResourceSQLiteDatabases)
	})

	// A write that records no usage leaves the record inheriting.
	if _, err := svc.DecrementQuotaUsage(ctx, "acme", quota.ResourceSQLiteDatabases, 1); err != nil {
		t.Fatalf("DecrementQuotaUsage: %v", err)
	}
	info, err := svc.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if info.Quotas != nil {
		t.Fatalf("a release of usage never held stored quotas %+v", *info.Quotas)
	}

	if err := lim.Check(ctx, "acme", quota.ResourceSQLiteDatabases); err != nil {
		t.Fatalf("first database refused: %v", err)
	}
	if _, err := svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceSQLiteDatabases, 1); err != nil {
		t.Fatalf("IncrementQuotaUsage: %v", err)
	}

	q, err := svc.Quotas(ctx, "acme")
	if err != nil {
		t.Fatalf("Quotas: %v", err)
	}
	if q.MaxSQLiteDatabases != 1 || q.MaxDatabases != 7 {
		t.Fatalf("Quotas after the first database = %+v, want the defaults' limits", *q)
	}
	if q.CurrentSQLiteDatabases != 1 {
		t.Fatalf("CurrentSQLiteDatabases = %d, want 1", q.CurrentSQLiteDatabases)
	}
	if defaults.CurrentSQLiteDatabases != 0 {
		t.Fatalf("usage was written into the operator defaults")
	}

	var exceeded *quota.ExceededError
	if err := lim.Check(ctx, "acme", quota.ResourceSQLiteDatabases); !errors.As(err, &exceeded) {
		t.Fatalf("second database admitted: Check err = %v, want *quota.ExceededError", err)
	}
	var over *QuotaExceededError
	if _, err := svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceSQLiteDatabases, 1); !errors.As(err, &over) {
		t.Fatalf("second IncrementQuotaUsage err = %v, want *QuotaExceededError", err)
	}
}

// TestIncrementQuotaUsage_InheritedCapBindsFirstWrite: with no quotas of its
// own, the first usage write is itself checked against the inherited cap.
func TestIncrementQuotaUsage_InheritedCapBindsFirstWrite(t *testing.T) {
	ctx := context.Background()
	svc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger(),
		WithDefaultQuotas(&quota.Quotas{MaxSQLiteDatabases: 1}))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	var over *QuotaExceededError
	if _, err := svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceSQLiteDatabases, 2); !errors.As(err, &over) {
		t.Fatalf("IncrementQuotaUsage by 2 under a cap of 1: err = %v, want *QuotaExceededError", err)
	}
	info, err := svc.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if info.Quotas != nil {
		t.Fatalf("a refused write stored quotas %+v", *info.Quotas)
	}
}

func TestRecordWrites_StoreWithoutSwapRefused(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	seedAcmeSeal(t, mem)
	unguarded := unguardedSealStore{mem}
	unguardedSvc, _ := newTestServiceWithStore(t, unguarded)
	kvInner := newMemKVStore()
	kvSvc, err := NewKVTenantService(kvInner, slog.Default())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	if _, err := kvSvc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	services := map[string]TenantServicer{
		"barrier-unguarded": unguardedSvc,
		"barrier-plain":     &TenantService{store: plainSealView{unguarded}, logger: slog.Default()},
		"kv-plain":          &kvTenantService{store: plainKVStoreView{kvInner}, logger: slog.Default()},
	}
	for write, do := range recordWrites {
		for name, svc := range services {
			t.Run(write+"/"+name, func(t *testing.T) {
				if _, err := do(ctx, svc); !errors.Is(err, ErrTenantUpdateNotAtomic) {
					t.Fatalf("%s = %v, want ErrTenantUpdateNotAtomic", write, err)
				}
			})
		}
	}
}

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

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

var errReturn = errors.New("record store unavailable")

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
	if _, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxUsers: new(int64(maxUsers))}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	tenants := &failingReturns{quotaTenants: svc.(quotaTenants), beforeReturn: beforeReturn}
	var logs bytes.Buffer
	q := &identityQuota{}
	if err := q.bind(tenants, slog.New(slog.NewTextHandler(&logs, nil))); err != nil {
		t.Fatalf("bind: %v", err)
	}
	return q, tenants, &logs
}

// failFirst fails the first n returns.
func failFirst(n int64) func() error {
	var calls atomic.Int64
	return func() error {
		if calls.Add(1) <= n {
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
	const limit = 3
	q, tenants, logs := newFailingReturns(t, limit, failFirst(1))
	fillToLimit(t, q, 0, limit)

	q.Release(context.Background(), "acme", quota.ResourceUsers)
	for _, want := range []string{"level=WARN", "quota units not returned", "tenant_id=acme", "resource=" + quota.ResourceUsers.String(), errReturn.Error()} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("the failed release logged %q, want it to contain %q", logs.String(), want)
		}
	}

	fillToLimit(t, q, limit-1, limit)
	if got, err := tenants.GetQuotaUsage(context.Background(), "acme", quota.ResourceUsers); err != nil || got != limit {
		t.Fatalf("usage = %d, %v, want %d", got, err, limit)
	}
}

// Units stay owed while the store keeps failing, and all of them come back.
func TestIdentityQuota_OwedUnitsSurviveAFailedRetry(t *testing.T) {
	const limit = 3
	q, _, logs := newFailingReturns(t, limit, failFirst(3))
	fillToLimit(t, q, 0, limit)
	q.Release(context.Background(), "acme", quota.ResourceUsers)
	q.Release(context.Background(), "acme", quota.ResourceUsers)

	var exceeded *quota.ExceededError
	if err := q.Reserve(context.Background(), "acme", quota.ResourceUsers, holds(1)); !errors.As(err, &exceeded) {
		t.Fatalf("create while the units cannot be returned = %v, want a *quota.ExceededError", err)
	}
	if got := strings.Count(logs.String(), "quota units not returned"); got != 3 {
		t.Fatalf("logged %d failed returns, want one for each of 3 failures:\n%s", got, logs)
	}
	fillToLimit(t, q, 1, limit)
}

// A tenant without a record has no counter, so nothing is owed or logged.
func TestIdentityQuota_ReleaseWithoutATenantRecordOwesNothing(t *testing.T) {
	q, _, logs := newFailingReturns(t, 1, failFirst(0))
	q.Release(context.Background(), "nobody", quota.ResourceUsers)
	if logs.Len() != 0 || len(q.owed) != 0 {
		t.Fatalf("release logged %q and owes %d entries, want neither", logs, len(q.owed))
	}
}

// A create that arrives while an owed unit is being returned waits for it
// instead of being refused, but no longer than its own context lasts.
func TestIdentityQuota_CreateWaitsForAnOwedUnitInReturn(t *testing.T) {
	returning, proceed := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	q, _, _ := newFailingReturns(t, 2, func() error {
		switch calls.Add(1) {
		case 1, 2:
			return errReturn
		case 3:
			close(returning)
			<-proceed
		}
		return nil
	})
	fillToLimit(t, q, 0, 2)
	q.Release(context.Background(), "acme", quota.ResourceUsers)
	q.Release(context.Background(), "acme", quota.ResourceUsers)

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
}

// Creates and deletes run side by side while every other return fails: the
// tenant never holds more than its limit, and afterwards can still fill it.
func TestIdentityQuota_FailingReleasesNeverExceedTheLimit(t *testing.T) {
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
	calls.Store(1) // the next return succeeds
	fillToLimit(t, q, 0, limit)
}

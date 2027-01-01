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

package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// policyLimits is a quota.QuotaProvider: a max_abac_policies per tenant,
// and err for a tenant it does not hold.
type policyLimits struct {
	max map[string]int64
	err error
}

func (l policyLimits) Quotas(_ context.Context, tenantID string) (*quota.Quotas, error) {
	limit, ok := l.max[tenantID]
	if !ok {
		return nil, l.err
	}
	return &quota.Quotas{MaxABACPolicies: limit}, nil
}

// unlimitedPolicies enforces quotas with policyTestTenant at no limit, so
// its creates are counted ones.
func unlimitedPolicies() PolicyServiceOption {
	return WithPolicyQuotas(policyLimits{max: map[string]int64{policyTestTenant: -1}})
}

func newQuotaPolicyService(t *testing.T, limit int64) (*PolicyService, *kvstoretest.GuardedMemoryStore) {
	t.Helper()
	store := kvstoretest.NewGuardedMemoryStore()
	svc, err := NewPolicyService(policyStores{policyTestTenant: store},
		WithPolicyQuotas(policyLimits{max: map[string]int64{policyTestTenant: limit}}))
	if err != nil {
		t.Fatalf("NewPolicyService: %v", err)
	}
	return svc, store
}

// storeRecords returns every record of store by key.
func storeRecords(t *testing.T, store kvstore.KVStore) map[string]string {
	t.Helper()
	records := map[string]string{}
	if err := store.Scan(context.Background(), "", func(key string, value []byte) error {
		records[key] = string(value)
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return records
}

func mustCreatePolicies(t *testing.T, svc *PolicyService, ctx context.Context, names ...string) {
	t.Helper()
	for _, name := range names {
		if _, err := svc.CreatePolicy(ctx, testPolicy(name, nil)); err != nil {
			t.Fatalf("CreatePolicy %s: %v", name, err)
		}
	}
}

func requirePolicyQuotaExceeded(t *testing.T, err error, current, limit int64) {
	t.Helper()
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) {
		t.Fatalf("CreatePolicy = %v, want *quota.ExceededError", err)
	}
	if exceeded.TenantID != policyTestTenant || exceeded.Resource != quota.ResourceABACPolicies ||
		exceeded.Current != current || exceeded.Limit != limit {
		t.Fatalf("refusal = %+v, want abac_policies %d of %d for %s", exceeded, current, limit, policyTestTenant)
	}
}

// TestPolicyQuota_RefusesBeyondCapAndWritesNothing fills the quota, is
// refused past it with the typed error and the store byte for byte as it
// was, and creates again once a delete has released one.
func TestPolicyQuota_RefusesBeyondCapAndWritesNothing(t *testing.T) {
	svc, store := newQuotaPolicyService(t, 2)
	ctx := policyCtx(policyTestTenant)
	mustCreatePolicies(t, svc, ctx, "one", "two")

	before := storeRecords(t, store)
	_, err := svc.CreatePolicy(ctx, testPolicy("three", nil))
	requirePolicyQuotaExceeded(t, err, 2, 2)
	after := storeRecords(t, store)
	if len(after) != len(before) {
		t.Fatalf("the refused create left %d records, had %d", len(after), len(before))
	}
	for key, value := range before {
		if after[key] != value {
			t.Fatalf("the refused create changed %s", key)
		}
	}

	// A name the tenant holds is a duplicate, not a quota refusal, and an
	// update of a policy at the cap is no create.
	var exists *PolicyExistsError
	if _, err := svc.CreatePolicy(ctx, testPolicy("one", nil)); !errors.As(err, &exists) {
		t.Fatalf("CreatePolicy(held name) = %v, want *PolicyExistsError", err)
	}
	if _, err := svc.UpdatePolicy(ctx, testPolicy("one", boolPtr(false))); err != nil {
		t.Fatalf("UpdatePolicy at the cap: %v", err)
	}

	if err := svc.DeletePolicy(ctx, "", "one"); err != nil {
		t.Fatalf("DeletePolicy: %v", err)
	}
	mustCreatePolicies(t, svc, ctx, "three")
	_, err = svc.CreatePolicy(ctx, testPolicy("four", nil))
	requirePolicyQuotaExceeded(t, err, 2, 2)
}

// TestPolicyQuota_CountsPoliciesWrittenBeforeIt holds a tenant to its quota
// over the policies it already had: records with no create count beside them.
func TestPolicyQuota_CountsPoliciesWrittenBeforeIt(t *testing.T) {
	svc, store := newQuotaPolicyService(t, 1)
	ctx := policyCtx(policyTestTenant)
	if err := store.Put(ctx, policyKey("old"), []byte(`{}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	_, err := svc.CreatePolicy(ctx, testPolicy("new", nil))
	requirePolicyQuotaExceeded(t, err, 1, 1)
}

func TestPolicyQuota_UnlimitedAndUnset(t *testing.T) {
	for _, limit := range []int64{-1, 0} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			svc, _ := newQuotaPolicyService(t, limit)
			mustCreatePolicies(t, svc, policyCtx(policyTestTenant), "a", "b", "c", "d")
		})
	}
}

// TestPolicyQuota_SystemTenantExempt creates in the system tenant although
// its limit would refuse the first policy and could not even be read.
func TestPolicyQuota_SystemTenantExempt(t *testing.T) {
	system := tenant.FromContext(context.Background())
	svc, err := NewPolicyService(policyStores{system: kvstoretest.NewGuardedMemoryStore()},
		WithPolicyQuotas(policyLimits{err: tenant.ErrTenantNotFound}))
	if err != nil {
		t.Fatalf("NewPolicyService: %v", err)
	}
	mustCreatePolicies(t, svc, context.Background(), "a", "b")
}

// TestPolicyQuota_UnreadableLimitRefuses pins that a limit that cannot be
// read refuses the create instead of allowing it.
func TestPolicyQuota_UnreadableLimitRefuses(t *testing.T) {
	store := kvstoretest.NewGuardedMemoryStore()
	svc, err := NewPolicyService(policyStores{policyTestTenant: store},
		WithPolicyQuotas(policyLimits{err: tenant.ErrTenantNotFound}))
	if err != nil {
		t.Fatalf("NewPolicyService: %v", err)
	}
	if _, err := svc.CreatePolicy(policyCtx(policyTestTenant), testPolicy("p", nil)); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("CreatePolicy = %v, want ErrTenantNotFound", err)
	}
	if records := storeRecords(t, store); len(records) != 0 {
		t.Fatalf("the refused create wrote %v", records)
	}
}

// interleavedStore runs between once, after a create has counted the
// tenant's policies and before its batch commits.
type interleavedStore struct {
	*kvstoretest.GuardedMemoryStore
	between func()
}

func (s *interleavedStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if run := s.between; run != nil {
		s.between = nil
		run()
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// TestPolicyQuota_InterleavedCreateCountsAgain lands another create of the
// tenant between a create's count and its commit: the last free place is
// taken, so the first create must count again and be refused.
func TestPolicyQuota_InterleavedCreateCountsAgain(t *testing.T) {
	store := &interleavedStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	svc, err := NewPolicyService(policyStores{policyTestTenant: store},
		WithPolicyQuotas(policyLimits{max: map[string]int64{policyTestTenant: 1}}))
	if err != nil {
		t.Fatalf("NewPolicyService: %v", err)
	}
	ctx := policyCtx(policyTestTenant)
	store.between = func() { mustCreatePolicies(t, svc, ctx, "winner") }
	_, err = svc.CreatePolicy(ctx, testPolicy("loser", nil))
	requirePolicyQuotaExceeded(t, err, 1, 1)
	page, err := svc.ListPolicies(ctx, "", "", 0)
	if err != nil || len(page.Policies) != 1 || page.Policies[0].Metadata.Name != "winner" {
		t.Fatalf("policies = %+v, %v; want only the winner", page, err)
	}
}

// TestPolicyQuota_ConcurrentCreatesHoldTheCap races more creates than the
// quota allows: exactly the quota commit, the rest get the typed refusal.
func TestPolicyQuota_ConcurrentCreatesHoldTheCap(t *testing.T) {
	const limit, creates = 3, 12
	svc, _ := newQuotaPolicyService(t, limit)
	ctx := policyCtx(policyTestTenant)
	errs := make([]error, creates)
	var wg sync.WaitGroup
	for i := range creates {
		wg.Go(func() {
			_, errs[i] = svc.CreatePolicy(ctx, testPolicy(fmt.Sprintf("p-%d", i), nil))
		})
	}
	wg.Wait()
	created := 0
	for _, err := range errs {
		if err == nil {
			created++
			continue
		}
		requirePolicyQuotaExceeded(t, err, limit, limit)
	}
	page, err := svc.ListPolicies(ctx, "", "", 0)
	if err != nil {
		t.Fatalf("ListPolicies: %v", err)
	}
	if created != limit || page.Total != limit {
		t.Fatalf("created %d, stored %d, want %d of each", created, page.Total, limit)
	}
}

// lostBatchStore loses every guarded batch and counts them.
type lostBatchStore struct {
	*kvstoretest.GuardedMemoryStore
	batches int
	err     error
	onBatch func()
}

func (s *lostBatchStore) PutAllIfAllUnchanged(context.Context, []kvstore.Guard, []kvstore.KV) (bool, error) {
	s.batches++
	if s.onBatch != nil {
		s.onBatch()
	}
	return false, s.err
}

func newLostBatchService(t *testing.T, store *lostBatchStore) *PolicyService {
	t.Helper()
	store.GuardedMemoryStore = kvstoretest.NewGuardedMemoryStore()
	svc, err := NewPolicyService(policyStores{policyTestTenant: store}, unlimitedPolicies())
	if err != nil {
		t.Fatalf("NewPolicyService: %v", err)
	}
	return svc
}

func TestPolicyCreate_GivesUpAsConflict(t *testing.T) {
	store := &lostBatchStore{}
	_, err := newLostBatchService(t, store).CreatePolicy(policyCtx(policyTestTenant), testPolicy("p", nil))
	var conflict *PolicyConflictError
	if !errors.As(err, &conflict) || conflict.Name != "p" || conflict.Tenant != policyTestTenant {
		t.Fatalf("CreatePolicy = %v, want *PolicyConflictError", err)
	}
	if store.batches != maxPolicyCreateAttempts {
		t.Fatalf("tried %d batches, want %d", store.batches, maxPolicyCreateAttempts)
	}
}

func TestPolicyCreate_BatchErrorPropagates(t *testing.T) {
	store := &lostBatchStore{err: errors.New("no quorum")}
	_, err := newLostBatchService(t, store).CreatePolicy(policyCtx(policyTestTenant), testPolicy("p", nil))
	if !errors.Is(err, store.err) || store.batches != 1 {
		t.Fatalf("CreatePolicy = %v after %d batches, want the store's error after 1", err, store.batches)
	}
}

func TestPolicyCreate_StopsWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(policyCtx(policyTestTenant))
	defer cancel()
	store := &lostBatchStore{onBatch: cancel}
	_, err := newLostBatchService(t, store).CreatePolicy(ctx, testPolicy("p", nil))
	if !errors.Is(err, context.Canceled) || store.batches != 1 {
		t.Fatalf("CreatePolicy = %v after %d batches, want context.Canceled after 1", err, store.batches)
	}
}

// noBatchStore is a guarded store whose backing engine reports no guarded
// batch.
type noBatchStore struct {
	*kvstoretest.GuardedMemoryStore
}

func (noBatchStore) HasGuardedBatch() bool { return false }

// TestPolicyCreate_UncountedNeedsNoGuardedBatch creates over a store with no
// guarded batch where no quota applies: without a quota provider, and in the
// system tenant with one. The name is still taken only once and no create
// count is stored.
func TestPolicyCreate_UncountedNeedsNoGuardedBatch(t *testing.T) {
	system := tenant.FromContext(context.Background())
	for name, tc := range map[string]struct {
		tenantID string
		opts     []PolicyServiceOption
	}{
		"no quota provider": {tenantID: policyTestTenant},
		"system tenant":     {tenantID: system, opts: []PolicyServiceOption{unlimitedPolicies()}},
	} {
		t.Run(name, func(t *testing.T) {
			store := kvstore.NewMemoryKVStore()
			svc, err := NewPolicyService(policyStores{tc.tenantID: store}, tc.opts...)
			if err != nil {
				t.Fatalf("NewPolicyService: %v", err)
			}
			ctx := policyCtx(tc.tenantID)
			mustCreatePolicies(t, svc, ctx, "p")
			var exists *PolicyExistsError
			if _, err := svc.CreatePolicy(ctx, testPolicy("p", nil)); !errors.As(err, &exists) {
				t.Fatalf("second CreatePolicy = %v, want *PolicyExistsError", err)
			}
			records := storeRecords(t, store)
			if _, held := records[policyKey("p")]; !held || len(records) != 1 {
				t.Fatalf("stored %v, want the policy alone", records)
			}
		})
	}
}

func TestPolicyCreate_StoreWithoutGuardedBatchRefused(t *testing.T) {
	for name, store := range map[string]kvstore.KVStore{
		"no batch method":     kvstore.NewMemoryKVStore(),
		"batch not supported": noBatchStore{kvstoretest.NewGuardedMemoryStore()},
	} {
		t.Run(name, func(t *testing.T) {
			svc, err := NewPolicyService(policyStores{policyTestTenant: store}, unlimitedPolicies())
			if err != nil {
				t.Fatalf("NewPolicyService: %v", err)
			}
			var unsupported *PolicyStoreUnsupportedError
			if _, err := svc.CreatePolicy(policyCtx(policyTestTenant), testPolicy("p", nil)); !errors.As(err, &unsupported) {
				t.Fatalf("CreatePolicy = %v, want *PolicyStoreUnsupportedError", err)
			}
		})
	}
}

func TestPolicyCreate_CorruptCreateCountRefused(t *testing.T) {
	svc, store := newQuotaPolicyService(t, -1)
	ctx := policyCtx(policyTestTenant)
	if err := store.Put(ctx, policyCreatesKey, []byte("many")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var corrupt *PolicyCorruptError
	if _, err := svc.CreatePolicy(ctx, testPolicy("p", nil)); !errors.As(err, &corrupt) || corrupt.Key != policyCreatesKey {
		t.Fatalf("CreatePolicy = %v, want *PolicyCorruptError on the create count", err)
	}
	if _, held := storeRecords(t, store)[policyKey("p")]; held {
		t.Fatal("the refused create wrote its policy")
	}
}

// TestPolicyQuota_CountFailureRefuses pins that a count that cannot be taken
// refuses the create.
func TestPolicyQuota_CountFailureRefuses(t *testing.T) {
	listErr := errors.New("list failed")
	svc, err := NewPolicyService(
		policyStores{policyTestTenant: listFailStore{kvstoretest.NewGuardedMemoryStore(), listErr}},
		WithPolicyQuotas(policyLimits{max: map[string]int64{policyTestTenant: 5}}))
	if err != nil {
		t.Fatalf("NewPolicyService: %v", err)
	}
	if _, err := svc.CreatePolicy(policyCtx(policyTestTenant), testPolicy("p", nil)); !errors.Is(err, listErr) {
		t.Fatalf("CreatePolicy = %v, want the list error", err)
	}
	if _, err := svc.countPolicies(context.Background(), "sealed"); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("countPolicies(sealed) = %v, want ErrTenantSealed", err)
	}
}

type listFailStore struct {
	*kvstoretest.GuardedMemoryStore
	err error
}

func (s listFailStore) List(context.Context, string) ([]string, error) { return nil, s.err }

// valueReadStore counts the records handed out with their value.
type valueReadStore struct {
	*kvstoretest.GuardedMemoryStore
	values int
}

func (s *valueReadStore) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := s.GuardedMemoryStore.Get(ctx, key)
	if value != nil {
		s.values++
	}
	return value, err
}

func (s *valueReadStore) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	return s.GuardedMemoryStore.Scan(ctx, prefix, func(key string, value []byte) error {
		s.values++
		return fn(key, value)
	})
}

// TestPolicyQuota_CountsKeysNotDocuments creates beside policies the tenant
// already holds: the count is taken from their keys, and the one value the
// create reads is the create count.
func TestPolicyQuota_CountsKeysNotDocuments(t *testing.T) {
	store := &valueReadStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	svc, err := NewPolicyService(policyStores{policyTestTenant: store},
		WithPolicyQuotas(policyLimits{max: map[string]int64{policyTestTenant: 4}}))
	if err != nil {
		t.Fatalf("NewPolicyService: %v", err)
	}
	ctx := policyCtx(policyTestTenant)
	mustCreatePolicies(t, svc, ctx, "a", "b", "c")
	store.values = 0
	mustCreatePolicies(t, svc, ctx, "d")
	if store.values != 1 {
		t.Fatalf("the create read %d values, want the create count alone", store.values)
	}
	_, err = svc.CreatePolicy(ctx, testPolicy("e", nil))
	requirePolicyQuotaExceeded(t, err, 4, 4)
}

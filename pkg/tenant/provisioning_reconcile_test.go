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
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// errCrashBeforeBind stands for the node stopping between the tenant
// record's commit and its first admin's bind.
var errCrashBeforeBind = errors.New("test: node stopped before the bind")

// provisioningFixture is one tenant service under test, with its tombstone
// reader and the isolation its creates use.
type provisioningFixture struct {
	name      string
	isolation IsolationType
	new       func(t *testing.T) (TenantServicer, tombstoneReader)
}

// provisioningFixtures covers the barrier-backed service with a prefix
// tenant (standalone), the same service with a raft-isolated tenant on the
// raft harness of the slice-1 raft test, and the no-seal KV service. Each
// keeps an undone id retired: the undo gate is active and a second node has
// not acknowledged the cleanup.
func provisioningFixtures() []provisioningFixture {
	return []provisioningFixture{
		{name: "standalone", isolation: IsolationPrefix, new: func(t *testing.T) (TenantServicer, tombstoneReader) {
			store := seal.NewMemoryBackend()
			svc := undoneService(t, store, "node-a")
			WithUndoCleanupRoster(rosterOf("node-a", "node-b"))(svc)
			return svc, store.Get
		}},
		{name: "raft", isolation: IsolationRaft, new: func(t *testing.T) (TenantServicer, tombstoneReader) {
			svc, _ := newRaftService(t)
			WithTenantUndoGate(undoActive)(svc)
			WithNodeID("node-a")(svc)
			WithUndoCleanupRoster(rosterOf("node-a", "node-b"))(svc)
			return svc, svc.store.Get
		}},
		{name: "kv", isolation: IsolationPrefix, new: func(t *testing.T) (TenantServicer, tombstoneReader) {
			store := kvstore.NewMemoryKVStore()
			svc, err := NewKVTenantService(store, testLogger())
			require.NoError(t, err)
			svc.(interface{ SetTenantUndoGate(func() error) }).SetTenantUndoGate(undoActive)
			return svc, store.Get
		}},
	}
}

// provisioningReconciler is the reconcile both services implement.
type provisioningReconciler interface {
	ReconcileProvisioning(ctx context.Context) ([]string, error)
	ListTenants(ctx context.Context) ([]TenantInfo, error)
	UndoCreateTenant(ctx context.Context, tenantID string) error
}

// crashBeforeBind runs a create whose node stops after the record committed
// and before the bind finished: the binder panics, so neither the
// activation nor the bind-failure undo runs, exactly as when the process
// dies there. It returns what the binder saw stored for the tenant.
func crashBeforeBind(t *testing.T, svc TenantServicer, id string, isolation IsolationType, opts ...CreateTenantOption) (seen *TenantInfo) {
	t.Helper()
	binder := FirstAdminBinderFunc(func(ctx context.Context, info *TenantInfo) error {
		stored, err := svc.GetTenant(ctx, info.ID)
		require.NoError(t, err)
		seen = stored
		panic(errCrashBeforeBind)
	})
	func() {
		defer func() {
			r := recover()
			require.Equal(t, errCrashBeforeBind, r, "the create did not reach its bind")
		}()
		_, _ = svc.CreateTenant(context.Background(), id, "Crashed "+id, isolation, append([]CreateTenantOption{WithFirstAdmin(binder)}, opts...)...)
	}()
	return seen
}

func TestCreateTenant_BindSuccessActivates(t *testing.T) {
	for _, fx := range provisioningFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			svc, _ := fx.new(t)
			ctx := context.Background()
			var during Status
			binder := FirstAdminBinderFunc(func(bctx context.Context, info *TenantInfo) error {
				stored, err := svc.GetTenant(bctx, info.ID)
				if err != nil {
					return err
				}
				during = stored.Status
				return nil
			})

			info, err := svc.CreateTenant(ctx, "acme", "Acme", fx.isolation, WithFirstAdmin(binder))
			require.NoError(t, err)
			assert.Equal(t, StatusProvisioning, during, "status between commit and bind")
			assert.Equal(t, StatusActive, info.Status, "status CreateTenant returned")
			stored, err := svc.GetTenant(ctx, "acme")
			require.NoError(t, err)
			assert.Equal(t, StatusActive, stored.Status, "stored status after the bind")
		})
	}
}

func TestCreateTenant_CrashBeforeBind_ReconcileUndoes(t *testing.T) {
	for _, fx := range provisioningFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			svc, readTombstone := fx.new(t)
			ctx := context.Background()

			seen := crashBeforeBind(t, svc, "acme", fx.isolation)
			require.NotNil(t, seen)
			assert.Equal(t, StatusProvisioning, seen.Status, "status the binder saw")
			left, err := svc.GetTenant(ctx, "acme")
			require.NoError(t, err, "the crashed create left no record")
			require.Equal(t, StatusProvisioning, left.Status, "a crashed create left the tenant usable")

			r := svc.(provisioningReconciler)
			later := left.CreatedAt.Add(ProvisioningReconcileAge + time.Minute)
			undone, _, err := reconcileProvisioning(ctx, testLogger(), r.ListTenants, r.UndoCreateTenant, later)
			require.NoError(t, err)
			assert.Equal(t, []string{"acme"}, undone)

			_, err = svc.GetTenant(ctx, "acme")
			assert.ErrorIs(t, err, ErrTenantNotFound, "GetTenant after the reconcile")
			assert.True(t, mustReadTombstone(t, readTombstone, "acme").Undone(), "the undone id carries no undone tombstone")
			_, err = svc.CreateTenant(ctx, "acme", "Acme", fx.isolation, testFirstAdmin())
			var pending *TenantUndoPendingError
			assert.True(t, errors.As(err, &pending), "re-create of the undone id before every ack = %v", err)
		})
	}
}

// An import's record is left for the import's age even before the import
// has written a database: a restore still decoding its bundle past
// ProvisioningReconcileAge is not undone under it.
func TestCreateTenant_ReconcileGivesAnImportItsAgeBeforeItsFirstWrite(t *testing.T) {
	for _, fx := range provisioningFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			svc, _ := fx.new(t)
			ctx := context.Background()
			crashBeforeBind(t, svc, "acme", fx.isolation, WithProvisioningImport())
			left, err := svc.GetTenant(ctx, "acme")
			require.NoError(t, err)
			require.Equal(t, StatusProvisioning, left.Status)

			r := svc.(provisioningReconciler)
			pastCreate := left.CreatedAt.Add(ProvisioningReconcileAge + time.Minute)
			undone, next, err := reconcileProvisioning(ctx, testLogger(), r.ListTenants, r.UndoCreateTenant, pastCreate)
			require.NoError(t, err)
			assert.Empty(t, undone, "an import's record was undone at a create's age")
			assert.True(t, next.Equal(left.CreatedAt.Add(ProvisioningImportReconcileAge)), "next pass at %v", next)
			_, err = svc.GetTenant(ctx, "acme")
			require.NoError(t, err, "the import's record is gone")

			pastImport := left.CreatedAt.Add(ProvisioningImportReconcileAge + time.Minute)
			undone, _, err = reconcileProvisioning(ctx, testLogger(), r.ListTenants, r.UndoCreateTenant, pastImport)
			require.NoError(t, err)
			assert.Equal(t, []string{"acme"}, undone, "an abandoned import's record outlived the import's age")
		})
	}
}

func TestCreateTenant_ReconcileLeavesYoungProvisioning(t *testing.T) {
	for _, fx := range provisioningFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			svc, _ := fx.new(t)
			ctx := context.Background()
			crashBeforeBind(t, svc, "acme", fx.isolation)
			left, err := svc.GetTenant(ctx, "acme")
			require.NoError(t, err)

			r := svc.(provisioningReconciler)
			inside := left.CreatedAt.Add(ProvisioningReconcileAge - time.Minute)
			undone, _, err := reconcileProvisioning(ctx, testLogger(), r.ListTenants, r.UndoCreateTenant, inside)
			require.NoError(t, err)
			assert.Empty(t, undone)
			// The service's own pass, at the real clock, leaves it too.
			undone, err = r.ReconcileProvisioning(ctx)
			require.NoError(t, err)
			assert.Empty(t, undone)

			kept, err := svc.GetTenant(ctx, "acme")
			require.NoError(t, err, "a create inside the bound was swept")
			assert.Equal(t, StatusProvisioning, kept.Status)
		})
	}
}

func TestCreateTenant_ReconcileLeavesActiveTenants(t *testing.T) {
	for _, fx := range provisioningFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			svc, _ := fx.new(t)
			ctx := context.Background()
			_, err := svc.CreateTenant(ctx, "acme", "Acme", fx.isolation, testFirstAdmin())
			require.NoError(t, err)

			r := svc.(provisioningReconciler)
			undone, _, err := reconcileProvisioning(ctx, testLogger(), r.ListTenants, r.UndoCreateTenant, time.Now().Add(24*time.Hour))
			require.NoError(t, err)
			assert.Empty(t, undone)
			_, err = svc.GetTenant(ctx, "acme")
			assert.NoError(t, err)
		})
	}
}

func TestReconcileDeletedTenants_UndoesUnfinishedCreates(t *testing.T) {
	store := seal.NewMemoryBackend()
	svc := undoneService(t, store, "node-a")
	ctx := context.Background()
	crashBeforeBind(t, svc, "acme", IsolationPrefix)
	// Age the record past the bound, as a node restarted long after the
	// crash finds it.
	_, err := svc.swapRecord(ctx, "acme", func(info *TenantInfo) (func(error), error) {
		info.CreatedAt = info.CreatedAt.Add(-ProvisioningReconcileAge - time.Minute)
		return nil, nil
	})
	require.NoError(t, err)

	_, err = svc.ReconcileDeletedTenants(ctx)
	require.NoError(t, err)
	_, err = svc.GetTenant(ctx, "acme")
	assert.ErrorIs(t, err, ErrTenantNotFound, "the boot reconcile left an unfinished create")
}

func TestStatus_ProvisioningSetOrLeftByNoStatusChange(t *testing.T) {
	for _, s := range []Status{StatusActive, StatusSuspended, StatusDisabled, "", "bogus"} {
		assert.False(t, s.CanTransitionTo(StatusProvisioning), "%q -> provisioning allowed", s)
		assert.False(t, StatusProvisioning.CanTransitionTo(s), "provisioning -> %q allowed", s)
	}
	assert.False(t, StatusProvisioning.IsActive())
	assert.True(t, StatusProvisioning.Valid())
}

// TestReconcileProvisioning_FailedUndoesAreCollected: a pass undoes every
// old StatusProvisioning record, leaves young and active ones, goes on past
// an undo that fails, and reports each failed id with its undo's error in
// *ProvisioningReconcileError, beside the ids it did undo. A list failure
// ends the pass before any undo.
func TestReconcileProvisioning_FailedUndoesAreCollected(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	old := now.Add(-2 * ProvisioningReconcileAge)
	infos := []TenantInfo{
		{ID: "stuck-a", Status: StatusProvisioning, CreatedAt: old},
		{ID: "stuck-b", Status: StatusProvisioning, CreatedAt: old},
		{ID: "stuck-c", Status: StatusProvisioning, CreatedAt: old},
		{ID: "young", Status: StatusProvisioning, CreatedAt: now},
		{ID: "live", Status: StatusActive, CreatedAt: old},
	}
	list := func(context.Context) ([]TenantInfo, error) { return infos, nil }
	errB := errors.New("undo b refused")
	errC := errors.New("undo c refused")
	var asked []string
	undo := func(_ context.Context, id string) error {
		asked = append(asked, id)
		switch id {
		case "stuck-b":
			return errB
		case "stuck-c":
			return errC
		}
		return nil
	}

	undone, _, err := reconcileProvisioning(ctx, testLogger(), list, undo, now)
	assert.Equal(t, []string{"stuck-a"}, undone)
	assert.Equal(t, []string{"stuck-a", "stuck-b", "stuck-c"}, asked, "young and active records are never undone")
	var failed *ProvisioningReconcileError
	require.ErrorAs(t, err, &failed)
	assert.Equal(t, map[string]error{"stuck-b": errB, "stuck-c": errC}, failed.Failed)
	assert.Contains(t, err.Error(), "tenant: undo unfinished creates: ")
	assert.Contains(t, err.Error(), "stuck-b: undo b refused")
	assert.Contains(t, err.Error(), "stuck-c: undo c refused")

	errList := errors.New("list failed")
	asked = nil
	undone, _, err = reconcileProvisioning(ctx, testLogger(),
		func(context.Context) ([]TenantInfo, error) { return nil, errList }, undo, now)
	assert.ErrorIs(t, err, errList)
	assert.Empty(t, undone)
	assert.Empty(t, asked)
}

type reconcileLister map[string][]string

func (l reconcileLister) TenantDatabases(_ context.Context, id string) ([]string, error) {
	return l[id], nil
}

type reconcileDropper struct {
	lister   reconcileLister
	implicit map[string][]string
	dropped  []string
}

func (d *reconcileDropper) DropProvisioningDatabase(_ context.Context, id, name string) error {
	d.dropped = append(d.dropped, id+"/"+name)
	d.lister[id] = slices.DeleteFunc(slices.Clone(d.lister[id]), func(n string) bool { return n == name })
	if d.implicit != nil {
		d.implicit[id] = slices.DeleteFunc(slices.Clone(d.implicit[id]), func(n string) bool { return n == name })
	}
	return nil
}

func (d *reconcileDropper) ProvisioningImplicitDatabases(_ context.Context, id string) ([]string, error) {
	return d.implicit[id], nil
}

// TestReconcileProvisioning_DropsAbandonedImport: an import the node stopped
// in the middle of leaves a provisioning tenant that owns databases, which
// the undo refuses. Once past ProvisioningImportReconcileAge its databases
// are dropped and the record undone; while its import may still run it is
// skipped, neither dropped nor reported.
func TestReconcileProvisioning_DropsAbandonedImport(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	infos := []TenantInfo{
		{ID: "abandoned", Status: StatusProvisioning, CreatedAt: now.Add(-2 * ProvisioningImportReconcileAge)},
		{ID: "importing", Status: StatusProvisioning, CreatedAt: now.Add(-2 * ProvisioningReconcileAge)},
		{ID: "bare", Status: StatusProvisioning, CreatedAt: now.Add(-2 * ProvisioningReconcileAge)},
	}
	lister := reconcileLister{"abandoned": {"orders", "users"}, "importing": {"orders"}}
	dropper := &reconcileDropper{lister: lister}
	seams := &teardownSeams{databases: lister}
	seams.SetProvisioningDatabaseDropper(dropper)
	var undoneIDs []string
	undo := func(_ context.Context, id string) error {
		if len(lister[id]) != 0 {
			return &TenantHasDatabasesError{TenantID: id, Databases: lister[id]}
		}
		undoneIDs = append(undoneIDs, id)
		return nil
	}
	list := func(context.Context) ([]TenantInfo, error) { return infos, nil }

	undone, _, err := seams.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"abandoned", "bare"}, undone)
	assert.Equal(t, []string{"abandoned", "bare"}, undoneIDs)
	assert.Equal(t, []string{"abandoned/orders", "abandoned/users"}, dropper.dropped)
	assert.Equal(t, []string{"orders"}, lister["importing"], "an import that may still run keeps its databases")
}

// TestReconcileProvisioning_ImplicitOnlyImportIsAnImport: an import that
// restores only the implicit default database owns no catalog record. A
// pass during its restore leaves it alone (it is younger than
// ProvisioningImportReconcileAge though older than ProvisioningReconcileAge);
// once abandoned, its implicit content is cleared before the undo.
func TestReconcileProvisioning_ImplicitOnlyImportIsAnImport(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	infos := []TenantInfo{
		{ID: "restoring", Status: StatusProvisioning, CreatedAt: now.Add(-2 * ProvisioningReconcileAge)},
		{ID: "abandoned", Status: StatusProvisioning, CreatedAt: now.Add(-2 * ProvisioningImportReconcileAge)},
	}
	lister := reconcileLister{}
	dropper := &reconcileDropper{lister: lister, implicit: map[string][]string{
		"restoring": {DefaultDatabase}, "abandoned": {DefaultDatabase},
	}}
	seams := &teardownSeams{databases: lister}
	seams.SetProvisioningDatabaseDropper(dropper)
	var undoneIDs []string
	undo := func(_ context.Context, id string) error {
		undoneIDs = append(undoneIDs, id)
		return nil
	}
	list := func(context.Context) ([]TenantInfo, error) { return infos, nil }

	undone, _, err := seams.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"abandoned"}, undone)
	assert.Equal(t, []string{"abandoned"}, undoneIDs)
	assert.Equal(t, []string{"abandoned/" + DefaultDatabase}, dropper.dropped)
	assert.Equal(t, []string{DefaultDatabase}, dropper.implicit["restoring"], "a live implicit-only import keeps its content")
}

// TestReconcileProvisioning_SkippedRecordSchedulesAPass: a pass shortly
// after a restart skips an import that may still be running; it reports
// when that record comes of age, and the retry runs a pass then without
// any other trigger.
func TestReconcileProvisioning_SkippedRecordSchedulesAPass(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	created := now.Add(-20 * time.Minute)
	infos := []TenantInfo{{ID: "importing", Status: StatusProvisioning, CreatedAt: created}}
	lister := reconcileLister{"importing": {"orders"}}
	seams := &teardownSeams{databases: lister}
	seams.SetProvisioningDatabaseDropper(&reconcileDropper{lister: lister})
	list := func(context.Context) ([]TenantInfo, error) { return infos, nil }
	undo := func(context.Context, string) error { return nil }

	undone, next, err := seams.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, nil, nil)
	require.NoError(t, err)
	assert.Empty(t, undone)
	assert.Equal(t, created.Add(ProvisioningImportReconcileAge), next)

	ran := make(chan struct{}, 2)
	run := func(context.Context) ([]string, error) {
		ran <- struct{}{}
		return nil, nil
	}
	var retry provisioningRetry
	retry.arm(testLogger(), now.Add(time.Hour), now, run)
	retry.arm(testLogger(), now.Add(10*time.Millisecond), now, run)
	retry.arm(testLogger(), now.Add(2*time.Hour), now, run)
	select {
	case <-ran:
	case <-time.After(10 * time.Second):
		t.Fatal("the scheduled provisioning pass never ran")
	}
	retry.mu.Lock()
	armed := retry.timer
	retry.mu.Unlock()
	assert.Nil(t, armed, "only the earliest pass stays scheduled, and it has run")
}

// TestReconcileProvisioning_FailedPassReArmsWithBackoff: a pass whose
// undo fails (a transient listing, view or revoke failure) contributes no
// record deadline of its own; the retry is re-armed after a bounded,
// doubling backoff instead, never later than a skipped record's own age,
// and a pass that succeeds resets it.
func TestReconcileProvisioning_FailedPassReArmsWithBackoff(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	infos := []TenantInfo{{ID: "stuck", Status: StatusProvisioning, CreatedAt: now.Add(-2 * ProvisioningImportReconcileAge)}}
	list := func(context.Context) ([]TenantInfo, error) { return infos, nil }
	errRevoke := errors.New("lease revoke: no leader")
	undo := func(context.Context, string) error { return errRevoke }
	seams := &teardownSeams{}

	_, next, err := seams.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, nil, nil)
	require.ErrorIs(t, err, errRevoke)
	require.True(t, next.IsZero(), "the failed record sets no deadline of its own")

	var retry provisioningRetry
	assert.Equal(t, now.Add(provisioningRetryBase), retry.backoff(next, now, err), "the first failure retries after the base delay")
	assert.Equal(t, now.Add(2*provisioningRetryBase), retry.backoff(next, now, err), "the delay doubles")
	for i := 0; i < 10; i++ {
		retry.backoff(next, now, err)
	}
	assert.Equal(t, now.Add(provisioningRetryMax), retry.backoff(next, now, err), "the delay is bounded")
	sooner := now.Add(time.Second)
	assert.Equal(t, sooner, retry.backoff(sooner, now, err), "a skipped record coming of age sooner keeps its deadline")
	assert.Equal(t, time.Time{}, retry.backoff(time.Time{}, now, nil), "a pass that succeeds schedules nothing")
	assert.Equal(t, now.Add(provisioningRetryBase), retry.backoff(time.Time{}, now, err), "and resets the backoff")

	// A failed listing re-arms the scheduled pass as well.
	_, next, err = reconcileProvisioning(ctx, testLogger(), func(context.Context) ([]TenantInfo, error) { return nil, errRevoke }, undo, now)
	require.Error(t, err)
	var fresh provisioningRetry
	assert.False(t, fresh.backoff(next, now, err).IsZero())
}

// hookedDropper records each drop and runs hook before the first one. Like
// the store's drop, it does not stop when its context ends; with fenced
// set it checks the pass's claim (CheckProvisioningFence) before it
// drops, as the store does before each destructive write, and fail makes
// every drop fail after the hook.
type hookedDropper struct {
	dropped []string
	hook    func()
	fenced  bool
	fail    error
}

func (d *hookedDropper) DropProvisioningDatabase(ctx context.Context, tenantID, name string) error {
	if d.hook != nil {
		hook := d.hook
		d.hook = nil
		hook()
	}
	if d.fail != nil {
		return d.fail
	}
	if d.fenced {
		if err := CheckProvisioningFence(ctx); err != nil {
			return err
		}
	}
	d.dropped = append(d.dropped, tenantID+"/"+name)
	return nil
}

func (d *hookedDropper) ProvisioningImplicitDatabases(context.Context, string) ([]string, error) {
	return nil, nil
}

// abandonedImport stores an abandoned import's provisioning record under id
// "reused" owning orders and users, and returns the service, the record and
// a function that stores a record directly (another node's write).
func abandonedImport(t *testing.T, ctx context.Context, now time.Time) (*TenantService, TenantInfo, func(TenantInfo)) {
	t.Helper()
	store := seal.NewMemoryBackend()
	svc, _ := newTestServiceWithStore(t, store)
	old := TenantInfo{ID: "reused", Name: "reused", Status: StatusProvisioning, CreatedAt: now.Add(-2 * ProvisioningImportReconcileAge)}
	putRecord := func(info TenantInfo) {
		raw, err := marshalTenantRecord(&info)
		require.NoError(t, err)
		require.NoError(t, store.Put(ctx, MetadataKey(info.ID), raw))
	}
	putRecord(old)
	svc.SetDatabaseLister(reconcileLister{"reused": {"orders", "users"}})
	return svc, old, putRecord
}

// TestReconcileProvisioning_OverlappingPassIsExcluded runs a second pass
// while the first drops its first database. The first pass's exclusive
// cleanup claim refuses the second, which drops nothing and undoes
// nothing, so it can never release the id under the first; the first
// finishes alone and its claim is gone from the record it undid.
func TestReconcileProvisioning_OverlappingPassIsExcluded(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	svc, old, _ := abandonedImport(t, ctx, now)
	list := func(context.Context) ([]TenantInfo, error) { return []TenantInfo{old}, nil }
	var secondUndone []string
	var secondErr error
	var secondDone []string
	dropper := &hookedDropper{}
	dropper.hook = func() {
		undo := func(_ context.Context, id string) error {
			secondUndone = append(secondUndone, id)
			return nil
		}
		secondDone, _, secondErr = svc.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, svc.swapRecord, svc.store.Get)
	}
	svc.SetProvisioningDatabaseDropper(dropper)
	var firstUndone []string
	undo := func(_ context.Context, id string) error {
		firstUndone = append(firstUndone, id)
		return nil
	}

	undone, _, err := svc.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, svc.swapRecord, svc.store.Get)
	require.NoError(t, err)
	require.NoError(t, secondErr)
	assert.Empty(t, secondDone, "the overlapping pass undoes nothing")
	assert.Empty(t, secondUndone)
	assert.Equal(t, []string{"reused"}, undone)
	assert.Equal(t, []string{"reused"}, firstUndone)
	assert.Equal(t, []string{"reused/orders", "reused/users"}, dropper.dropped, "only the claiming pass drops")
	info, err := svc.GetTenant(ctx, "reused")
	require.NoError(t, err)
	assert.Nil(t, info.cleanupClaim, "the pass releases its claim when it ends")
}

// TestReconcileProvisioning_HeldClaimOutlivesSlowDrop pauses a pass inside
// its first drop for several claim TTLs, with a drop that ignores its
// context as the store's does. The heartbeat keeps the claim held until the
// drop returns, so a pass started meanwhile drops and undoes nothing, and
// the slow pass finishes the cleanup alone.
func TestReconcileProvisioning_HeldClaimOutlivesSlowDrop(t *testing.T) {
	ttl := ProvisioningCleanupClaimTTL
	ProvisioningCleanupClaimTTL = 200 * time.Millisecond
	t.Cleanup(func() { ProvisioningCleanupClaimTTL = ttl })
	ctx := context.Background()
	now := time.Now().UTC()
	svc, old, _ := abandonedImport(t, ctx, now)
	list := func(context.Context) ([]TenantInfo, error) { return []TenantInfo{old}, nil }
	var secondErr error
	var secondDone, secondUndone []string
	dropper := &hookedDropper{fenced: true}
	dropper.hook = func() {
		time.Sleep(3 * ProvisioningCleanupClaimTTL)
		undo := func(_ context.Context, id string) error {
			secondUndone = append(secondUndone, id)
			return nil
		}
		secondDone, _, secondErr = svc.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, svc.swapRecord, svc.store.Get)
	}
	svc.SetProvisioningDatabaseDropper(dropper)
	var undoneBy []string
	undo := func(_ context.Context, id string) error {
		undoneBy = append(undoneBy, id)
		return nil
	}

	undone, _, err := svc.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, svc.swapRecord, svc.store.Get)
	require.NoError(t, err)
	require.NoError(t, secondErr)
	assert.Empty(t, secondDone, "the claim never lapsed under the slow drop")
	assert.Empty(t, secondUndone)
	assert.Equal(t, []string{"reused"}, undone)
	assert.Equal(t, []string{"reused"}, undoneBy)
	assert.Equal(t, []string{"reused/orders", "reused/users"}, dropper.dropped, "only the slow pass drops, once each")
}

// TestReconcileProvisioning_LostClaimFencesDrop replaces the record with a
// new tenant on the same id while a pass is inside its first drop (the id
// was released and reused). The drop's fence re-takes the claim on the
// incarnation the pass read, which is gone, so the drop writes nothing, the
// pass undoes nothing and the replacement keeps its record.
func TestReconcileProvisioning_LostClaimFencesDrop(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	svc, old, putRecord := abandonedImport(t, ctx, now)
	list := func(context.Context) ([]TenantInfo, error) { return []TenantInfo{old}, nil }
	dropper := &hookedDropper{fenced: true}
	dropper.hook = func() {
		putRecord(TenantInfo{ID: "reused", Name: "reused", Status: StatusProvisioning, CreatedAt: now})
	}
	svc.SetProvisioningDatabaseDropper(dropper)
	var undoneBy []string
	undo := func(_ context.Context, id string) error {
		undoneBy = append(undoneBy, id)
		return nil
	}

	undone, _, err := svc.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, svc.swapRecord, svc.store.Get)
	require.NoError(t, err, "the pass skips the tenant whose claim it lost")
	assert.Empty(t, undone)
	assert.Empty(t, undoneBy, "the replacement tenant is never undone")
	assert.Empty(t, dropper.dropped, "the fence refuses the drop once the claimed incarnation is gone")
	info, err := svc.GetTenant(ctx, "reused")
	require.NoError(t, err)
	assert.True(t, info.CreatedAt.Equal(now), "the replacement's record is kept")
	assert.Nil(t, info.cleanupClaim, "the replacement's record carries no claim of the stale pass")
}

// TestReconcileProvisioning_UndoOutlivesItsRecord runs the real undo under
// the claim and keeps it running for several claim TTLs after it deleted
// the record, as a teardown does. The heartbeat finds the record gone and
// the incarnation's undone tombstone in its place, so the claim passes to
// the tombstone: the undo's context is not cancelled and its fence still
// passes. A tombstone of another incarnation does not take the claim.
func TestReconcileProvisioning_UndoOutlivesItsRecord(t *testing.T) {
	ttl := ProvisioningCleanupClaimTTL
	ProvisioningCleanupClaimTTL = 200 * time.Millisecond
	t.Cleanup(func() { ProvisioningCleanupClaimTTL = ttl })
	ctx := context.Background()
	now := time.Now().UTC()
	store := seal.NewMemoryBackend()
	svc := undoneService(t, store, "node-a")
	old := TenantInfo{ID: "abandoned", Name: "abandoned", Status: StatusProvisioning, CreatedAt: now.Add(-2 * ProvisioningReconcileAge)}
	raw, err := marshalTenantRecord(&old)
	require.NoError(t, err)
	require.NoError(t, store.Put(ctx, MetadataKey(old.ID), raw))
	list := func(context.Context) ([]TenantInfo, error) { return []TenantInfo{old}, nil }
	var teardownErr error
	undo := func(uctx context.Context, id string) error {
		if err := svc.UndoCreateTenant(uctx, id); err != nil {
			return err
		}
		time.Sleep(3 * ProvisioningCleanupClaimTTL)
		teardownErr = errors.Join(uctx.Err(), CheckProvisioningFence(uctx))
		return nil
	}

	undone, _, err := svc.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, svc.swapRecord, svc.store.Get)
	require.NoError(t, err)
	assert.Equal(t, []string{"abandoned"}, undone)
	require.NoError(t, teardownErr, "the undo's own record deletion must not cancel the teardown under it")

	other := &provisioningClaim{swap: svc.swapRecord, tombstones: svc.store.Get, id: old.ID, created: now}
	assert.ErrorIs(t, other.renew(ctx), errProvisioningImportInFlight, "another incarnation's tombstone is no claim of this pass")
}

// TestReconcileProvisioning_FailedDropKeepsClaim fails a pass's drop. Its
// outcome is unsettled (a write it proposed may still apply), so the pass
// leaves its claim on the record to lapse rather than releasing it, and a
// pass started right after drops and undoes nothing.
func TestReconcileProvisioning_FailedDropKeepsClaim(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	svc, old, _ := abandonedImport(t, ctx, now)
	list := func(context.Context) ([]TenantInfo, error) { return []TenantInfo{old}, nil }
	errDrop := errors.New("drop timed out")
	dropper := &hookedDropper{fail: errDrop}
	svc.SetProvisioningDatabaseDropper(dropper)
	var undoneBy []string
	undo := func(_ context.Context, id string) error {
		undoneBy = append(undoneBy, id)
		return nil
	}

	_, _, err := svc.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, svc.swapRecord, svc.store.Get)
	require.ErrorIs(t, err, errDrop)
	info, err := svc.GetTenant(ctx, "reused")
	require.NoError(t, err)
	require.NotNil(t, info.cleanupClaim, "a failed drop keeps the claim")
	assert.True(t, info.cleanupClaim.Until.After(time.Now()), "the kept claim lapses only at its TTL")

	dropper.fail = nil
	undone, next, err := svc.reconcileProvisioningWith(ctx, testLogger(), list, undo, now, svc.swapRecord, svc.store.Get)
	require.NoError(t, err)
	assert.Empty(t, undone)
	assert.Empty(t, undoneBy)
	assert.Empty(t, dropper.dropped, "no pass acts while the failed drop's claim is unexpired")
	assert.True(t, next.Equal(info.cleanupClaim.Until),
		"the skipped record is retried when the claim lapses, not at its import age, which is past: got %s", next)
}

// TestProvisioningSkipRetry_NeverAtOnce: a record skipped as in flight is
// retried at the competing claim's lapse, else at its import age, and
// never sooner than provisioningRetryBase, so a deadline already past does
// not re-run the pass at once.
func TestProvisioningSkipRetry_NeverAtOnce(t *testing.T) {
	now := time.Now()
	floor := now.Add(provisioningRetryBase)
	young := now.Add(-time.Minute)
	assert.Equal(t, young.Add(ProvisioningImportReconcileAge), provisioningSkipRetry(errProvisioningImportInFlight, young, now))
	abandoned := now.Add(-2 * ProvisioningImportReconcileAge)
	assert.Equal(t, floor, provisioningSkipRetry(errProvisioningImportInFlight, abandoned, now), "a past import age waits the base delay")
	until := now.Add(3 * time.Minute)
	held := fmt.Errorf("renew: %w", &provisioningClaimHeldError{until: until})
	assert.Equal(t, until, provisioningSkipRetry(held, abandoned, now), "a held claim is retried at its lapse")
	assert.Equal(t, floor, provisioningSkipRetry(&provisioningClaimHeldError{until: now}, abandoned, now), "a claim lapsing now waits the base delay")
	assert.ErrorIs(t, held, errProvisioningImportInFlight)
}

// TestProvisioningRetry_StopEndsRetries: stopping the retry (the node's
// shutdown) cancels the context of the pass it is running and waits for
// that pass to return, drops the scheduled pass and arms no more, so no
// retry outlives the node.
func TestProvisioningRetry_StopEndsRetries(t *testing.T) {
	now := time.Now()
	entered := make(chan struct{})
	returned := make(chan error, 1)
	var calls atomic.Int32
	run := func(ctx context.Context) ([]string, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-ctx.Done()
			returned <- ctx.Err()
		}
		return nil, nil
	}
	var retry provisioningRetry
	retry.arm(testLogger(), now.Add(-time.Second), now, run)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the scheduled provisioning pass never ran")
	}
	retry.stop()
	select {
	case err := <-returned:
		assert.ErrorIs(t, err, context.Canceled, "stop cancels the running pass")
	default:
		t.Fatal("stop returned before the running pass did")
	}

	retry.arm(testLogger(), now.Add(-time.Second), now, run)
	retry.mu.Lock()
	armed := retry.timer
	retry.mu.Unlock()
	assert.Nil(t, armed, "a stopped retry arms no more passes")
	time.Sleep(1500 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load(), "no pass runs after stop")
}

// TestCreateTenant_SystemTenantMustBePrefix: on the internal bootstrap path,
// which the reserved-id check lets through, the system tenant id is refused
// any isolation but prefix, before anything is written.
func TestCreateTenant_SystemTenantMustBePrefix(t *testing.T) {
	ctx := WithInternalCall(context.Background())
	store := seal.NewMemoryBackend()
	svc, _ := newTestServiceWithStore(t, store)
	for _, iso := range []IsolationType{IsolationBarrier, IsolationVolume, IsolationRaft} {
		_, err := svc.CreateTenant(ctx, tenantid.System, "System", iso, testFirstAdmin())
		assert.ErrorIs(t, err, ErrSystemTenantMustBePrefix, "isolation %s", iso)
		rec, gerr := store.Get(ctx, MetadataKey(tenantid.System))
		assert.True(t, gerr != nil || rec == nil, "isolation %s: a refused system create left a record", iso)
	}
}

func TestCreateTenant_ActivationRefusedUndoesTheCreate(t *testing.T) {
	store := seal.NewMemoryBackend()
	svc := undoneService(t, store, "node-a")
	ctx := context.Background()
	// A binder that succeeds after the record left provisioning (a
	// reconcile, or a hand edit of the store) must not activate it.
	binder := FirstAdminBinderFunc(func(bctx context.Context, info *TenantInfo) error {
		_, err := svc.swapRecord(bctx, info.ID, func(i *TenantInfo) (func(error), error) {
			i.Status = StatusSuspended
			return nil, nil
		})
		return err
	})
	_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithFirstAdmin(binder))
	var bindErr *FirstAdminBindError
	require.True(t, errors.As(err, &bindErr), "CreateTenant = %v, want *FirstAdminBindError", err)
	assert.NoError(t, bindErr.UndoErr)
	var act *TenantActivationError
	require.True(t, errors.As(err, &act), "cause = %v", err)
	var te *StatusTransitionError
	assert.True(t, errors.As(err, &te))
	_, err = svc.GetTenant(ctx, "acme")
	assert.ErrorIs(t, err, ErrTenantNotFound)
}

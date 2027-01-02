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

package role

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// writeHook runs instead of a write. op performs the write.
type writeHook func(ctx context.Context, op func() (bool, error)) (bool, error)

// run performs op through h when it is set.
func (h writeHook) run(ctx context.Context, op func() (bool, error)) (bool, error) {
	if h == nil {
		return op()
	}
	return h(ctx, op)
}

// renameStore is a memKVStore with a hook for each kind of write a rename
// makes, one that runs after a key is read and one that runs before a single
// key is deleted. noBatch hides the guarded batch.
type renameStore struct {
	*memKVStore
	noBatch bool
	read    func(key string)
	claim   writeHook
	swap    writeHook
	remove  writeHook
	batch   writeHook
	erase   func(key string)
}

func (s *renameStore) Delete(ctx context.Context, key string) error {
	if s.erase != nil {
		s.erase(key)
	}
	return s.memKVStore.Delete(ctx, key)
}

func (s *renameStore) HasGuardedBatch() bool { return !s.noBatch }

func (s *renameStore) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := s.memKVStore.Get(ctx, key)
	if s.read != nil {
		s.read(key)
	}
	return value, err
}

func (s *renameStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return s.claim.run(ctx, func() (bool, error) { return s.memKVStore.PutIfAbsent(ctx, key, value) })
}

func (s *renameStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return s.swap.run(ctx, func() (bool, error) { return s.memKVStore.CompareAndSwap(ctx, key, expected, next) })
}

func (s *renameStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if s.erase != nil {
		s.erase(key)
	}
	return s.remove.run(ctx, func() (bool, error) { return s.memKVStore.CompareAndDelete(ctx, key, expected) })
}

func (s *renameStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return s.batch.run(ctx, func() (bool, error) { return s.memKVStore.PutAllIfAllUnchanged(ctx, guards, writes) })
}

// renameFixture is a role "a" of tenant acme, the service under test and
// another service over the same records whose writes run no hook.
type renameFixture struct {
	kv    *renameStore
	svc   RoleServicer
	other RoleServicer
	role  *Role
}

func newRenameFixture(t *testing.T, noBatch bool, opts ...Option) *renameFixture {
	t.Helper()
	mem := newMemKVStore()
	kv := &renameStore{memKVStore: mem, noBatch: noBatch}
	svc, err := NewStore(kv, append([]Option{WithReconcilePolling(time.Millisecond, 500*time.Millisecond)}, opts...)...)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return &renameFixture{
		kv: kv, svc: svc,
		other: mustRoleStore(t, &renameStore{memKVStore: mem, noBatch: noBatch}),
		role:  createTestRole(t, svc, "a", "acme"),
	}
}

// rename is an update of the fixture's role to name by svc.
func (f *renameFixture) rename(svc RoleServicer, name string) error {
	_, err := svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: f.role.ID, Name: name})
	return err
}

// permit is another writer's change of the role's permissions.
func (f *renameFixture) permit(t *testing.T, p permission.Permission) {
	t.Helper()
	if _, err := f.other.UpdateRole(context.Background(), &UpdateRoleRequest{
		ID: f.role.ID, Permissions: []permission.Permission{p},
	}); err != nil {
		t.Errorf("concurrent permission change: %v", err)
	}
}

// requireEntries asserts which of the names a and b have an index entry of
// the role.
func (f *renameFixture) requireEntries(t *testing.T, want map[string]bool) {
	t.Helper()
	for name, kept := range want {
		v := nameIndexValue(t, f.kv.memKVStore, "acme", name)
		if kept && string(v) != f.role.ID {
			t.Errorf("index entry of %q = %q, want the role's id %q", name, v, f.role.ID)
		}
		if !kept && v != nil {
			t.Errorf("index entry of %q = %q, want none", name, v)
		}
	}
}

// requireReported asserts that err reports an entry the update left, and that
// the injected fault is among its failures.
func requireReported(t *testing.T, err error) {
	t.Helper()
	var reported *IndexCompensationError
	if !errors.As(err, &reported) || !errors.Is(errors.Join(reported.Failures...), errInjectedWrite) {
		t.Errorf("UpdateRole = %v, want *IndexCompensationError with the injected fault", err)
	}
}

// Two requests rename one role to one name. The claim of the slower one loses
// its answer, and the entry under the name is the other request's.
func TestUpdateRole_LostClaimKeepsTheWinnersEntry(t *testing.T) {
	f := newRenameFixture(t, true)
	f.kv.claim = func(_ context.Context, op func() (bool, error)) (bool, error) {
		if err := f.rename(f.other, "b"); err != nil {
			t.Errorf("concurrent rename: %v", err)
		}
		if _, err := op(); err != nil {
			t.Errorf("PutIfAbsent: %v", err)
		}
		return false, errInjectedWrite
	}
	requireReported(t, f.rename(f.svc, "b"))
	f.requireEntries(t, map[string]bool{"a": false, "b": true})
	requireNames(t, f.svc, f.role.ID, "b", "a")
}

// A claim that is proven not written leaves nothing to report.
func TestUpdateRole_RefusedClaimIsNotReported(t *testing.T) {
	f := newRenameFixture(t, true)
	f.kv.claim = func(context.Context, func() (bool, error)) (bool, error) {
		return false, &kvstore.NotAppliedError{Err: errInjectedWrite}
	}
	err := f.rename(f.svc, "b")
	var reported *IndexCompensationError
	if !errors.Is(err, errInjectedWrite) || errors.As(err, &reported) {
		t.Errorf("UpdateRole = %v, want the claim's own refusal", err)
	}
	f.requireEntries(t, map[string]bool{"a": true, "b": false})
}

// The record write fails, the record still reads as it was, and the write
// commits afterwards: the role is found under the name it then carries.
func TestUpdateRole_SwapCommitsAfterItsReadBack(t *testing.T) {
	f := newRenameFixture(t, true)
	var late func() (bool, error)
	f.kv.swap = func(_ context.Context, op func() (bool, error)) (bool, error) {
		late = op
		return false, errInjectedWrite
	}
	requireReported(t, f.rename(f.svc, "b"))
	f.requireEntries(t, map[string]bool{"a": true, "b": true})
	requireNames(t, f.svc, f.role.ID, "a", "b")

	if swapped, err := late(); err != nil || !swapped {
		t.Fatalf("late swap = %t, %v, want it to commit", swapped, err)
	}
	requireNames(t, f.svc, f.role.ID, "b", "a")
}

// A record write that is proven not made gives the new name back.
func TestUpdateRole_RefusedSwapReleasesItsClaim(t *testing.T) {
	f := newRenameFixture(t, true)
	f.kv.swap = func(context.Context, func() (bool, error)) (bool, error) {
		return false, &kvstore.NotAppliedError{Err: errInjectedWrite}
	}
	err := f.rename(f.svc, "b")
	var reported *IndexCompensationError
	if !errors.Is(err, errInjectedWrite) || errors.As(err, &reported) {
		t.Errorf("UpdateRole = %v, want the write's own refusal", err)
	}
	f.requireEntries(t, map[string]bool{"a": true, "b": false})
	requireNames(t, f.svc, f.role.ID, "a", "b")
}

// A store offers the guarded batch and its engine refuses it.
func TestUpdateRole_EngineWithoutTheBatch(t *testing.T) {
	f := newRenameFixture(t, false)
	batches := 0
	f.kv.batch = func(context.Context, func() (bool, error)) (bool, error) {
		batches++
		return false, &kvstore.GuardedBatchUnsupportedError{Err: errInjectedWrite}
	}
	if err := f.rename(f.svc, "b"); err != nil {
		t.Errorf("UpdateRole: %v", err)
	}
	if batches != 1 {
		t.Errorf("%d batches, want 1", batches)
	}
	f.requireEntries(t, map[string]bool{"a": false, "b": true})
}

// The role's index entry is missing when the rename reads it, and a repair
// writes it before the rename commits.
func TestUpdateRole_OldNameRepairedMeanwhile(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T, noBatch bool) (*renameFixture, writeHook) {
		t.Helper()
		f := newRenameFixture(t, noBatch)
		if err := f.kv.Delete(ctx, nameIndexKey("acme", "a")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		repaired := false
		return f, func(_ context.Context, op func() (bool, error)) (bool, error) {
			if !repaired {
				repaired = true
				if err := asKV(t, f.other).RepairIndexes(ctx, f.role); err != nil {
					t.Errorf("RepairIndexes: %v", err)
				}
			}
			return op()
		}
	}

	t.Run("guarded batch", func(t *testing.T) {
		f, repairFirst := setup(t, false)
		f.kv.batch = repairFirst
		if err := f.rename(f.svc, "b"); err != nil {
			t.Fatalf("UpdateRole: %v", err)
		}
		f.requireEntries(t, map[string]bool{"a": false, "b": true})
	})

	// Without a batch the entry cannot be told from a live one: it stays and
	// is reported.
	t.Run("single-key writes", func(t *testing.T) {
		f, repairFirst := setup(t, true)
		f.kv.swap = repairFirst
		err := f.rename(f.svc, "b")
		var reported *IndexCompensationError
		if !errors.As(err, &reported) {
			t.Errorf("UpdateRole = %v, want *IndexCompensationError", err)
		}
		f.requireEntries(t, map[string]bool{"a": true, "b": true})
		requireNames(t, f.svc, f.role.ID, "b", "a")
	})
}

// A repair reads the role under the name a and is held there while the role is
// renamed to b. It leaves no entry of a, whose next owner can take the name.
func TestRepairIndexes_RenamedAfterItsRead(t *testing.T) {
	ctx := context.Background()
	unsupported := func(context.Context, func() (bool, error)) (bool, error) {
		return false, &kvstore.GuardedBatchUnsupportedError{Err: errInjectedWrite}
	}
	for name, tc := range map[string]struct {
		noBatch bool
		batch   writeHook
	}{
		"guarded batch":                       {},
		"single-key writes":                   {noBatch: true},
		"a batch that the engine has not got": {batch: unsupported},
	} {
		t.Run(name, func(t *testing.T) {
			f := newRenameFixture(t, tc.noBatch)
			f.kv.batch = tc.batch
			f.kv.read = func(key string) {
				if key != primaryKey(f.role.ID) {
					return
				}
				f.kv.read = nil
				if err := f.rename(f.other, "b"); err != nil {
					t.Errorf("rename during the repair: %v", err)
				}
			}
			var changed *StoreError
			if err := asKV(t, f.svc).RepairIndexes(ctx, f.role); !errors.As(err, &changed) {
				t.Errorf("RepairIndexes = %v, want a *StoreError: the record changed", err)
			}
			f.requireEntries(t, map[string]bool{"a": false, "b": true})
			requireNames(t, f.svc, f.role.ID, "b", "a")
			next := createTestRole(t, f.svc, "a", "acme")
			if got, err := f.svc.GetRoleByName(ctx, "acme", "a"); err != nil || got.ID != next.ID {
				t.Errorf("GetRoleByName(a) = %v, %v, want the role created under it", got, err)
			}
		})
	}
}

// A repair in one batch completes a tenant index whose name index is there.
func TestRepairIndexes_OnlyTheTenantIndexIsMissing(t *testing.T) {
	ctx := context.Background()
	for _, noBatch := range []bool{false, true} {
		f := newRenameFixture(t, noBatch)
		if err := f.kv.Delete(ctx, tenantIndexKey("acme", f.role.ID)); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if err := asKV(t, f.svc).RepairIndexes(ctx, f.role); err != nil {
			t.Errorf("noBatch=%t: RepairIndexes: %v", noBatch, err)
		}
		assertIndexed(t, ctx, f.svc, f.kv, f.role)
	}
}

// A missing entry of the old name that stays missing is no failure.
func TestUpdateRole_OldNameEntryMissing(t *testing.T) {
	for _, noBatch := range []bool{false, true} {
		f := newRenameFixture(t, noBatch)
		if err := f.kv.Delete(context.Background(), nameIndexKey("acme", "a")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if err := f.rename(f.svc, "b"); err != nil {
			t.Errorf("noBatch=%t: UpdateRole: %v", noBatch, err)
		}
		f.requireEntries(t, map[string]bool{"a": false, "b": true})
	}
}

// reuse creates a role with the id of the fixture's and the name a.
func (f *renameFixture) reuse() error {
	_, err := f.other.CreateRole(context.Background(), &CreateRoleRequest{
		ID: f.role.ID, Name: "a", TenantID: "acme", Permissions: []permission.Permission{permission.KVGet},
	})
	return err
}

// A delete reads the role under the name a, and a rename to b comes first. The
// delete then removes the renamed role, and both names are free.
func TestDeleteRole_RenamedAfterItsRead(t *testing.T) {
	for _, noBatch := range []bool{false, true} {
		f := newRenameFixture(t, noBatch, WithHolderRevoker(noHolders{}))
		f.kv.read = func(key string) {
			if key != primaryKey(f.role.ID) {
				return
			}
			f.kv.read = nil
			if err := f.rename(f.other, "b"); err != nil {
				t.Errorf("noBatch=%t: rename during the delete: %v", noBatch, err)
			}
		}
		if err := f.svc.DeleteRole(context.Background(), f.role.ID); err != nil {
			t.Errorf("noBatch=%t: DeleteRole: %v", noBatch, err)
		}
		f.requireEntries(t, map[string]bool{"a": false, "b": false})
	}
}

// A delete reads the role under the name a. A rename to b commits, the delete
// goes on, and a create asks for the id and the name a again, all before the
// rename removes the old entry. The entry still holds the name, so the create
// is refused. The entry is the rename's own and is removed, and the name is
// free.
func TestUpdateRole_IDAndOldNameUsedAgainBeforeTheCleanup(t *testing.T) {
	ctx := context.Background()
	f := newRenameFixture(t, true)
	deleting := &renameStore{memKVStore: f.kv.memKVStore, noBatch: true}
	deleter, err := NewStore(deleting, WithHolderRevoker(noHolders{}))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	hasRead, renamed, deleted := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	first := true
	deleting.read = func(key string) {
		if first && key == primaryKey(f.role.ID) {
			first = false
			close(hasRead)
			<-renamed
		}
	}
	go func() { deleted <- deleter.DeleteRole(ctx, f.role.ID) }()
	<-hasRead

	var createErr error
	f.kv.swap = func(_ context.Context, op func() (bool, error)) (bool, error) {
		swapped, err := op()
		close(renamed)
		if err := <-deleted; err != nil {
			t.Errorf("DeleteRole: %v", err)
		}
		createErr = f.reuse()
		return swapped, err
	}
	if err := f.rename(f.svc, "b"); err != nil {
		t.Errorf("UpdateRole: %v", err)
	}
	var exists *RoleNameExistsError
	if !errors.As(createErr, &exists) {
		t.Errorf("CreateRole = %v, want *RoleNameExistsError", createErr)
	}
	f.requireEntries(t, map[string]bool{"a": false, "b": false})
	if err := f.reuse(); err != nil {
		t.Errorf("CreateRole after the cleanup: %v", err)
	}
}

// The role is gone once its rename is written, and a create of the same id has
// claimed the old name and not written its record. The cleanup keeps that
// claim, and the created role is found under its name.
func TestUpdateRole_OldNameClaimedByACreateKeepsItsEntry(t *testing.T) {
	ctx := context.Background()
	f := newRenameFixture(t, true)
	creating := &renameStore{memKVStore: f.kv.memKVStore, noBatch: true}
	claimed, cleaned, created := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	creating.claim = func(_ context.Context, op func() (bool, error)) (bool, error) {
		stored, err := op()
		close(claimed)
		<-cleaned
		return stored, err
	}
	creator := &renameFixture{other: mustRoleStore(t, creating), role: f.role}

	f.kv.swap = func(_ context.Context, op func() (bool, error)) (bool, error) {
		swapped, err := op()
		for _, key := range []string{
			tenantIndexKey("acme", f.role.ID), nameIndexKey("acme", "a"), nameIndexKey("acme", "b"), primaryKey(f.role.ID),
		} {
			if err := f.kv.memKVStore.Delete(ctx, key); err != nil {
				t.Errorf("Delete(%q): %v", key, err)
			}
		}
		go func() { created <- creator.reuse() }()
		<-claimed
		return swapped, err
	}
	if err := f.rename(f.svc, "b"); err != nil {
		t.Errorf("UpdateRole: %v", err)
	}
	close(cleaned)
	if err := <-created; err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	f.requireEntries(t, map[string]bool{"a": true, "b": false})
	requireNames(t, f.svc, f.role.ID, "a", "b")
}

// The role is deleted and its id and old name are used again before the rename
// removes the old entry, up to the removal itself. The entry is then the new
// role's: it stays, and the new role is found under its name.
func TestUpdateRole_OldNameCarriedAgainKeepsItsEntry(t *testing.T) {
	ctx := context.Background()
	for _, atRemoval := range []bool{false, true} {
		f := newRenameFixture(t, true)
		reused := 0
		replace := func() {
			reused++
			for _, key := range []string{
				nameIndexKey("acme", "a"), nameIndexKey("acme", "b"), tenantIndexKey("acme", f.role.ID), primaryKey(f.role.ID),
			} {
				if err := f.kv.memKVStore.Delete(ctx, key); err != nil {
					t.Errorf("Delete %s: %v", key, err)
				}
			}
			if err := f.reuse(); err != nil {
				t.Errorf("CreateRole: %v", err)
			}
		}
		if atRemoval {
			f.kv.erase = func(key string) {
				if key == nameIndexKey("acme", "a") {
					replace()
				}
			}
		} else {
			f.kv.swap = func(_ context.Context, op func() (bool, error)) (bool, error) {
				swapped, err := op()
				replace()
				return swapped, err
			}
		}
		if err := f.rename(f.svc, "b"); err != nil {
			t.Errorf("atRemoval=%t: UpdateRole: %v", atRemoval, err)
		}
		if reused != 1 {
			t.Fatalf("atRemoval=%t: the id was used again %d times, want once", atRemoval, reused)
		}
		f.requireEntries(t, map[string]bool{"a": true, "b": false})
		requireNames(t, f.svc, f.role.ID, "a", "b")
	}
}

// revokerFunc is a HolderRevoker that runs a function.
type revokerFunc func() error

func (r revokerFunc) RevokeRole(context.Context, string, string) (int, error) { return 0, r() }

// While a delete strips the role from its holders, another delete finishes and
// a create takes the id and the name again. The first delete leaves that role.
func TestDeleteRole_IDUsedAgainDuringTheStrip(t *testing.T) {
	ctx := context.Background()
	for _, noBatch := range []bool{false, true} {
		var f *renameFixture
		f = newRenameFixture(t, noBatch, WithHolderRevoker(revokerFunc(func() error {
			other, err := NewStore(&renameStore{memKVStore: f.kv.memKVStore, noBatch: noBatch}, WithHolderRevoker(noHolders{}))
			if err != nil {
				return err
			}
			return errors.Join(other.DeleteRole(ctx, f.role.ID), f.reuse())
		})))
		if err := f.svc.DeleteRole(ctx, f.role.ID); !errors.Is(err, tenant.ErrConcurrentUpdate) {
			t.Errorf("noBatch=%t: DeleteRole = %v, want tenant.ErrConcurrentUpdate", noBatch, err)
		}
		f.requireEntries(t, map[string]bool{"a": true, "b": false})
		requireNames(t, f.svc, f.role.ID, "a", "b")
	}
}

// Every attempt runs under one deadline, and an update whose time is used up
// is not tried again.
func TestUpdateRole_OneDeadlineForAllAttempts(t *testing.T) {
	const window = 500 * time.Millisecond
	for _, noBatch := range []bool{false, true} {
		f := newRenameFixture(t, noBatch, WithReconcilePolling(time.Millisecond, window))
		var deadlines []time.Time
		lose := func(ctx context.Context, _ func() (bool, error)) (bool, error) {
			deadline, _ := ctx.Deadline()
			deadlines = append(deadlines, deadline)
			if len(deadlines) == 2 {
				select {
				case <-ctx.Done():
				case <-time.After(2 * window):
				}
			}
			return false, nil
		}
		f.kv.batch, f.kv.swap = lose, lose

		start := time.Now()
		err := f.rename(f.svc, "b")
		if !errors.Is(err, tenant.ErrConcurrentUpdate) {
			t.Errorf("noBatch=%t: UpdateRole = %v, want tenant.ErrConcurrentUpdate", noBatch, err)
		}
		if len(deadlines) != 2 {
			t.Fatalf("noBatch=%t: %d attempts, want 2: the second used the time up", noBatch, len(deadlines))
		}
		if deadlines[0].IsZero() || !deadlines[0].Equal(deadlines[1]) || deadlines[0].After(start.Add(2*window)) {
			t.Errorf("noBatch=%t: deadlines %v, want one, %v after %v", noBatch, deadlines, window, start)
		}
		f.requireEntries(t, map[string]bool{"a": true, "b": false})
	}
}

// A name that is not valid UTF-8 is refused before anything is written: the
// index would keep its bytes and the record would not.
func TestRoleName_MustBeUTF8(t *testing.T) {
	ctx := context.Background()
	const name = "ops\xff"
	kv := &writeFaultStore{memKVStore: newMemKVStore()}
	svc := mustRoleStore(t, kv)
	r := createTestRole(t, svc, "a", "acme")
	before := kv.writes

	_, createErr := svc.CreateRole(ctx, &CreateRoleRequest{Name: name, TenantID: "acme"})
	_, updateErr := svc.UpdateRole(ctx, &UpdateRoleRequest{ID: r.ID, Name: name})
	for op, err := range map[string]error{"create": createErr, "update": updateErr} {
		var invalid *ValidationError
		if !errors.As(err, &invalid) || invalid.Field != "name" {
			t.Errorf("%s = %v, want a *ValidationError of the name", op, err)
		}
	}
	if kv.writes != before {
		t.Errorf("the refused requests made %d write(s)", kv.writes-before)
	}
	requireNames(t, svc, r.ID, "a", name)
}

// auditSink is an audit logger that only takes events.
type auditSink struct {
	audit.AuditLogger
	emit func(ctx context.Context, ev audit.AuditEvent) error
}

func (s auditSink) Emit(ctx context.Context, ev audit.AuditEvent) error { return s.emit(ctx, ev) }

// The audit sink of a rename hangs: it has its own time limit, and the index
// is finished before it is called.
func TestUpdateRole_HangingAuditSink(t *testing.T) {
	for _, noBatch := range []bool{false, true} {
		var f *renameFixture
		updates := 0
		sink := auditSink{emit: func(ctx context.Context, ev audit.AuditEvent) error {
			if ev.Action != "update" {
				return nil
			}
			updates++
			f.requireEntries(t, map[string]bool{"a": false, "b": true})
			if _, ok := ctx.Deadline(); !ok {
				t.Errorf("noBatch=%t: the audit call has no deadline", noBatch)
				return nil
			}
			<-ctx.Done()
			return ctx.Err()
		}}
		f = newRenameFixture(t, noBatch, WithAuditLogger(sink),
			WithReconcilePolling(time.Millisecond, 50*time.Millisecond))
		if err := f.rename(f.svc, "b"); err != nil {
			t.Errorf("noBatch=%t: UpdateRole: %v", noBatch, err)
		}
		if updates != 1 {
			t.Errorf("noBatch=%t: %d audit records, want 1", noBatch, updates)
		}
	}
}

// A committed rename is audited when its old entry could not be removed.
func TestUpdateRole_AuditsARenameWithAnEntryLeft(t *testing.T) {
	updates := 0
	f := newRenameFixture(t, true, WithAuditLogger(auditSink{emit: func(_ context.Context, ev audit.AuditEvent) error {
		if ev.Action == "update" {
			updates++
		}
		return nil
	}}))
	f.kv.remove = func(context.Context, func() (bool, error)) (bool, error) { return false, errInjectedWrite }
	requireReported(t, f.rename(f.svc, "b"))
	if updates != 1 {
		t.Errorf("%d audit records, want 1", updates)
	}
	requireNames(t, f.svc, f.role.ID, "b", "a")
}

// An update commits, loses its answer, and another writer changes the same
// field before the record is read back. The request is not applied again.
func TestUpdateRole_LostAnswerDoesNotUndoALaterEdit(t *testing.T) {
	for _, noBatch := range []bool{false, true} {
		for _, name := range []string{"b", ""} {
			f := newRenameFixture(t, noBatch)
			writes := 0
			overtaken := func(_ context.Context, op func() (bool, error)) (bool, error) {
				writes++
				if applied, err := op(); err != nil || !applied {
					t.Errorf("write %d = %t, %v, want it to commit", writes, applied, err)
				}
				if writes > 1 {
					return true, nil
				}
				f.permit(t, permission.KVPut)
				return false, errInjectedWrite
			}
			f.kv.batch, f.kv.swap = overtaken, overtaken

			_, err := f.svc.UpdateRole(context.Background(), &UpdateRoleRequest{
				ID: f.role.ID, Name: name, Permissions: []permission.Permission{permission.KVGet},
			})
			if !errors.Is(err, errInjectedWrite) {
				t.Errorf("noBatch=%t name=%q: UpdateRole = %v, want the open outcome", noBatch, name, err)
			}
			if writes != 1 {
				t.Errorf("noBatch=%t name=%q: %d record writes, want 1", noBatch, name, writes)
			}
			got := mustGet(t, f.svc, f.role.ID)
			if len(got.Permissions) != 1 || got.Permissions[0] != permission.KVPut {
				t.Errorf("noBatch=%t name=%q: permissions = %v, want the later edit kept", noBatch, name, got.Permissions)
			}
			if name != "" {
				requireNames(t, f.svc, f.role.ID, "b", "a")
			}
		}
	}
}

// A rename to b commits and loses its answer. The role is then renamed to c
// and back to b before the update reads the record back: b's entry is live.
func TestUpdateRole_NameTakenAgainKeepsItsEntry(t *testing.T) {
	f := newRenameFixture(t, true)
	f.kv.swap = func(_ context.Context, op func() (bool, error)) (bool, error) {
		f.kv.swap = nil
		if swapped, err := op(); err != nil || !swapped {
			t.Errorf("swap = %t, %v, want it to commit", swapped, err)
		}
		for _, name := range []string{"c", "b"} {
			if err := f.rename(f.other, name); err != nil {
				t.Errorf("rename to %s: %v", name, err)
			}
		}
		return false, errInjectedWrite
	}
	requireReported(t, f.rename(f.svc, "b"))
	f.requireEntries(t, map[string]bool{"b": true})
	requireNames(t, f.svc, f.role.ID, "b", "c")
}

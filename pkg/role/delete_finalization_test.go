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
	"fmt"
	"maps"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// beforeRemoval runs fn once, before the delete's first removal of key or
// before the batch that removes the role.
func (f *renameFixture) beforeRemoval(key string, fn func()) {
	done := false
	once := func() {
		if !done {
			done = true
			fn()
		}
	}
	f.kv.erase = func(k string) {
		if k == key {
			once()
		}
	}
	f.kv.batch = func(_ context.Context, op func() (bool, error)) (bool, error) {
		once()
		return op()
	}
}

// set stores value under key, past every hook.
func (f *renameFixture) set(t *testing.T, key, value string) {
	t.Helper()
	if err := f.kv.memKVStore.Put(context.Background(), key, []byte(value)); err != nil {
		t.Errorf("Put(%q): %v", key, err)
	}
}

// requireValue asserts what the store holds under key, for an index entry the
// role id it points to.
func (f *renameFixture) requireValue(t *testing.T, key, want string) {
	t.Helper()
	if v, err := f.kv.memKVStore.Get(context.Background(), key); err != nil || entryRoleID(v) != want {
		t.Errorf("Get(%q) = %q, %v, want %q", key, v, err, want)
	}
}

// Another delete of the same mark finishes and a create takes the id and the
// name again, after this delete has read the entries and the marked record.
// Whichever removal comes next, the new role stays whole.
func TestDeleteRole_IDUsedAgainBeforeTheRemoval(t *testing.T) {
	ctx := context.Background()
	refuse := func(context.Context, func() (bool, error)) (bool, error) {
		return false, &kvstore.GuardedBatchUnsupportedError{Err: errInjectedWrite}
	}
	for name, tc := range map[string]struct {
		noBatch bool
		refuse  bool
	}{
		"guarded batch":            {},
		"single-key writes":        {noBatch: true},
		"engine refuses the batch": {refuse: true},
	} {
		for i, step := range []string{"tenant entry", "name entry", "record"} {
			t.Run(name+"/"+step, func(t *testing.T) {
				f := newRenameFixture(t, tc.noBatch, WithHolderRevoker(noHolders{}))
				reused := 0
				f.beforeRemoval([]string{
					tenantIndexKey("acme", f.role.ID), nameIndexKey("acme", "a"), primaryKey(f.role.ID),
				}[i], func() {
					reused++
					if err := errors.Join(f.deleter(t).DeleteRole(ctx, f.role.ID), f.reuse()); err != nil {
						t.Errorf("delete and create: %v", err)
					}
				})
				if tc.refuse {
					f.kv.batch = refuse
				}
				if err := f.svc.DeleteRole(ctx, f.role.ID); !errors.Is(err, tenant.ErrConcurrentUpdate) {
					t.Errorf("DeleteRole = %v, want tenant.ErrConcurrentUpdate", err)
				}
				if reused != 1 {
					t.Fatalf("the id was used again %d times, want once", reused)
				}
				requireNames(t, f.svc, f.role.ID, "a", "b")
				f.requireValue(t, tenantIndexKey("acme", f.role.ID), f.role.ID)
				list, err := f.svc.ListRoles(ctx, &ListRolesRequest{TenantID: "acme"})
				if err != nil || len(list.Roles) != 1 || list.Roles[0].ID != f.role.ID || list.Roles[0].Deleting {
					t.Errorf("ListRoles = %+v, %v, want the new role", list, err)
				}
			})
		}
	}
}

// Another delete of the same mark finishes just before this one removes the
// role. Both succeed.
func TestDeleteRole_DeletedBeforeTheRemoval(t *testing.T) {
	ctx := context.Background()
	for _, noBatch := range []bool{false, true} {
		f := newRenameFixture(t, noBatch, WithHolderRevoker(noHolders{}))
		f.beforeRemoval(primaryKey(f.role.ID), func() {
			if err := f.deleter(t).DeleteRole(ctx, f.role.ID); err != nil {
				t.Errorf("noBatch=%t: concurrent delete: %v", noBatch, err)
			}
		})
		if err := f.svc.DeleteRole(ctx, f.role.ID); err != nil {
			t.Errorf("noBatch=%t: DeleteRole: %v", noBatch, err)
		}
		f.requireGone(t)
	}
}

// An index entry changes after the delete has read it. The entry of the name
// then belongs to another role and stays.
func TestDeleteRole_NameEntryChangedAfterItsRead(t *testing.T) {
	nameKey := nameIndexKey("acme", "a")
	for _, noBatch := range []bool{false, true} {
		f := newRenameFixture(t, noBatch, WithHolderRevoker(noHolders{}))
		f.beforeRemoval(nameKey, func() { f.set(t, nameKey, "another") })
		if err := f.svc.DeleteRole(context.Background(), f.role.ID); err != nil {
			t.Errorf("noBatch=%t: DeleteRole: %v", noBatch, err)
		}
		f.requireValue(t, nameKey, "another")
		f.requireValue(t, tenantIndexKey("acme", f.role.ID), "")
		f.requireValue(t, primaryKey(f.role.ID), "")
	}
}

// The name entry already belongs to another role when the delete reads it.
func TestDeleteRole_NameEntryOfAnotherRole(t *testing.T) {
	nameKey := nameIndexKey("acme", "a")
	for _, noBatch := range []bool{false, true} {
		f := newRenameFixture(t, noBatch, WithHolderRevoker(noHolders{}))
		f.set(t, nameKey, "another")
		if err := f.svc.DeleteRole(context.Background(), f.role.ID); err != nil {
			t.Errorf("noBatch=%t: DeleteRole: %v", noBatch, err)
		}
		f.requireValue(t, nameKey, "another")
		f.requireValue(t, tenantIndexKey("acme", f.role.ID), "")
		f.requireValue(t, primaryKey(f.role.ID), "")
	}
}

// A store offers the guarded batch and its engine refuses it: the delete
// removes the keys one by one.
func TestDeleteRole_EngineWithoutTheBatch(t *testing.T) {
	f := newRenameFixture(t, false, WithHolderRevoker(noHolders{}))
	f.kv.batch = func(context.Context, func() (bool, error)) (bool, error) {
		return false, &kvstore.GuardedBatchUnsupportedError{Err: errInjectedWrite}
	}
	if err := f.svc.DeleteRole(context.Background(), f.role.ID); err != nil {
		t.Errorf("DeleteRole: %v", err)
	}
	f.requireGone(t)
}

// A store that has no conditional write, or whose only one is a batch its
// engine refuses, deletes no role: nothing there keeps a removal from taking
// what another request has just written. Nothing changes.
func TestDeleteRole_StoreWithoutConditionalWrites(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		store func(*renameStore) kvstore.KVStore
		want  error
	}{
		"no conditional write": {
			store: func(kv *renameStore) kvstore.KVStore { return nonAtomicKVStore{KVStore: kv} },
			want:  ErrStoreNotAtomic,
		},
		"engine refuses the only one": {
			store: func(kv *renameStore) kvstore.KVStore { return &batchOnlyStore{KVStore: kv, batch: kv} },
			want:  kvstore.ErrAtomicWriteUnsupported,
		},
	} {
		for _, marked := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/marked=%t", name, marked), func(t *testing.T) {
				f := newRenameFixture(t, false)
				if marked {
					f.mark(t)
				}
				before := f.records(t)
				f.kv.batch = func(context.Context, func() (bool, error)) (bool, error) {
					return false, &kvstore.GuardedBatchUnsupportedError{Err: errInjectedWrite}
				}
				svc, err := NewStore(tc.store(f.kv), WithHolderRevoker(noHolders{}))
				if err != nil {
					t.Fatalf("NewStore: %v", err)
				}
				want := tc.want
				if marked {
					want = ErrStoreNotAtomic
				}
				if err := svc.DeleteRole(ctx, f.role.ID); !errors.Is(err, want) {
					t.Errorf("DeleteRole = %v, want %v", err, want)
				}
				if after := f.records(t); !maps.Equal(after, before) {
					t.Errorf("the refused delete changed the store: %q, want %q", after, before)
				}
			})
		}
	}
}

// records is what the store holds under the keys of the fixture's role.
func (f *renameFixture) records(t *testing.T) map[string]string {
	t.Helper()
	held := map[string]string{}
	for _, key := range []string{primaryKey(f.role.ID), nameIndexKey("acme", "a"), tenantIndexKey("acme", f.role.ID)} {
		v, err := f.kv.memKVStore.Get(context.Background(), key)
		if err != nil {
			t.Fatalf("Get(%q): %v", key, err)
		}
		held[key] = string(v)
	}
	return held
}

// What the batch of a metered delete answers decides whether the role is gone
// and its slot is free.
func TestRoleQuota_DeleteInOneBatch(t *testing.T) {
	lost := func(_ context.Context, op func() (bool, error)) (bool, error) {
		if applied, err := op(); err != nil || !applied {
			return false, errors.Join(errors.New("the batch did not commit"), err)
		}
		return false, errInjectedWrite
	}
	for name, tc := range map[string]struct {
		batch writeHook
		want  error
	}{
		"applied":         {},
		"answer lost":     {batch: lost},
		"outcome unknown": {batch: func(context.Context, func() (bool, error)) (bool, error) { return false, errInjectedWrite }, want: errInjectedWrite},
		"proven not applied": {batch: func(context.Context, func() (bool, error)) (bool, error) {
			return false, &kvstore.NotAppliedError{Err: errInjectedWrite}
		}, want: errInjectedWrite},
		"always refused": {batch: func(context.Context, func() (bool, error)) (bool, error) { return false, nil }, want: tenant.ErrConcurrentUpdate},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			q := newMemQuota(1)
			f := newRenameFixture(t, false, WithHolderRevoker(noHolders{}), WithQuota(q))
			f.kv.batch = tc.batch
			err := f.svc.DeleteRole(ctx, f.role.ID)
			if !errors.Is(err, tc.want) {
				t.Errorf("DeleteRole = %v, want %v", err, tc.want)
			}
			if tc.want != nil {
				q.requireCount(t, "acme", 1, 0)
				requireNames(t, f.svc, f.role.ID, "a", "b")
				f.kv.batch = nil
				if err := f.svc.DeleteRole(ctx, f.role.ID); err != nil {
					t.Errorf("DeleteRole again: %v", err)
				}
			}
			q.requireCount(t, "acme", 0, 1)
			f.requireGone(t)
		})
	}
}

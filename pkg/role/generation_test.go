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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestEntryRoleID(t *testing.T) {
	const generation = "0b6c1f0e-6f43-4a3e-9f0a-3f3f0f1f2f3f"
	for entry, want := range map[string]string{
		"":                            "",
		"ops":                         "ops",
		generation:                    generation,
		"ops\x00" + generation:        "ops",
		"a\x00b\x00" + generation:     "a\x00b",
		"ops\x00" + generation[1:]:    "ops\x00" + generation[1:],
		"ops\x00" + generation + "0":  "ops\x00" + generation + "0",
		"ops\x00z" + generation[1:]:   "ops\x00z" + generation[1:],
		"ops\x00{" + generation + "}": "ops\x00{" + generation + "}",
	} {
		if got := entryRoleID([]byte(entry)); got != want {
			t.Errorf("entryRoleID(%q) = %q, want %q", entry, got, want)
		}
	}
	first, second := newIndexEntry("ops"), newIndexEntry("ops")
	if bytes.Equal(first, second) || entryRoleID(first) != "ops" || entryRoleID(second) != "ops" {
		t.Errorf("newIndexEntry = %q and %q, want two entries of ops that differ", first, second)
	}
}

// An id that reads as another role's index entry is refused.
func TestCreateRole_IDThatReadsAsAnIndexEntry(t *testing.T) {
	_, err := mustRoleStore(t, newMemKVStore()).CreateRole(context.Background(), &CreateRoleRequest{
		ID: string(newIndexEntry("ops")), Name: "viewer", TenantID: "acme",
	})
	var invalid *ValidationError
	if !errors.As(err, &invalid) || invalid.Field != "id" {
		t.Errorf("CreateRole = %v, want *ValidationError of the id", err)
	}
}

// A role keeps its generation through every rewrite of its record, a role
// created later with its id has another one, and no answer carries it.
func TestRole_Generation(t *testing.T) {
	ctx := context.Background()
	for _, noBatch := range []bool{false, true} {
		f := newRenameFixture(t, noBatch, WithHolderRevoker(noHolders{}))
		first := f.role.generation
		if err := f.rename(f.svc, "b"); err != nil {
			t.Fatalf("noBatch=%t: rename: %v", noBatch, err)
		}
		got, err := f.svc.GetRole(ctx, f.role.ID)
		if err != nil || first == "" || got.generation != first {
			t.Fatalf("noBatch=%t: GetRole = %+v, %v, want the generation %q", noBatch, got, err, first)
		}
		answer, err := json.Marshal(got)
		if err != nil || bytes.Contains(answer, []byte(first)) {
			t.Errorf("noBatch=%t: the role's JSON = %s, %v, want no generation", noBatch, answer, err)
		}
		if err := errors.Join(f.svc.DeleteRole(ctx, f.role.ID), f.reuse()); err != nil {
			t.Fatalf("noBatch=%t: delete and create: %v", noBatch, err)
		}
		if got, err = f.svc.GetRole(ctx, f.role.ID); err != nil || got.generation == "" || got.generation == first {
			t.Errorf("noBatch=%t: GetRole = %+v, %v, want another generation than %q", noBatch, got, err, first)
		}
	}
}

// earlierVersion rewrites the fixture's role as a version without generations
// stored it.
func (f *renameFixture) earlierVersion(t *testing.T) {
	t.Helper()
	data, err := json.Marshal(f.role)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	f.set(t, primaryKey(f.role.ID), string(data))
	f.set(t, nameIndexKey("acme", "a"), f.role.ID)
	f.set(t, tenantIndexKey("acme", f.role.ID), f.role.ID)
}

// A role stored by an earlier version is renamed, listed and deleted, and a
// stalled delete of it leaves the role that has taken its id.
func TestRole_StoredWithoutGenerations(t *testing.T) {
	ctx := context.Background()
	for _, noBatch := range []bool{false, true} {
		f := newRenameFixture(t, noBatch, WithHolderRevoker(noHolders{}))
		f.earlierVersion(t)
		requireNames(t, f.svc, f.role.ID, "a", "b")
		if err := f.rename(f.svc, "b"); err != nil {
			t.Errorf("noBatch=%t: rename: %v", noBatch, err)
		}
		f.requireEntries(t, map[string]bool{"a": false, "b": true})
		if list, err := f.svc.ListRoles(ctx, &ListRolesRequest{TenantID: "acme"}); err != nil || list.Total != 1 {
			t.Errorf("noBatch=%t: ListRoles = %+v, %v, want the role", noBatch, list, err)
		}
		if err := f.svc.DeleteRole(ctx, f.role.ID); err != nil {
			t.Errorf("noBatch=%t: DeleteRole: %v", noBatch, err)
		}
		f.requireEntries(t, map[string]bool{"b": false})
		f.requireGone(t)

		g := newRenameFixture(t, noBatch, WithHolderRevoker(noHolders{}))
		g.earlierVersion(t)
		g.beforeRemoval(tenantIndexKey("acme", g.role.ID), func() {
			if err := errors.Join(g.deleter(t).DeleteRole(ctx, g.role.ID), g.reuse()); err != nil {
				t.Errorf("noBatch=%t: delete and create: %v", noBatch, err)
			}
		})
		if err := g.svc.DeleteRole(ctx, g.role.ID); !errors.Is(err, tenant.ErrConcurrentUpdate) {
			t.Errorf("noBatch=%t: DeleteRole = %v, want tenant.ErrConcurrentUpdate", noBatch, err)
		}
		requireNames(t, g.svc, g.role.ID, "a", "b")
		g.requireValue(t, tenantIndexKey("acme", g.role.ID), g.role.ID)
	}
}

// The role is deleted and its id and name are used again while a repair of the
// old role is between its read and its first write. The repair is refused and
// writes nothing over the new role.
func TestRepairIndexes_IDUsedAgainAfterItsRead(t *testing.T) {
	ctx := context.Background()
	f := newRenameFixture(t, true)
	f.dropEntries(t)
	var before map[string]string
	f.kv.claim = func(_ context.Context, op func() (bool, error)) (bool, error) {
		f.kv.claim = nil
		if err := errors.Join(f.deleter(t).DeleteRole(ctx, f.role.ID), f.reuse()); err != nil {
			t.Errorf("delete and create: %v", err)
		}
		before = f.records(t)
		return op()
	}
	var failed *StoreError
	if err := asKV(t, f.svc).RepairIndexes(ctx, f.role); !errors.As(err, &failed) {
		t.Errorf("RepairIndexes = %v, want *StoreError", err)
	}
	for key, want := range before {
		if got := f.records(t)[key]; got != want {
			t.Errorf("Get(%q) = %q, want %q", key, got, want)
		}
	}
	requireNames(t, f.svc, f.role.ID, "a", "b")
}

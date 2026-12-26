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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// swapHookKVStore is a memKVStore whose CompareAndSwap a test can act before,
// or answer for.
type swapHookKVStore struct {
	*memKVStore
	// onSwap, when set, runs instead of the swap. swap performs it.
	onSwap func(swap func() (bool, error)) (bool, error)
	// afterGet, when set, runs after every Get has read its answer.
	afterGet func(key string)
	// getErr, when set, fails every Get.
	getErr error
	// deleteErr, when set, fails every CompareAndDelete.
	deleteErr error
	writes    atomic.Int64
}

func (h *swapHookKVStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	h.writes.Add(1)
	swap := func() (bool, error) { return h.memKVStore.CompareAndSwap(ctx, key, expected, next) }
	if h.onSwap != nil {
		return h.onSwap(swap)
	}
	return swap()
}

func (h *swapHookKVStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	h.writes.Add(1)
	if h.deleteErr != nil {
		return false, h.deleteErr
	}
	return h.memKVStore.CompareAndDelete(ctx, key, expected)
}

func (h *swapHookKVStore) Get(ctx context.Context, key string) ([]byte, error) {
	if h.getErr != nil {
		return nil, h.getErr
	}
	v, err := h.memKVStore.Get(ctx, key)
	if h.afterGet != nil {
		h.afterGet(key)
	}
	return v, err
}

func (h *swapHookKVStore) Put(ctx context.Context, key string, value []byte) error {
	h.writes.Add(1)
	return h.memKVStore.Put(ctx, key, value)
}

func (h *swapHookKVStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	h.writes.Add(1)
	return h.memKVStore.PutIfAbsent(ctx, key, value)
}

func newSwapHookStore(t *testing.T) (*swapHookKVStore, RoleServicer) {
	t.Helper()
	kv := &swapHookKVStore{memKVStore: newMemKVStore()}
	svc, err := NewStore(kv)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return kv, svc
}

// describedRequest creates a custom role with all four fields set.
func describedRequest(name string) *CreateRoleRequest {
	return &CreateRoleRequest{
		Name:        name,
		TenantID:    "acme",
		Permissions: []permission.Permission{permission.KVGet},
		Attributes:  map[string]string{"Cost Center": "42"},
		DisplayName: "Éditeur",
		Description: "edits things",
		Metadata:    map[string]string{"team.name": "platform"},
	}
}

func mustCreate(t *testing.T, svc RoleServicer, req *CreateRoleRequest) *Role {
	t.Helper()
	r, err := svc.CreateRole(context.Background(), req)
	if err != nil {
		t.Fatalf("CreateRole(%s): %v", req.Name, err)
	}
	return r
}

func mustGet(t *testing.T, svc RoleServicer, id string) *Role {
	t.Helper()
	r, err := svc.GetRole(context.Background(), id)
	if err != nil {
		t.Fatalf("GetRole: %v", err)
	}
	return r
}

func assertFields(t *testing.T, got *Role, attributes map[string]string, displayName, description string, metadata map[string]string) {
	t.Helper()
	if !maps.Equal(got.Attributes, attributes) {
		t.Errorf("Attributes = %v, want %v", got.Attributes, attributes)
	}
	if got.DisplayName != displayName {
		t.Errorf("DisplayName = %q, want %q", got.DisplayName, displayName)
	}
	if got.Description != description {
		t.Errorf("Description = %q, want %q", got.Description, description)
	}
	if !maps.Equal(got.Metadata, metadata) {
		t.Errorf("Metadata = %v, want %v", got.Metadata, metadata)
	}
}

func TestRoleFields_CreateReadBack(t *testing.T) {
	svc := newTestStore(t)
	ctx := context.Background()
	req := describedRequest("editor")
	created := mustCreate(t, svc, req)

	// The record is a copy: the caller's maps are the caller's.
	req.Attributes["Cost Center"] = "changed"
	req.Metadata["team.name"] = "changed"

	byName, err := svc.GetRoleByName(ctx, "acme", "editor")
	if err != nil {
		t.Fatalf("GetRoleByName: %v", err)
	}
	listed, err := svc.ListRoles(ctx, &ListRolesRequest{TenantID: "acme"})
	if err != nil {
		t.Fatalf("ListRoles: %v", err)
	}
	if len(listed.Roles) != 1 {
		t.Fatalf("ListRoles returned %d roles, want 1", len(listed.Roles))
	}
	for _, r := range []*Role{created, mustGet(t, svc, created.ID), byName, listed.Roles[0]} {
		assertFields(t, r, map[string]string{"Cost Center": "42"}, "Éditeur", "edits things",
			map[string]string{"team.name": "platform"})
	}
}

func TestRoleFields_UpdateThreeWay(t *testing.T) {
	str := func(s string) *string { return &s }
	base := describedRequest("editor")
	for _, tc := range []struct {
		name string
		req  UpdateRoleRequest
		want func(r *Role)
	}{
		{"nothing named", UpdateRoleRequest{}, func(*Role) {}},
		{"attributes replaced whole", UpdateRoleRequest{Attributes: map[string]string{"b": "2"}},
			func(r *Role) { r.Attributes = map[string]string{"b": "2"} }},
		{"attributes cleared", UpdateRoleRequest{Attributes: map[string]string{}},
			func(r *Role) { r.Attributes = nil }},
		{"display name replaced", UpdateRoleRequest{DisplayName: str("New")},
			func(r *Role) { r.DisplayName = "New" }},
		{"display name cleared", UpdateRoleRequest{DisplayName: str("")},
			func(r *Role) { r.DisplayName = "" }},
		{"description replaced", UpdateRoleRequest{Description: str("new")},
			func(r *Role) { r.Description = "new" }},
		{"description cleared", UpdateRoleRequest{Description: str("")},
			func(r *Role) { r.Description = "" }},
		{"metadata replaced whole", UpdateRoleRequest{Metadata: map[string]string{"b": "2"}},
			func(r *Role) { r.Metadata = map[string]string{"b": "2"} }},
		{"metadata cleared", UpdateRoleRequest{Metadata: map[string]string{}},
			func(r *Role) { r.Metadata = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv, svc := newSwapHookStore(t)
			created := mustCreate(t, svc, describedRequest("editor"))
			want := &Role{
				Attributes: base.Attributes, DisplayName: base.DisplayName,
				Description: base.Description, Metadata: base.Metadata,
			}
			tc.want(want)

			req := tc.req
			req.ID = created.ID
			updated, err := svc.UpdateRole(context.Background(), &req)
			if err != nil {
				t.Fatalf("UpdateRole: %v", err)
			}
			for _, r := range []*Role{updated, mustGet(t, svc, created.ID)} {
				assertFields(t, r, want.Attributes, want.DisplayName, want.Description, want.Metadata)
				if r.Name != "editor" || len(r.Permissions) != 1 {
					t.Errorf("name %q and %d permissions changed with the fields", r.Name, len(r.Permissions))
				}
			}

			// A cleared field leaves the stored record, as one never set.
			raw, err := kv.Get(context.Background(), primaryKey(created.ID))
			if err != nil {
				t.Fatalf("raw Get: %v", err)
			}
			for key, empty := range map[string]bool{
				"attributes":  len(want.Attributes) == 0,
				"displayName": want.DisplayName == "",
				"description": want.Description == "",
				"metadata":    len(want.Metadata) == 0,
			} {
				if stored := bytes.Contains(raw, []byte(`"`+key+`"`)); stored == empty {
					t.Errorf("record carries %q = %t with the field empty = %t", key, stored, empty)
				}
			}
		})
	}
}

// A record written before the fields existed reads with all four empty, and
// takes an update.
func TestRoleFields_OldRecordReadsEmpty(t *testing.T) {
	kv, svc := newSwapHookStore(t)
	const id = "0190a1b2-0000-7000-8000-000000000001"
	old := `{"id":"` + id + `","name":"legacy","tenantID":"acme","permissions":["kv:get"],` +
		`"system":false,"createdAt":"2026-01-02T03:04:05Z","updatedAt":"2026-01-02T03:04:05Z"}`
	if err := kv.Put(context.Background(), primaryKey(id), []byte(old)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	got := mustGet(t, svc, id)
	if got.Name != "legacy" {
		t.Fatalf("Name = %q, want the stored record", got.Name)
	}
	assertFields(t, got, nil, "", "", nil)

	text := "now described"
	if _, err := svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: id, Description: &text}); err != nil {
		t.Fatalf("UpdateRole: %v", err)
	}
	assertFields(t, mustGet(t, svc, id), nil, "", text, nil)
}

func TestRoleFields_LimitsRefuseBeforeAnyWrite(t *testing.T) {
	long := func(n int) string { return strings.Repeat("a", n) }
	entries := func(n int) map[string]string {
		m := make(map[string]string, n)
		for i := range n {
			m[fmt.Sprintf("k%d", i)] = "v"
		}
		return m
	}
	one := func(k, v string) map[string]string { return map[string]string{k: v} }

	type fields struct {
		attributes  map[string]string
		displayName *string
		description *string
		metadata    map[string]string
	}
	text := func(s string) *string { return &s }
	for _, tc := range []struct {
		name string
		f    fields
		ok   bool
	}{
		{"display name at the bound", fields{displayName: text(long(256))}, true},
		{"display name over", fields{displayName: text(long(257))}, false},
		{"display name bytes, not runes", fields{displayName: text(strings.Repeat("é", 129))}, false},
		{"display name not UTF-8", fields{displayName: text("\xff")}, false},
		{"description at the bound", fields{description: text(long(1024))}, true},
		{"description over", fields{description: text(long(1025))}, false},
		{"description not UTF-8", fields{description: text("\xff")}, false},
		{"metadata at the bounds", fields{metadata: one(long(63), long(256))}, true},
		{"metadata 64 entries", fields{metadata: entries(64)}, true},
		{"metadata 65 entries", fields{metadata: entries(65)}, false},
		{"metadata key over", fields{metadata: one(long(64), "v")}, false},
		{"metadata key empty", fields{metadata: one("", "v")}, false},
		{"metadata key upper case", fields{metadata: one("Team", "v")}, false},
		{"metadata key inner punctuation", fields{metadata: one("a.b_c-d", "v")}, true},
		{"metadata key leading dot", fields{metadata: one(".a", "v")}, false},
		{"metadata key trailing dash", fields{metadata: one("a-", "v")}, false},
		{"metadata value over", fields{metadata: one("k", long(257))}, false},
		{"metadata value not UTF-8", fields{metadata: one("k", "\xff")}, false},
		{"attributes at the bounds", fields{attributes: one(long(63), long(256))}, true},
		{"attributes any UTF-8 key", fields{attributes: one("-Équipe /", "v")}, true},
		{"attributes 65 entries", fields{attributes: entries(65)}, false},
		{"attributes key over", fields{attributes: one(long(64), "v")}, false},
		{"attributes key empty", fields{attributes: one("", "v")}, false},
		{"attributes key not UTF-8", fields{attributes: one("\xff", "v")}, false},
		{"attributes value over", fields{attributes: one("k", long(257))}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			kv, svc := newSwapHookStore(t)
			existing := mustCreate(t, svc, describedRequest("existing"))
			before := kv.writes.Load()

			create := &CreateRoleRequest{Name: "fresh", TenantID: "acme", Attributes: tc.f.attributes, Metadata: tc.f.metadata}
			if tc.f.displayName != nil {
				create.DisplayName = *tc.f.displayName
			}
			if tc.f.description != nil {
				create.Description = *tc.f.description
			}
			// The update also renames: a refusal must come before the claim.
			update := &UpdateRoleRequest{
				ID: existing.ID, Name: "renamed",
				Attributes: tc.f.attributes, DisplayName: tc.f.displayName,
				Description: tc.f.description, Metadata: tc.f.metadata,
			}
			_, createErr := svc.CreateRole(ctx, create)
			_, updateErr := svc.UpdateRole(ctx, update)
			if tc.ok {
				if createErr != nil || updateErr != nil {
					t.Fatalf("create = %v, update = %v; want both accepted", createErr, updateErr)
				}
				return
			}
			for op, err := range map[string]error{"create": createErr, "update": updateErr} {
				var ve *ValidationError
				if !errors.As(err, &ve) {
					t.Errorf("%s = %v, want a *ValidationError", op, err)
				}
			}
			if n := kv.writes.Load() - before; n != 0 {
				t.Errorf("a refused request made %d writes, want 0", n)
			}
		})
	}
}

// An invalid permission is refused before the name index is touched too.
func TestUpdateRole_InvalidPermissionLeavesTheNameAlone(t *testing.T) {
	kv, svc := newSwapHookStore(t)
	r := mustCreate(t, svc, describedRequest("editor"))
	before := kv.writes.Load()
	_, err := svc.UpdateRole(context.Background(), &UpdateRoleRequest{
		ID: r.ID, Name: "renamed", Permissions: []permission.Permission{"no:such-permission"},
	})
	if err == nil {
		t.Fatal("UpdateRole accepted an unknown permission")
	}
	if n := kv.writes.Load() - before; n != 0 {
		t.Errorf("the refused update made %d writes, want 0", n)
	}
	if _, err := svc.GetRoleByName(context.Background(), "acme", "editor"); err != nil {
		t.Errorf("GetRoleByName(editor): %v", err)
	}
}

// A built-in role is described neither at its create nor by an update, not
// even to clear a field it does not have.
func TestRoleFields_BuiltInRoleRefusesThem(t *testing.T) {
	kv, svc := newSwapHookStore(t)
	ctx := context.Background()
	create := builtInAuditorRequest(t, "acme")
	create.Description = "ours"
	var immutable *SystemRoleImmutableError
	if _, err := svc.CreateRole(ctx, create); !errors.As(err, &immutable) {
		t.Errorf("CreateRole = %v, want a *SystemRoleImmutableError", err)
	}

	builtIn := mustCreate(t, svc, builtInAuditorRequest(t, "acme"))
	before := kv.writes.Load()
	empty := ""
	for name, req := range map[string]*UpdateRoleRequest{
		"attributes":   {Attributes: map[string]string{}},
		"display name": {DisplayName: &empty},
		"description":  {Description: &empty},
		"metadata":     {Metadata: map[string]string{"k": "v"}},
	} {
		req.ID = builtIn.ID
		if _, err := svc.UpdateRole(ctx, req); !errors.As(err, &immutable) {
			t.Errorf("update of %s = %v, want a *SystemRoleImmutableError", name, err)
		}
	}
	if n := kv.writes.Load() - before; n != 0 {
		t.Errorf("the refused updates made %d writes, want 0", n)
	}
}

// Two updates that both read the record before either writes it: each names
// one field, and both fields are there after.
func TestRoleFields_ConcurrentUpdatesOfTwoFieldsBothLand(t *testing.T) {
	kv, svc := newSwapHookStore(t)
	ctx := context.Background()
	r := mustCreate(t, svc, describedRequest("editor"))

	// The first two swaps wait for each other, so both hold the same base.
	var swaps atomic.Int64
	both := make(chan struct{})
	kv.onSwap = func(swap func() (bool, error)) (bool, error) {
		switch swaps.Add(1) {
		case 1:
			<-both
		case 2:
			close(both)
		}
		return swap()
	}

	name, text := "Shown", "described"
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i, req := range []*UpdateRoleRequest{{ID: r.ID, DisplayName: &name}, {ID: r.ID, Description: &text}} {
		wg.Go(func() { _, errs[i] = svc.UpdateRole(ctx, req) })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("UpdateRole: %v", err)
	}
	if n := swaps.Load(); n != 3 {
		t.Errorf("%d swaps, want 3: one of the two lost and wrote again", n)
	}
	got := mustGet(t, svc, r.ID)
	assertFields(t, got, map[string]string{"Cost Center": "42"}, name, text, map[string]string{"team.name": "platform"})
}

// An update that loses every attempt ends in the conflict error, with a
// rename's claim given back.
func TestUpdateRole_LosingEveryAttemptIsAConflict(t *testing.T) {
	kv, svc := newSwapHookStore(t)
	r := mustCreate(t, svc, describedRequest("editor"))
	var swaps int
	kv.onSwap = func(func() (bool, error)) (bool, error) { swaps++; return false, nil }

	_, err := svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: r.ID, Name: "renamed"})
	if !errors.Is(err, tenant.ErrConcurrentUpdate) {
		t.Fatalf("UpdateRole = %v, want tenant.ErrConcurrentUpdate", err)
	}
	if swaps != roleWriteAttempts {
		t.Errorf("%d attempts, want %d", swaps, roleWriteAttempts)
	}
	if v := nameIndexValue(t, kv.memKVStore, "acme", "renamed"); v != nil {
		t.Errorf("name index of the lost rename = %q, want it released", v)
	}
	if v := nameIndexValue(t, kv.memKVStore, "acme", "editor"); string(v) != r.ID {
		t.Errorf("name index of the role = %q, want %q", v, r.ID)
	}
}

// A lost update repeats its checks: a role marked for deletion in between is
// not written.
func TestUpdateRole_RepeatsItsChecksAfterALoss(t *testing.T) {
	kv, svc := newSwapHookStore(t)
	r := mustCreate(t, svc, describedRequest("editor"))
	kv.onSwap = func(swap func() (bool, error)) (bool, error) {
		marked := *r
		marked.Deleting = true
		data, err := marshalRole(&marked)
		if err != nil {
			return false, err
		}
		if err := kv.Put(context.Background(), primaryKey(r.ID), data); err != nil {
			return false, err
		}
		return swap()
	}
	text := "late"
	_, err := svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: r.ID, Description: &text})
	var deleting *RoleDeletingError
	if !errors.As(err, &deleting) {
		t.Fatalf("UpdateRole = %v, want a *RoleDeletingError", err)
	}
}

func TestUpdateRole_StoppedWhileWaitingToRetry(t *testing.T) {
	kv, svc := newSwapHookStore(t)
	r := mustCreate(t, svc, describedRequest("editor"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kv.onSwap = func(func() (bool, error)) (bool, error) { cancel(); return false, nil }
	svc.(*kvRoleStore).reconcilePollInterval = 1 << 40
	text := "x"
	if _, err := svc.UpdateRole(ctx, &UpdateRoleRequest{ID: r.ID, Description: &text}); !errors.Is(err, context.Canceled) {
		t.Fatalf("UpdateRole = %v, want context.Canceled", err)
	}
}

func TestUpdateRole_StoreWithoutSwapIsRefused(t *testing.T) {
	kv := newMemKVStore()
	atomicSvc, err := NewStore(kv)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	r := mustCreate(t, atomicSvc, describedRequest("editor"))
	svc := &kvRoleStore{store: nonAtomicKVStore{KVStore: kv}}
	text := "x"
	_, err = svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: r.ID, Description: &text})
	if !errors.Is(err, ErrStoreNotAtomic) {
		t.Fatalf("UpdateRole = %v, want ErrStoreNotAtomic", err)
	}
}

// A reconcile that loses to another writer of the role reads it again: what
// that writer stored stays, and the permissions are the build's.
func TestRoleFields_ReconcileKeepsThem(t *testing.T) {
	ctx := context.Background()
	kv, svc := newSwapHookStore(t)
	stale := seedStaleBuiltIn(t, kv, "acme", RoleNameAuditor, []permission.Permission{staleRetiredPermission})

	describe := func(text string) {
		t.Helper()
		stored := *mustGet(t, svc, stale.ID)
		stored.Description = text
		stored.Metadata = map[string]string{"k": "v"}
		data, err := marshalRole(&stored)
		if err != nil {
			t.Fatalf("marshalRole: %v", err)
		}
		if err := kv.memKVStore.Put(ctx, primaryKey(stale.ID), data); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	describe("before")
	var swaps int
	kv.onSwap = func(swap func() (bool, error)) (bool, error) {
		if swaps++; swaps == 1 {
			describe("during")
		}
		return swap()
	}
	if _, err := svc.ReconcileBuiltInRoles(ctx, "acme"); err != nil {
		t.Fatalf("ReconcileBuiltInRoles: %v", err)
	}
	if swaps != 2 {
		t.Errorf("%d swaps, want 2: one lost, one landed", swaps)
	}
	got := mustGet(t, svc, stale.ID)
	assertFields(t, got, nil, "", "during", map[string]string{"k": "v"})
	want := canonicalSystemRole("acme", RoleNameAuditor).Permissions
	if len(got.Permissions) != len(want) || len(got.RetiredPermissions) != 0 {
		t.Errorf("permissions = %v, want the build's %v", got.Permissions, want)
	}
}

func TestReconcileRole_LosingEveryAttemptIsAConflict(t *testing.T) {
	kv, svc := newSwapHookStore(t)
	seedStaleBuiltIn(t, kv, "acme", RoleNameAuditor, []permission.Permission{staleRetiredPermission})
	kv.onSwap = func(func() (bool, error)) (bool, error) { return false, nil }
	if _, err := svc.ReconcileBuiltInRoles(context.Background(), "acme"); !errors.Is(err, tenant.ErrConcurrentUpdate) {
		t.Fatalf("ReconcileBuiltInRoles = %v, want tenant.ErrConcurrentUpdate", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kv.onSwap = func(func() (bool, error)) (bool, error) { cancel(); return false, nil }
	svc.(*kvRoleStore).reconcilePollInterval = 1 << 40
	if _, err := svc.ReconcileBuiltInRoles(ctx, "acme"); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReconcileBuiltInRoles = %v, want context.Canceled", err)
	}
}

func TestRoleFields_AuditNamesFieldsNotValues(t *testing.T) {
	svc, al := newAuditTestStore(t)
	req := describedRequest("editor")
	r, err := svc.CreateRole(auditCtx(), req)
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	same, text := req.DisplayName, "secret-description"
	if _, err := svc.UpdateRole(auditCtx(), &UpdateRoleRequest{
		ID:          r.ID,
		DisplayName: &same, // named, but not changed
		Description: &text,
		Metadata:    map[string]string{"secret-key": "secret-value"},
	}); err != nil {
		t.Fatalf("UpdateRole: %v", err)
	}
	ev, ok := al.findByAction("update")
	if !ok {
		t.Fatal("no update audit event")
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	for name, want := range map[string]bool{
		"attributes_changed": false, "display_name_changed": false,
		"description_changed": true, "metadata_changed": true,
	} {
		if !bytes.Contains(raw, fmt.Appendf(nil, "%q:%t", name, want)) {
			t.Errorf("event lacks %s=%t: %s", name, want, raw)
		}
	}
	for _, value := range []string{"secret-", "Éditeur", "edits things", "platform"} {
		if bytes.Contains(raw, []byte(value)) {
			t.Errorf("event carries a field's value %q: %s", value, raw)
		}
	}
}

// The fields grant nothing, whatever they say.
func TestRoleFields_GrantNothing(t *testing.T) {
	svc := newTestStore(t)
	req := describedRequest("editor")
	req.Attributes = map[string]string{"permissions": string(permission.KVPut), "system": "true"}
	req.Metadata = map[string]string{"role": RoleNameAdmin}
	req.DisplayName = RoleNameAdmin
	r := mustCreate(t, svc, req)
	got, err := svc.ResolvePermissions(context.Background(), []string{r.ID})
	if err != nil {
		t.Fatalf("ResolvePermissions: %v", err)
	}
	if len(got) != 1 || got[0] != permission.KVGet {
		t.Errorf("permissions = %v, want only %s", got, permission.KVGet)
	}
}

// A rename whose record write fails leaves the role under its old name, and
// the new name free.
func TestUpdateRole_FailedRenameKeepsTheOldName(t *testing.T) {
	kv, svc := newSwapHookStore(t)
	ctx := context.Background()
	r := mustCreate(t, svc, describedRequest("old"))
	refused := errors.New("write refused")
	kv.onSwap = func(func() (bool, error)) (bool, error) { return false, refused }

	if _, err := svc.UpdateRole(ctx, &UpdateRoleRequest{ID: r.ID, Name: "new"}); !errors.Is(err, refused) {
		t.Fatalf("UpdateRole = %v, want the write's error", err)
	}
	got, err := svc.GetRoleByName(ctx, "acme", "old")
	if err != nil {
		t.Fatalf("GetRoleByName(old): %v", err)
	}
	if got.ID != r.ID || got.Name != "old" {
		t.Errorf("GetRoleByName(old) = %s %q, want the role unchanged", got.ID, got.Name)
	}
	if v := nameIndexValue(t, kv.memKVStore, "acme", "new"); v != nil {
		t.Errorf("name index of the failed rename = %q, want it released", v)
	}

	// The claim that cannot be given back is reported with its cause.
	kv.deleteErr = errors.New("delete refused")
	_, err = svc.UpdateRole(ctx, &UpdateRoleRequest{ID: r.ID, Name: "new"})
	var comp *IndexCompensationError
	if !errors.As(err, &comp) || !errors.Is(err, refused) {
		t.Fatalf("UpdateRole = %v, want an *IndexCompensationError with the write's error", err)
	}
}

// Of two renames to one name, both past the lookup before either claims it,
// exactly one succeeds, and each role stays reachable by the name it carries.
func TestUpdateRole_TwoRenamesToOneNameOneSucceeds(t *testing.T) {
	kv, svc := newSwapHookStore(t)
	ctx := context.Background()
	roles := []*Role{mustCreate(t, svc, describedRequest("a")), mustCreate(t, svc, describedRequest("b"))}

	// The first two lookups of the name wait for each other: both find it free.
	var lookups atomic.Int64
	both := make(chan struct{})
	kv.afterGet = func(key string) {
		if key != nameIndexKey("acme", "target") {
			return
		}
		switch lookups.Add(1) {
		case 1:
			<-both
		case 2:
			close(both)
		}
	}

	errs := make([]error, len(roles))
	var wg sync.WaitGroup
	for i, r := range roles {
		wg.Go(func() { _, errs[i] = svc.UpdateRole(ctx, &UpdateRoleRequest{ID: r.ID, Name: "target"}) })
	}
	wg.Wait()

	won := 0
	for i, r := range roles {
		wantName := "target"
		if errs[i] == nil {
			won++
			if v := nameIndexValue(t, kv.memKVStore, "acme", r.Name); v != nil {
				t.Errorf("old name %q still holds %q", r.Name, v)
			}
		} else {
			wantName = r.Name
			var exists *RoleNameExistsError
			if !errors.As(errs[i], &exists) {
				t.Errorf("losing rename = %v, want a *RoleNameExistsError", errs[i])
			}
		}
		got, err := svc.GetRoleByName(ctx, "acme", wantName)
		if err != nil {
			t.Fatalf("GetRoleByName(%s): %v", wantName, err)
		}
		if got.ID != r.ID || got.Name != wantName {
			t.Errorf("name %q resolves to %s %q, want %s", wantName, got.ID, got.Name, r.ID)
		}
	}
	if won != 1 {
		t.Errorf("%d renames succeeded, want exactly 1 (%v)", won, errs)
	}
}

// The claim decides, not the lookup: a name taken between the two is refused.
func TestUpdateRole_NameTakenAfterTheLookup(t *testing.T) {
	inner := newMemKVStore()
	fkv := &faultKVStore{inner: inner}
	svc, err := NewStore(fkv)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	r := mustCreate(t, svc, describedRequest("old"))
	fkv.onClaim = func() {
		if err := inner.Put(context.Background(), nameIndexKey("acme", "new"), []byte("winner-id")); err != nil {
			t.Errorf("seed winner: %v", err)
		}
	}
	_, err = svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: r.ID, Name: "new"})
	var exists *RoleNameExistsError
	if !errors.As(err, &exists) {
		t.Fatalf("UpdateRole = %v, want a *RoleNameExistsError", err)
	}
	if v := nameIndexValue(t, inner, "acme", "new"); string(v) != "winner-id" {
		t.Errorf("name index = %q, want the winner's", v)
	}
	if v := nameIndexValue(t, inner, "acme", "old"); string(v) != r.ID {
		t.Errorf("old name index = %q, want %q", v, r.ID)
	}
}

// A record write whose answer is lost is settled by reading the record.
func TestUpdateRole_LostWriteAnswer(t *testing.T) {
	lost := errors.New("timeout (it may still commit)")

	t.Run("it landed", func(t *testing.T) {
		kv, svc := newSwapHookStore(t)
		r := mustCreate(t, svc, describedRequest("old"))
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		kv.onSwap = func(swap func() (bool, error)) (bool, error) {
			if ok, err := swap(); !ok || err != nil {
				t.Errorf("swap = %t, %v", ok, err)
			}
			cancel()
			return false, lost
		}
		updated, err := svc.UpdateRole(ctx, &UpdateRoleRequest{ID: r.ID, Name: "new"})
		if err != nil {
			t.Fatalf("UpdateRole: %v", err)
		}
		assertRoleFullyIndexed(t, svc, updated)
		if v := nameIndexValue(t, kv.memKVStore, "acme", "old"); v != nil {
			t.Errorf("old name index = %q, want it removed", v)
		}
	})

	// It landed and another update followed it: the role keeps the new name,
	// the old entry goes, and the update is applied again.
	t.Run("it landed and was overtaken", func(t *testing.T) {
		kv, svc := newSwapHookStore(t)
		r := mustCreate(t, svc, describedRequest("old"))
		kv.onSwap = func(swap func() (bool, error)) (bool, error) {
			if ok, err := swap(); !ok || err != nil {
				t.Errorf("swap = %t, %v", ok, err)
			}
			kv.onSwap = nil
			text := "overtaking"
			if _, err := svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: r.ID, Description: &text}); err != nil {
				t.Errorf("overtaking update: %v", err)
			}
			return false, lost
		}
		updated, err := svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: r.ID, Name: "new"})
		if err != nil {
			t.Fatalf("UpdateRole: %v", err)
		}
		if updated.Name != "new" || updated.Description != "overtaking" {
			t.Errorf("role = %q %q, want both updates", updated.Name, updated.Description)
		}
		assertRoleFullyIndexed(t, svc, updated)
		if v := nameIndexValue(t, kv.memKVStore, "acme", "old"); v != nil {
			t.Errorf("old name index = %q, want it removed", v)
		}
	})

	// The record went away meanwhile: neither name may keep pointing at it.
	t.Run("the role is gone", func(t *testing.T) {
		kv, svc := newSwapHookStore(t)
		r := mustCreate(t, svc, describedRequest("old"))
		kv.onSwap = func(func() (bool, error)) (bool, error) {
			if err := kv.Delete(context.Background(), primaryKey(r.ID)); err != nil {
				t.Errorf("Delete: %v", err)
			}
			return false, lost
		}
		if _, err := svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: r.ID, Name: "new"}); !isRoleNotFound(err) {
			t.Fatalf("UpdateRole = %v, want not found", err)
		}
		for _, name := range []string{"old", "new"} {
			if v := nameIndexValue(t, kv.memKVStore, "acme", name); v != nil {
				t.Errorf("name index %q = %q, want it removed", name, v)
			}
		}
	})

	// Nobody can say which name the record carries, so both entries stay.
	t.Run("the record cannot be read", func(t *testing.T) {
		kv, svc := newSwapHookStore(t)
		r := mustCreate(t, svc, describedRequest("old"))
		kv.onSwap = func(func() (bool, error)) (bool, error) {
			kv.getErr = errors.New("read refused")
			return false, lost
		}
		if _, err := svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: r.ID, Name: "new"}); !errors.Is(err, lost) {
			t.Fatalf("UpdateRole = %v, want the lost answer", err)
		}
		for _, name := range []string{"old", "new"} {
			if v := nameIndexValue(t, kv.memKVStore, "acme", name); string(v) != r.ID {
				t.Errorf("name index %q = %q, want %q", name, v, r.ID)
			}
		}
	})
}

// A rename whose old entry cannot be removed has landed, and says so.
func TestUpdateRole_OldNameEntryNotRemoved(t *testing.T) {
	kv, svc := newSwapHookStore(t)
	r := mustCreate(t, svc, describedRequest("old"))
	kv.deleteErr = errors.New("delete refused")
	_, err := svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: r.ID, Name: "new"})
	var se *StoreError
	if !errors.As(err, &se) || !errors.Is(err, kv.deleteErr) {
		t.Fatalf("UpdateRole = %v, want a *StoreError with the delete's error", err)
	}
	got, err := svc.GetRoleByName(context.Background(), "acme", "new")
	if err != nil || got.Name != "new" {
		t.Fatalf("GetRoleByName(new) = %v, %v; want the renamed role", got, err)
	}
}

// newDeletableHookStore is newSwapHookStore with a holder revoker, which a
// delete requires.
func newDeletableHookStore(t *testing.T) (*swapHookKVStore, RoleServicer) {
	t.Helper()
	kv := &swapHookKVStore{memKVStore: newMemKVStore()}
	svc, err := NewStore(kv, WithHolderRevoker(noHolders{}))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return kv, svc
}

// A rename commits after the delete has read the role and before it marks it.
func TestDeleteRole_RenameBeforeTheMarkIsKept(t *testing.T) {
	kv, svc := newDeletableHookStore(t)
	r := mustCreate(t, svc, describedRequest("editor"))
	renamed := false
	kv.afterGet = func(key string) {
		if renamed || key != primaryKey(r.ID) {
			return
		}
		renamed = true
		if _, err := svc.UpdateRole(context.Background(), &UpdateRoleRequest{ID: r.ID, Name: "renamed"}); err != nil {
			t.Errorf("UpdateRole: %v", err)
		}
	}

	if err := svc.DeleteRole(context.Background(), r.ID); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
	if !renamed {
		t.Fatal("the rename did not run")
	}
	for _, name := range []string{"editor", "renamed"} {
		if v := nameIndexValue(t, kv.memKVStore, "acme", name); v != nil {
			t.Errorf("name index of %q = %q after the delete, want none", name, v)
		}
		mustCreate(t, svc, describedRequest(name))
	}
}

func TestDeleteRole_LosingEveryAttemptIsAConflict(t *testing.T) {
	kv, svc := newDeletableHookStore(t)
	r := mustCreate(t, svc, describedRequest("editor"))
	var swaps int
	kv.onSwap = func(func() (bool, error)) (bool, error) { swaps++; return false, nil }

	err := svc.DeleteRole(context.Background(), r.ID)
	if !errors.Is(err, tenant.ErrConcurrentUpdate) {
		t.Fatalf("DeleteRole = %v, want tenant.ErrConcurrentUpdate", err)
	}
	if swaps != roleWriteAttempts {
		t.Errorf("%d attempts, want %d", swaps, roleWriteAttempts)
	}
	if got := mustGet(t, svc, r.ID); got.Deleting {
		t.Error("the role is marked Deleting although no mark was written")
	}
}

func TestDeleteRole_StoppedWhileWaitingToRetry(t *testing.T) {
	kv, svc := newDeletableHookStore(t)
	r := mustCreate(t, svc, describedRequest("editor"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kv.onSwap = func(func() (bool, error)) (bool, error) { cancel(); return false, nil }

	if err := svc.DeleteRole(ctx, r.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("DeleteRole = %v, want context.Canceled", err)
	}
}

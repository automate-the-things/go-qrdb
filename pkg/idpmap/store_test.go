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

package idpmap

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const testTenant = "acme"

var errInjected = errors.New("injected failure")

// memKV is an in-memory kvstore with an atomic guarded batch. The hooks, when
// set, run outside the lock before the operation.
type memKV struct {
	kvstore.KVStore // nil: the entity index methods are not used

	mu   sync.Mutex
	data map[string][]byte

	onBatch  func(guards []kvstore.Guard, writes []kvstore.KV) error
	afterPut func(writes []kvstore.KV) error // after an applied batch
	onGet    func(key string) error
	onScan   func(prefix string) error
}

func newMemKV() *memKV { return &memKV{data: map[string][]byte{}} }

func (m *memKV) HasGuardedBatch() bool { return true }

func (m *memKV) Put(ctx context.Context, key string, value []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = bytes.Clone(value)
	return nil
}

func (m *memKV) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.onGet != nil {
		if err := m.onGet(key); err != nil {
			return nil, err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return bytes.Clone(m.data[key]), nil
}

func (m *memKV) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
	return nil
}

func (m *memKV) Exists(_ context.Context, key string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.data[key]
	return ok, nil
}

func (m *memKV) List(_ context.Context, prefix string) ([]string, error) {
	return m.keys(prefix), nil
}

func (m *memKV) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	if m.onScan != nil {
		if err := m.onScan(prefix); err != nil {
			return err
		}
	}
	for _, k := range m.keys(prefix) {
		m.mu.Lock()
		v, ok := m.data[k]
		m.mu.Unlock()
		if !ok {
			continue
		}
		if err := fn(k, bytes.Clone(v)); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (m *memKV) PutAllIfUnchanged(ctx context.Context, key string, value []byte, writes []kvstore.KV) (bool, error) {
	return m.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: key, Value: value}}, writes)
}

func (m *memKV) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if m.onBatch != nil {
		if err := m.onBatch(guards, writes); err != nil {
			return false, err
		}
	}
	if !m.apply(guards, writes) {
		return false, nil
	}
	if m.afterPut != nil {
		if err := m.afterPut(writes); err != nil {
			return false, err
		}
	}
	return true, nil
}

// The role store claims names with the single-key conditional writes.

func (m *memKV) PutIfAbsent(_ context.Context, key string, value []byte) (bool, error) {
	return m.apply([]kvstore.Guard{{Key: key}}, []kvstore.KV{{Key: key, Value: value}}), nil
}

func (m *memKV) CompareAndDelete(_ context.Context, key string, expected []byte) (bool, error) {
	return m.apply([]kvstore.Guard{{Key: key, Value: expected}}, []kvstore.KV{{Key: key, Delete: true}}), nil
}

func (m *memKV) CompareAndSwap(_ context.Context, key string, expected, next []byte) (bool, error) {
	return m.apply([]kvstore.Guard{{Key: key, Value: expected}}, []kvstore.KV{{Key: key, Value: next}}), nil
}

func (m *memKV) apply(guards []kvstore.Guard, writes []kvstore.KV) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, g := range guards {
		cur, ok := m.data[g.Key]
		if ok != (g.Value != nil) || !bytes.Equal(cur, g.Value) {
			return false
		}
	}
	for _, w := range writes {
		if w.Delete {
			delete(m.data, w.Key)
			continue
		}
		m.data[w.Key] = bytes.Clone(w.Value)
	}
	return true
}

func (m *memKV) keys(prefix string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for k := range m.data {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// mappingKeys lists every key the mapping store wrote.
func (m *memKV) mappingKeys() []string {
	return append(m.keys("__sys:idp_mappings/"), m.keys("__sys:idp_mapping_idx/")...)
}

// fixture is a mapping store and the real role store over one KV, the role
// store deleting mappings through the revoker.
type fixture struct {
	kv    *memKV
	roles role.RoleServicer
	store *kvMappingStore
	log   *audit.RingBuffer
	ctx   context.Context
}

func newFixture(t *testing.T, extra ...role.HolderRevoker) *fixture {
	t.Helper()
	f := &fixture{kv: newMemKV(), log: audit.NewRingBuffer(100)}
	f.ctx = tenant.WithTenantID(context.Background(), testTenant)
	revoker, err := NewRoleRevoker(f.kv, WithAuditLogger(f.log))
	if err != nil {
		t.Fatalf("NewRoleRevoker: %v", err)
	}
	f.roles, err = role.NewStore(f.kv, role.WithHolderRevoker(role.HolderRevokers(append([]role.HolderRevoker{revoker}, extra...)...)))
	if err != nil {
		t.Fatalf("role.NewStore: %v", err)
	}
	f.store = f.open(t, f.roles)
	return f
}

// open opens a mapping store over the fixture's KV with the given lookup.
func (f *fixture) open(t *testing.T, roles RoleLookup) *kvMappingStore {
	t.Helper()
	s, err := newMappingStore(f.kv, WithRoleLookup(roles), WithAuditLogger(f.log))
	if err != nil {
		t.Fatalf("newMappingStore: %v", err)
	}
	s.reconcileInterval = time.Millisecond
	s.reconcileWindow = 20 * time.Millisecond
	return s
}

func (f *fixture) role(t *testing.T, id, name string) *role.Role {
	t.Helper()
	r, err := f.roles.CreateRole(f.ctx, &role.CreateRoleRequest{ID: id, Name: name, TenantID: testTenant})
	if err != nil {
		t.Fatalf("CreateRole(%s): %v", name, err)
	}
	return r
}

func (f *fixture) wantNoMappings(t *testing.T) {
	t.Helper()
	if keys := f.kv.mappingKeys(); len(keys) != 0 {
		t.Fatalf("mapping keys left in the store: %v", keys)
	}
}

func request(roleID string) *CreateMappingRequest {
	return &CreateMappingRequest{TenantID: testTenant, Provider: "okta", Claim: "groups", Value: "engineers", RoleID: roleID}
}

func wantRoleRefused(t *testing.T, err error) {
	t.Helper()
	var refused *RoleNotInTenantError
	if !errors.As(err, &refused) {
		t.Fatalf("error = %v, want *RoleNotInTenantError", err)
	}
}

func wantStoreError(t *testing.T, err error) {
	t.Helper()
	var se *StoreError
	if !errors.As(err, &se) || !errors.Is(err, errInjected) {
		t.Fatalf("error = %v, want *StoreError wrapping the injected failure", err)
	}
}

// lookupFunc is a RoleLookup made of a function.
type lookupFunc func(ctx context.Context, id string) (*role.Role, error)

func (f lookupFunc) GetRole(ctx context.Context, id string) (*role.Role, error) { return f(ctx, id) }

// afterFirstRead passes every read to roles and runs hold once, between the
// first read and its return to the create.
func afterFirstRead(roles RoleLookup, hold func()) RoleLookup {
	var once sync.Once
	return lookupFunc(func(ctx context.Context, id string) (*role.Role, error) {
		r, err := roles.GetRole(ctx, id)
		once.Do(hold)
		return r, err
	})
}

func TestStore_CreateGetListDelete(t *testing.T) {
	f := newFixture(t)
	r := f.role(t, "", "dev")
	ctx := auth.WithIdentity(f.ctx, &auth.Identity{Subject: "alice", TenantID: testTenant})

	first, err := f.store.CreateMapping(ctx, request(r.ID))
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}
	if first.ID == "" || first.TenantID != testTenant || first.RoleID != r.ID || first.CreatedAt.IsZero() || !first.UpdatedAt.Equal(first.CreatedAt) {
		t.Fatalf("mapping = %+v", first)
	}
	if n := len(f.kv.mappingKeys()); n != 3 {
		t.Fatalf("a create wrote %d keys, want the record and two index keys", n)
	}
	req := request(r.ID)
	req.Provider = "okta/other" // the separator is a legal provider byte
	req.Prefix = true
	second, err := f.store.CreateMapping(ctx, req)
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}

	got, err := f.store.GetMapping(ctx, second.ID)
	if err != nil || got.Provider != "okta/other" || got.Claim != "groups" || got.Value != "engineers" || !got.Prefix {
		t.Fatalf("GetMapping = %+v, %v", got, err)
	}

	all, err := f.store.ListMappings(ctx, &ListMappingsRequest{TenantID: testTenant})
	if err != nil || all.Total != 2 || len(all.Mappings) != 2 || all.HasMore || all.Mappings[0].ID >= all.Mappings[1].ID {
		t.Fatalf("ListMappings = %+v, %v", all, err)
	}
	one, err := f.store.ListMappings(ctx, &ListMappingsRequest{TenantID: testTenant, Provider: "okta"})
	if err != nil || one.Total != 1 || one.Mappings[0].ID != first.ID {
		t.Fatalf("ListMappings(okta) = %+v, %v", one, err)
	}
	page, err := f.store.ListMappings(ctx, &ListMappingsRequest{TenantID: testTenant, Page: 1, PageSize: 1})
	if err != nil || len(page.Mappings) != 1 || page.Total != 2 || !page.HasMore {
		t.Fatalf("page 1 = %+v, %v", page, err)
	}
	past, err := f.store.ListMappings(ctx, &ListMappingsRequest{TenantID: testTenant, Page: 9, PageSize: 1})
	if err != nil || len(past.Mappings) != 0 || past.HasMore {
		t.Fatalf("page 9 = %+v, %v", past, err)
	}

	for _, m := range []*Mapping{first, second} {
		if err := f.store.DeleteMapping(ctx, m.ID); err != nil {
			t.Fatalf("DeleteMapping: %v", err)
		}
	}
	f.wantNoMappings(t)
	var notFound *MappingNotFoundError
	if _, err := f.store.GetMapping(ctx, first.ID); !errors.As(err, &notFound) {
		t.Fatalf("GetMapping after delete = %v, want *MappingNotFoundError", err)
	}
	if err := f.store.DeleteMapping(ctx, first.ID); !errors.As(err, &notFound) {
		t.Fatalf("second DeleteMapping = %v, want *MappingNotFoundError", err)
	}

	events := f.log.Snapshot()
	if len(events) != 4 {
		t.Fatalf("audit events = %+v, want two creates and two deletes", events)
	}
	byAction := map[string]int{}
	for _, ev := range events {
		byAction[ev.Action]++
		if ev.Actor != "alice" || ev.TenantID != testTenant || !strings.HasPrefix(ev.Resource, "idp_mapping:") || ev.Attributes["roleID"] != r.ID {
			t.Errorf("audit event = %+v", ev)
		}
	}
	if byAction["create"] != 2 || byAction["delete"] != 2 {
		t.Errorf("audit actions = %v", byAction)
	}
}

func TestStore_DuplicateMappingRefused(t *testing.T) {
	f := newFixture(t)
	r := f.role(t, "", "dev")
	if _, err := f.store.CreateMapping(f.ctx, request(r.ID)); err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}
	_, err := f.store.CreateMapping(f.ctx, request(r.ID))
	var exists *MappingExistsError
	if !errors.As(err, &exists) || exists.RoleID != r.ID || exists.Prefix {
		t.Fatalf("duplicate = %v, want *MappingExistsError", err)
	}
	if n := len(f.kv.mappingKeys()); n != 3 {
		t.Fatalf("%d keys after the refusal, want 3", n)
	}

	// Each field is part of what a mapping is.
	other := f.role(t, "", "ops")
	for name, change := range map[string]func(*CreateMappingRequest){
		"provider": func(q *CreateMappingRequest) { q.Provider = "entra" },
		"claim":    func(q *CreateMappingRequest) { q.Claim = "roles" },
		"value":    func(q *CreateMappingRequest) { q.Value = "Engineers" },
		"prefix":   func(q *CreateMappingRequest) { q.Prefix = true },
		"role":     func(q *CreateMappingRequest) { q.RoleID = other.ID },
		// The same bytes as the first mapping, divided differently.
		"boundary": func(q *CreateMappingRequest) { q.Claim, q.Value = "group", "sengineers" },
	} {
		q := request(r.ID)
		change(q)
		if _, err := f.store.CreateMapping(f.ctx, q); err != nil {
			t.Errorf("create with another %s: %v", name, err)
		}
	}
}

func TestStore_RoleNotInTenantRefused(t *testing.T) {
	f := newFixture(t)
	foreign, err := f.roles.CreateRole(tenant.WithTenantID(f.ctx, "globex"), &role.CreateRoleRequest{Name: "dev", TenantID: "globex"})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	for name, id := range map[string]string{"missing": "no-such-role", "foreign": foreign.ID} {
		t.Run(name, func(t *testing.T) {
			_, err := f.store.CreateMapping(f.ctx, request(id))
			wantRoleRefused(t, err)
		})
	}
	t.Run("foreign record from the lookup", func(t *testing.T) {
		s := f.open(t, lookupFunc(func(context.Context, string) (*role.Role, error) { return foreign, nil }))
		_, err := s.CreateMapping(f.ctx, request(foreign.ID))
		wantRoleRefused(t, err)
	})
	t.Run("no lookup", func(t *testing.T) {
		s, err := NewStore(f.kv)
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		_, err = s.CreateMapping(f.ctx, request(foreign.ID))
		wantRoleRefused(t, err)
	})
	t.Run("lookup failure", func(t *testing.T) {
		s := f.open(t, lookupFunc(func(context.Context, string) (*role.Role, error) { return nil, errInjected }))
		_, err := s.CreateMapping(f.ctx, request(foreign.ID))
		wantStoreError(t, err)
	})
	f.wantNoMappings(t)
}

// failingRevoker stops a DeleteRole after the role is marked Deleting.
type failingRevoker struct{}

func (failingRevoker) RevokeRole(context.Context, string, string) (int, error) {
	return 0, errInjected
}

func TestStore_DeletingRoleRefused(t *testing.T) {
	f := newFixture(t, failingRevoker{})
	r := f.role(t, "", "dev")
	if err := f.roles.DeleteRole(f.ctx, r.ID); !errors.Is(err, errInjected) {
		t.Fatalf("DeleteRole = %v, want the revoker's failure", err)
	}
	if left, err := f.roles.GetRole(f.ctx, r.ID); err != nil || !left.Deleting {
		t.Fatalf("GetRole = %+v, %v, want a role left Deleting", left, err)
	}
	_, err := f.store.CreateMapping(f.ctx, request(r.ID))
	wantRoleRefused(t, err)
	f.wantNoMappings(t)
}

func TestStore_CreateRacingRoleDeleteLeavesNoMapping(t *testing.T) {
	f := newFixture(t)
	r := f.role(t, "", "dev")
	s := f.open(t, afterFirstRead(f.roles, func() {
		if err := f.roles.DeleteRole(f.ctx, r.ID); err != nil {
			t.Errorf("DeleteRole: %v", err)
		}
	}))
	_, err := s.CreateMapping(f.ctx, request(r.ID))
	wantRoleRefused(t, err)
	f.wantNoMappings(t)
	if n := len(f.log.Snapshot()); n != 0 {
		t.Errorf("%d audit events for a refused create", n)
	}
}

func TestStore_CreateRacingRoleReplaceLeavesNoMapping(t *testing.T) {
	f := newFixture(t)
	first := f.role(t, "dev-role", "dev")
	s := f.open(t, afterFirstRead(f.roles, func() {
		if err := f.roles.DeleteRole(f.ctx, first.ID); err != nil {
			t.Errorf("DeleteRole: %v", err)
		}
		f.role(t, first.ID, "dev")
	}))
	_, err := s.CreateMapping(f.ctx, request(first.ID))
	wantRoleRefused(t, err)
	f.wantNoMappings(t)

	second, err := f.roles.GetRole(f.ctx, first.ID)
	if err != nil || second.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("GetRole = %+v, %v, want the replacement role", second, err)
	}
	revoker, err := NewRoleRevoker(f.kv)
	if err != nil {
		t.Fatalf("NewRoleRevoker: %v", err)
	}
	if n, err := revoker.RevokeRole(f.ctx, testTenant, first.ID); n != 0 || err != nil {
		t.Fatalf("the replacement role has %d holders, %v", n, err)
	}
}

func TestStore_RecordCarriesRoleGeneration(t *testing.T) {
	f := newFixture(t)
	created := f.role(t, "", "dev")
	r, err := f.roles.GetRole(f.ctx, created.ID)
	if err != nil {
		t.Fatalf("GetRole: %v", err)
	}
	m, err := f.store.CreateMapping(f.ctx, request(r.ID))
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}
	for name, s := range map[string]*kvMappingStore{"same store": f.store, "reopened": f.open(t, f.roles)} {
		got, err := s.GetMapping(f.ctx, m.ID)
		if err != nil || !got.RoleCreatedAt.Equal(r.CreatedAt) {
			t.Errorf("%s: GetMapping = %+v, %v, want RoleCreatedAt %v", name, got, err, r.CreatedAt)
		}
		for _, provider := range []string{"", "okta"} {
			list, err := s.ListMappings(f.ctx, &ListMappingsRequest{TenantID: testTenant, Provider: provider})
			if err != nil || len(list.Mappings) != 1 || !list.Mappings[0].RoleCreatedAt.Equal(r.CreatedAt) {
				t.Errorf("%s: ListMappings(%q) = %+v, %v", name, provider, list, err)
			}
		}
	}
}

func TestStore_EmptyProviderClaimOrValueRefused(t *testing.T) {
	f := newFixture(t)
	r := f.role(t, "", "dev")
	set := map[string]func(*CreateMappingRequest, string){
		"provider": func(q *CreateMappingRequest, v string) { q.Provider = v },
		"claim":    func(q *CreateMappingRequest, v string) { q.Claim = v },
		"value":    func(q *CreateMappingRequest, v string) { q.Value = v },
	}
	limits := map[string]int{"provider": maxNameLength, "claim": maxNameLength, "value": maxValueLength}
	for field, assign := range set {
		for kind, v := range map[string]string{"empty": "", "too long": strings.Repeat("x", limits[field]+1), "not UTF-8": "a\xff"} {
			q := request(r.ID)
			assign(q, v)
			_, err := f.store.CreateMapping(f.ctx, q)
			var ve *ValidationError
			if !errors.As(err, &ve) || ve.Field != field {
				t.Errorf("%s %s = %v, want *ValidationError on the field", kind, field, err)
			}
		}
	}
	var ve *ValidationError
	if _, err := f.store.CreateMapping(f.ctx, request("")); !errors.As(err, &ve) || ve.Field != "role_id" {
		t.Errorf("empty role = %v, want *ValidationError", err)
	}
	if _, err := f.store.CreateMapping(f.ctx, nil); !errors.As(err, &ve) {
		t.Errorf("nil create = %v, want *ValidationError", err)
	}
	if _, err := f.store.ListMappings(f.ctx, nil); !errors.As(err, &ve) {
		t.Errorf("nil list = %v, want *ValidationError", err)
	}
	if _, err := f.store.GetMapping(f.ctx, ""); !errors.As(err, &ve) {
		t.Errorf("empty id = %v, want *ValidationError", err)
	}
	f.wantNoMappings(t)

	q := request(r.ID)
	for field, assign := range set {
		assign(q, strings.Repeat("x", limits[field]))
	}
	if _, err := f.store.CreateMapping(f.ctx, q); err != nil {
		t.Errorf("create at the length limits: %v", err)
	}
}

// fill gives the provider n mappings by writing its index entries directly.
func (f *fixture) fill(t *testing.T, provider string, n int) {
	t.Helper()
	for i := range n {
		if err := f.kv.Put(f.ctx, providerPrefix(provider)+fmt.Sprintf("seed-%d", i), []byte("{}")); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
}

func TestStore_ProviderCapRefused(t *testing.T) {
	var limit *MappingLimitError
	t.Run("past the cap", func(t *testing.T) {
		f := newFixture(t)
		r := f.role(t, "", "dev")
		f.fill(t, "okta", MaxMappingsPerProvider-1)
		if _, err := f.store.CreateMapping(f.ctx, request(r.ID)); err != nil {
			t.Fatalf("the last place: %v", err)
		}
		q := request(r.ID)
		q.Value = "one more"
		if _, err := f.store.CreateMapping(f.ctx, q); !errors.As(err, &limit) || limit.Limit != MaxMappingsPerProvider {
			t.Fatalf("past the cap = %v, want *MappingLimitError", err)
		}
		q.Provider = "entra"
		if _, err := f.store.CreateMapping(f.ctx, q); err != nil {
			t.Fatalf("another provider: %v", err)
		}
	})
	t.Run("concurrent create takes the last place", func(t *testing.T) {
		f := newFixture(t)
		r := f.role(t, "", "dev")
		f.fill(t, "okta", MaxMappingsPerProvider-1)
		f.kv.afterPut = func(writes []kvstore.KV) error {
			if !writes[0].Delete {
				return f.kv.Put(f.ctx, providerPrefix("okta")+"rival", []byte("{}"))
			}
			return nil
		}
		if _, err := f.store.CreateMapping(f.ctx, request(r.ID)); !errors.As(err, &limit) {
			t.Fatalf("error = %v, want *MappingLimitError", err)
		}
		if n := len(f.kv.keys(keyPrefixProvider)); n != MaxMappingsPerProvider {
			t.Fatalf("the provider has %d mappings, want %d", n, MaxMappingsPerProvider)
		}
	})
}

func TestStore_CreateLeavesNothingOnIndexFailure(t *testing.T) {
	isCreate := func(writes []kvstore.KV) bool { return !writes[0].Delete }
	t.Run("batch refused", func(t *testing.T) {
		f := newFixture(t)
		r := f.role(t, "", "dev")
		f.kv.onBatch = func([]kvstore.Guard, []kvstore.KV) error { return errors.Join(kvstore.ErrNotApplied, errInjected) }
		_, err := f.store.CreateMapping(f.ctx, request(r.ID))
		wantStoreError(t, err)
		f.wantNoMappings(t)
	})
	t.Run("batch lost", func(t *testing.T) {
		f := newFixture(t)
		r := f.role(t, "", "dev")
		f.kv.onBatch = func(_ []kvstore.Guard, writes []kvstore.KV) error {
			if isCreate(writes) {
				return errInjected
			}
			return nil
		}
		_, err := f.store.CreateMapping(f.ctx, request(r.ID))
		wantStoreError(t, err)
		f.wantNoMappings(t)
	})
	t.Run("response lost after the commit", func(t *testing.T) {
		f := newFixture(t)
		r := f.role(t, "", "dev")
		f.kv.afterPut = func([]kvstore.KV) error { return errInjected }
		m, err := f.store.CreateMapping(f.ctx, request(r.ID))
		if err != nil {
			t.Fatalf("CreateMapping = %v, want the committed mapping", err)
		}
		if _, err := f.store.GetMapping(f.ctx, m.ID); err != nil {
			t.Fatalf("GetMapping: %v", err)
		}
		if n := len(f.log.Snapshot()); n != 1 {
			t.Errorf("%d audit events, want 1", n)
		}
	})
	t.Run("committed but unreadable", func(t *testing.T) {
		f := newFixture(t)
		r := f.role(t, "", "dev")
		f.kv.afterPut = func(writes []kvstore.KV) error {
			if isCreate(writes) {
				return errInjected
			}
			return nil
		}
		f.kv.onGet = func(key string) error {
			if strings.HasPrefix(key, keyPrefixPrimary) {
				return errInjected
			}
			return nil
		}
		_, err := f.store.CreateMapping(f.ctx, request(r.ID))
		wantStoreError(t, err)
		f.wantNoMappings(t)
	})
	t.Run("second role read fails", func(t *testing.T) {
		f := newFixture(t)
		r := f.role(t, "", "dev")
		reads := 0
		s := f.open(t, lookupFunc(func(ctx context.Context, id string) (*role.Role, error) {
			if reads++; reads > 1 {
				return nil, errInjected
			}
			return f.roles.GetRole(ctx, id)
		}))
		_, err := s.CreateMapping(f.ctx, request(r.ID))
		wantStoreError(t, err)
		f.wantNoMappings(t)
	})
	t.Run("count fails", func(t *testing.T) {
		for failAt := 1; failAt <= 2; failAt++ {
			f := newFixture(t)
			r := f.role(t, "", "dev")
			scans := 0
			f.kv.onScan = func(string) error {
				if scans++; scans == failAt {
					return errInjected
				}
				return nil
			}
			_, err := f.store.CreateMapping(f.ctx, request(r.ID))
			wantStoreError(t, err)
			f.wantNoMappings(t)
		}
	})
	t.Run("removal fails", func(t *testing.T) {
		f := newFixture(t)
		r := f.role(t, "", "dev")
		s := f.open(t, afterFirstRead(f.roles, func() {
			if err := f.roles.DeleteRole(f.ctx, r.ID); err != nil {
				t.Errorf("DeleteRole: %v", err)
			}
		}))
		f.kv.onBatch = func(_ []kvstore.Guard, writes []kvstore.KV) error {
			if isCreate(writes) || !strings.HasPrefix(writes[0].Key, "__sys:idp_mapping") {
				return nil
			}
			return errInjected
		}
		_, err := s.CreateMapping(f.ctx, request(r.ID))
		wantRoleRefused(t, err)
		wantStoreError(t, err)
	})
}

func TestStore_PrefixMappingToPrivilegedRoleRefused(t *testing.T) {
	f := newFixture(t)
	for _, name := range []string{role.RoleNameSO, role.RoleNameAdmin, role.RoleNameTenantAgent, role.RoleNameOwner} {
		s := f.open(t, lookupFunc(func(_ context.Context, id string) (*role.Role, error) {
			return &role.Role{ID: id, Name: name, TenantID: testTenant, System: true}, nil
		}))
		q := request(role.SystemRoleID(testTenant, name))
		q.Prefix = true
		_, err := s.CreateMapping(f.ctx, q)
		var ve *ValidationError
		if !errors.As(err, &ve) || ve.Field != "prefix" {
			t.Errorf("prefix mapping to %s = %v, want *ValidationError", name, err)
		}
		f.wantNoMappings(t)
		q.Prefix = false
		m, err := s.CreateMapping(f.ctx, q)
		if err != nil {
			t.Fatalf("exact mapping to %s: %v", name, err)
		}
		if err := s.DeleteMapping(f.ctx, m.ID); err != nil {
			t.Fatalf("DeleteMapping: %v", err)
		}
	}
	q := request(f.role(t, "", "dev").ID)
	q.Prefix = true
	if _, err := f.store.CreateMapping(f.ctx, q); err != nil {
		t.Errorf("prefix mapping to a custom role: %v", err)
	}
}

// plainKV has no guarded batch.
type plainKV struct{ kvstore.KVStore }

// unreportedKV has the batch method and does not vouch for it.
type unreportedKV struct {
	kvstore.MultiGuardedBatchKVStore
}

func TestNewStore_RefusesUnusableStore(t *testing.T) {
	var se *StoreError
	if _, err := NewStore(nil); !errors.As(err, &se) {
		t.Errorf("nil store = %v, want *StoreError", err)
	}
	for _, kv := range []kvstore.KVStore{plainKV{newMemKV()}, unreportedKV{newMemKV()}} {
		if _, err := NewStore(kv); !errors.Is(err, ErrStoreNotAtomic) {
			t.Errorf("NewStore(%T) = %v, want ErrStoreNotAtomic", kv, err)
		}
	}
}

func TestStore_ReadAndDeleteFailures(t *testing.T) {
	f := newFixture(t)
	r := f.role(t, "", "dev")
	m, err := f.store.CreateMapping(f.ctx, request(r.ID))
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}

	var notFound *MappingNotFoundError
	other := tenant.WithTenantID(f.ctx, "globex")
	if _, err := f.store.GetMapping(other, m.ID); !errors.As(err, &notFound) {
		t.Errorf("read from another tenant = %v, want *MappingNotFoundError", err)
	}
	if err := f.store.DeleteMapping(other, m.ID); !errors.As(err, &notFound) {
		t.Errorf("delete from another tenant = %v, want *MappingNotFoundError", err)
	}
	if list, err := f.store.ListMappings(other, &ListMappingsRequest{TenantID: "globex"}); err != nil || list.Total != 0 {
		t.Errorf("list of another tenant = %+v, %v", list, err)
	}

	f.kv.onGet = func(string) error { return errInjected }
	_, err = f.store.GetMapping(f.ctx, m.ID)
	wantStoreError(t, err)
	f.kv.onGet = nil

	f.kv.onScan = func(string) error { return errInjected }
	_, err = f.store.ListMappings(f.ctx, &ListMappingsRequest{TenantID: testTenant})
	wantStoreError(t, err)
	f.kv.onScan = nil

	f.kv.onBatch = func([]kvstore.Guard, []kvstore.KV) error { return errInjected }
	wantStoreError(t, f.store.DeleteMapping(f.ctx, m.ID))

	// Another delete wins between the read and the batch.
	f.kv.onBatch = func([]kvstore.Guard, []kvstore.KV) error { return f.kv.Delete(f.ctx, uniqueKey(m)) }
	if err := f.store.DeleteMapping(f.ctx, m.ID); !errors.As(err, &notFound) {
		t.Errorf("delete that lost the race = %v, want *MappingNotFoundError", err)
	}
	f.kv.onBatch = nil

	if err := f.kv.Put(f.ctx, primaryKey("broken"), []byte("{")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var se *StoreError
	if _, err := f.store.GetMapping(f.ctx, "broken"); !errors.As(err, &se) {
		t.Errorf("unreadable record = %v, want *StoreError", err)
	}
	if _, err := f.store.ListMappings(f.ctx, &ListMappingsRequest{TenantID: testTenant}); !errors.As(err, &se) {
		t.Errorf("list with an unreadable record = %v, want *StoreError", err)
	}
}

func TestErrors_NameWhatWasRefused(t *testing.T) {
	for want, err := range map[string]error{
		`mapping "m1" not found in tenant "acme"`:  &MappingNotFoundError{ID: "m1", TenantID: "acme"},
		`claim "groups" value "eng" to role "r1"`:  &MappingExistsError{Claim: "groups", Value: "eng", RoleID: "r1"},
		`claim "groups" prefix "eng" to role "r1"`: &MappingExistsError{Claim: "groups", Value: "eng", RoleID: "r1", Prefix: true},
		`role "r1" is not a role of tenant "acme"`: &RoleNotInTenantError{RoleID: "r1", TenantID: "acme"},
		`has the maximum of 5 mappings`:            &MappingLimitError{Provider: "okta", Limit: 5},
		`invalid claim: must not be empty`:         &ValidationError{Field: "claim", Reason: "must not be empty"},
		`store get: lookup: injected failure`:      &StoreError{Op: "get", Detail: "lookup", Err: errInjected},
		`store new: no store`:                      &StoreError{Op: "new", Detail: "no store"},
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("%T says %q, want it to contain %q", err, err.Error(), want)
		}
	}
}

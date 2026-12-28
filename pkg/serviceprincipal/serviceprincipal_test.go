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

package serviceprincipal

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var errDown = errors.New("store down")

// faultKV fails or alters chosen calls of a memory store with guarded batches.
// A hook that returns false leaves the call to the store.
type faultKV struct {
	guardedKV
	get   func(key string) error
	batch func(writes []kvstore.KV) (bool, error)
	swap  func(key string) (bool, error)
	scan  error
	// after answers a batch that was applied.
	after func() error
}

type guardedKV interface {
	atomicStore
	kvstore.KVStore
}

func (f *faultKV) Get(ctx context.Context, key string) ([]byte, error) {
	if f.get != nil {
		if err := f.get(key); err != nil {
			return nil, err
		}
	}
	return f.guardedKV.Get(ctx, key)
}

func (f *faultKV) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if f.batch != nil {
		if hit, err := f.batch(writes); hit {
			return false, err
		}
	}
	ok, err := f.guardedKV.PutAllIfAllUnchanged(ctx, guards, writes)
	if err == nil && f.after != nil {
		err = f.after()
	}
	return ok && err == nil, err
}

func (f *faultKV) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if f.swap != nil {
		if hit, err := f.swap(key); hit {
			return false, err
		}
	}
	return f.guardedKV.CompareAndSwap(ctx, key, expected, next)
}

func (f *faultKV) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	if f.scan != nil {
		return f.scan
	}
	return f.guardedKV.Scan(ctx, prefix, fn)
}

func newFault(t *testing.T) (*faultKV, Store) {
	t.Helper()
	kv := &faultKV{guardedKV: kvstoretest.NewGuardedMemoryStore()}
	s, err := NewStore(kv)
	if err != nil {
		t.Fatal(err)
	}
	return kv, s
}

func in(tenantID string) context.Context {
	return tenant.WithTenantID(context.Background(), tenantID)
}

func mustCreate(t *testing.T, s Store, ctx context.Context, name string) *ServicePrincipal {
	t.Helper()
	p, err := s.Create(ctx, &CreateRequest{Name: name})
	if err != nil {
		t.Fatalf("Create(%q): %v", name, err)
	}
	return p
}

func wantAs[E error](t *testing.T, what string, err error) {
	t.Helper()
	var want E
	if !errors.As(err, &want) {
		t.Fatalf("%s = %v, want %T", what, err, want)
	}
}

func TestLifecycle(t *testing.T) {
	_, s := newFault(t)
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "billing")
	if p.ID == "" || p.TenantID != "acme" || p.Kind != "svc" || p.Name != "billing" || !p.Active() || p.CreatedAt.IsZero() {
		t.Fatalf("created = %+v", p)
	}
	_, err := s.Create(ctx, &CreateRequest{Name: "billing"})
	wantAs[*NameTakenError](t, "second create", err)

	got, err := s.Get(ctx, p.ID)
	if err != nil || *got != *p {
		t.Fatalf("Get = %+v, %v, want %+v", got, err, p)
	}
	off, err := s.Disable(ctx, p.ID)
	if err != nil || off.State != StateDisabled || off.Active() || off.UpdatedAt.Before(p.UpdatedAt) {
		t.Fatalf("Disable = %+v, %v", off, err)
	}
	again, err := s.Disable(ctx, p.ID)
	if err != nil || *again != *off {
		t.Fatalf("second Disable = %+v, %v, want no change", again, err)
	}
	if got, err := s.GetByName(ctx, "billing"); err != nil || got.State != StateDisabled {
		t.Fatalf("GetByName after disable = %+v, %v", got, err)
	}
	if gone, err := s.Delete(ctx, p.ID); err != nil || gone.ID != p.ID {
		t.Fatalf("Delete = %+v, %v", gone, err)
	}
	_, err = s.Delete(ctx, p.ID)
	wantAs[*NotFoundError](t, "second Delete", err)
	if next := mustCreate(t, s, ctx, "billing"); next.ID == p.ID || !next.Active() {
		t.Fatalf("a principal of a deleted one's name = %+v, want a new identifier and active", next)
	}
}

func TestTenantSeparation(t *testing.T) {
	_, s := newFault(t)
	p := mustCreate(t, s, in("acme"), "billing")
	mustCreate(t, s, in("other"), "billing")
	for _, ctx := range []context.Context{in("other"), in("acme/id"), context.Background()} {
		_, err := s.Get(ctx, p.ID)
		wantAs[*NotFoundError](t, "foreign Get", err)
		_, err = s.Disable(ctx, p.ID)
		wantAs[*NotFoundError](t, "foreign Disable", err)
		_, err = s.Delete(ctx, p.ID)
		wantAs[*NotFoundError](t, "foreign Delete", err)
	}
	_, err := s.Create(in("other"), &CreateRequest{TenantID: "acme", Name: "x"})
	wantAs[*tenant.CrossTenantDeniedError](t, "Create for another tenant", err)
	_, err = s.List(in("other"), &ListRequest{TenantID: "acme"})
	wantAs[*tenant.CrossTenantDeniedError](t, "List of another tenant", err)
	l, err := s.List(in("other"), &ListRequest{})
	if err != nil || l.Total != 1 || l.ServicePrincipals[0].TenantID != "other" {
		t.Fatalf("List = %+v, %v, want only the caller's", l, err)
	}
	if got, err := s.Get(in("acme"), p.ID); err != nil || !got.Active() {
		t.Fatalf("after foreign writes = %+v, %v, want it untouched", got, err)
	}
}

func TestListPages(t *testing.T) {
	_, s := newFault(t)
	ctx := in("acme")
	for _, n := range []string{"a", "b", "c"} {
		mustCreate(t, s, ctx, n)
	}
	seen := map[string]bool{}
	for page, want := range map[int]int{1: 2, 2: 1, 3: 0, 1 << 62: 0} {
		l, err := s.List(ctx, &ListRequest{Page: page, PageSize: 2})
		if err != nil || len(l.ServicePrincipals) != want || l.Total != 3 || l.HasMore != (page == 1) {
			t.Fatalf("page %d = %+v, %v, want %d", page, l, err, want)
		}
		for _, p := range l.ServicePrincipals {
			seen[p.Name] = true
		}
	}
	if len(seen) != 3 {
		t.Fatalf("pages held %v, want all three once", seen)
	}
	if l, err := s.List(ctx, &ListRequest{PageSize: 1 << 40}); err != nil || len(l.ServicePrincipals) != 3 {
		t.Fatalf("List with a huge page size = %+v, %v", l, err)
	}
}

func TestValidation(t *testing.T) {
	_, s := newFault(t)
	ctx := in("acme")
	for _, name := range []string{"", ".", "..", "a/b", "a b", "ü", "qrdb-service:x", strings.Repeat("a", 254)} {
		_, err := s.Create(ctx, &CreateRequest{Name: name})
		wantAs[*ValidationError](t, "Create("+name+")", err)
	}
	_, err := s.Create(ctx, nil)
	wantAs[*ValidationError](t, "Create(nil)", err)
	_, err = s.List(ctx, nil)
	wantAs[*ValidationError](t, "List(nil)", err)
	_, err = s.Get(ctx, "")
	wantAs[*ValidationError](t, "Get(empty)", err)
	_, err = s.GetByName(ctx, "a/b")
	wantAs[*ValidationError](t, "GetByName", err)
	_, err = s.GetByName(ctx, "ghost")
	wantAs[*NotFoundError](t, "GetByName of no record", err)
}

func TestFeatureGate(t *testing.T) {
	inactive := errors.New("not active")
	var gate error = inactive
	s, err := NewStore(kvstoretest.NewGuardedMemoryStore(), WithFeatureGate(func() error { return gate }))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(in("acme"), &CreateRequest{Name: "a"}); !errors.Is(err, inactive) {
		t.Fatalf("Create before activation = %v", err)
	}
	if l, err := s.List(in("acme"), &ListRequest{}); err != nil || l.Total != 0 {
		t.Fatalf("a refused create left %+v, %v", l, err)
	}
	gate = nil
	mustCreate(t, s, in("acme"), "a")
}

func TestCreateFailureLeavesNothing(t *testing.T) {
	ctx := in("acme")
	kv, s := newFault(t)
	kv.batch = func([]kvstore.KV) (bool, error) { return true, errDown }
	_, err := s.Create(ctx, &CreateRequest{Name: "a"})
	wantAs[*StoreError](t, "Create", err)
	if !errors.Is(err, errDown) {
		t.Fatalf("Create = %v, want the store's error wrapped", err)
	}
	kv.batch = nil
	if l, err := s.List(ctx, &ListRequest{}); err != nil || l.Total != 0 {
		t.Fatalf("a failed create left %+v, %v", l, err)
	}
	mustCreate(t, s, ctx, "a")
}

// TestCreateOfUnknownOutcomeKeepsItsIdentifier loses the answer of a create
// that was applied, while a reader sees its identifier.
func TestCreateOfUnknownOutcomeKeepsItsIdentifier(t *testing.T) {
	for _, readable := range []bool{true, false} {
		kv, s := newFault(t)
		ctx, cancel := context.WithCancel(in("acme"))
		var seen *ServicePrincipal
		kv.after = func() error {
			kv.after = nil
			var err error
			if seen, err = s.GetByName(in("acme"), "a"); err != nil {
				t.Fatalf("a reader after the commit: %v", err)
			}
			if !readable {
				kv.get = func(string) error { return errDown }
			}
			cancel()
			return errDown
		}
		p, err := s.Create(ctx, &CreateRequest{Name: "a"})
		kv.get = nil
		if readable && (err != nil || p.ID != seen.ID) {
			t.Fatalf("Create = %+v, %v, want the committed %+v", p, err, seen)
		}
		if !readable {
			wantAs[*StoreError](t, "Create that cannot be settled", err)
		}
		if got, err := s.Get(in("acme"), seen.ID); err != nil || got.Name != "a" {
			t.Fatalf("the identifier a reader saw = %+v, %v, want it to resolve", got, err)
		}
		_, err = s.Create(in("acme"), &CreateRequest{Name: "a"})
		wantAs[*NameTakenError](t, "Create of the same name", err)
	}
}

func TestStoreFailures(t *testing.T) {
	kv, s := newFault(t)
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "a")
	check := func(what string, err error) {
		t.Helper()
		wantAs[*StoreError](t, what, err)
		if !errors.Is(err, errDown) {
			t.Fatalf("%s = %v, want the store's error wrapped", what, err)
		}
	}
	kv.get = func(string) error { return errDown }
	_, err := s.Get(ctx, p.ID)
	check("Get", err)
	_, err = s.GetByName(ctx, "a")
	check("GetByName", err)
	kv.get = func(key string) error {
		if strings.HasPrefix(key, keyPrefixPrimary) {
			return errDown
		}
		return nil
	}
	_, err = s.GetByName(ctx, "a")
	check("GetByName record", err)
	kv.get = nil
	kv.scan = errDown
	_, err = s.List(ctx, &ListRequest{})
	check("List", err)
	kv.swap = func(string) (bool, error) { return true, errDown }
	_, err = s.Disable(ctx, p.ID)
	check("Disable", err)
	kv.batch = func([]kvstore.KV) (bool, error) { return true, errDown }
	_, err = s.Delete(ctx, p.ID)
	check("Delete", err)
	kv.get = func(key string) error {
		if strings.HasPrefix(key, keyPrefixName) {
			return errDown
		}
		return nil
	}
	_, err = s.Delete(ctx, p.ID)
	check("Delete name", err)
	kv.batch = func([]kvstore.KV) (bool, error) { return true, nil }
	_, err = s.Create(ctx, &CreateRequest{Name: "b"})
	check("Create name", err)
	kv.get = func(key string) error {
		if strings.HasPrefix(key, keyPrefixMarker) || strings.HasPrefix(key, keyPrefixDeletedName) {
			return errDown
		}
		return nil
	}
	_, err = s.Get(ctx, "ghost")
	check("Get marker", err)
	_, err = s.GetByName(ctx, "ghost")
	check("GetByName of a deleted name", err)
	kv.get, kv.batch = nil, nil
	if _, err := s.Delete(ctx, p.ID); err != nil {
		t.Fatalf("retried Delete: %v", err)
	}
	mustCreate(t, s, ctx, "a")
}

func TestLostRaces(t *testing.T) {
	kv, s := newFault(t)
	ctx := in("acme")
	p := mustCreate(t, s, ctx, "a")
	lose := func(n int) func(string) (bool, error) {
		return func(string) (bool, error) { n--; return n >= 0, nil }
	}
	kv.swap = lose(writeAttempts)
	_, err := s.Disable(ctx, p.ID)
	wantAs[*ConflictError](t, "Disable that always loses", err)
	kv.swap = lose(1)
	if got, err := s.Disable(ctx, p.ID); err != nil || got.Active() {
		t.Fatalf("Disable that loses once = %+v, %v", got, err)
	}
	loseBatch := func(n int) func([]kvstore.KV) (bool, error) {
		return func([]kvstore.KV) (bool, error) { n--; return n >= 0, nil }
	}
	kv.batch = loseBatch(writeAttempts)
	_, err = s.Delete(ctx, p.ID)
	wantAs[*ConflictError](t, "Delete that always loses", err)
	kv.batch = loseBatch(1)
	if got, err := s.Delete(ctx, p.ID); err != nil || got.ID != p.ID {
		t.Fatalf("Delete that loses once = %+v, %v", got, err)
	}
}

func TestConcurrentCreatesOfOneName(t *testing.T) {
	_, s := newFault(t)
	var wg sync.WaitGroup
	var mu sync.Mutex
	won := 0
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.Create(in("acme"), &CreateRequest{Name: "a"})
			var taken *NameTakenError
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				won++
			} else if !errors.As(err, &taken) {
				t.Errorf("Create = %v, want NameTakenError", err)
			}
		}()
	}
	wg.Wait()
	if l, err := s.List(in("acme"), &ListRequest{}); won != 1 || err != nil || l.Total != 1 {
		t.Fatalf("%d creates won, list %+v, %v; want one", won, l, err)
	}
}

func TestRecordThatDoesNotMatchItsKeyIsRefused(t *testing.T) {
	ctx := in("acme")
	for what, value := range map[string]string{
		"not JSON":       `{`,
		"another tenant": `{"id":"x","tenantId":"other","kind":"svc","name":"a","state":"active"}`,
		"another id":     `{"id":"y","tenantId":"acme","kind":"svc","name":"a","state":"active"}`,
		"another kind":   `{"id":"x","tenantId":"acme","kind":"user","name":"a","state":"active"}`,
	} {
		kv, s := newFault(t)
		if err := kv.Put(ctx, primaryKey("acme", "x"), []byte(value)); err != nil {
			t.Fatal(err)
		}
		_, err := s.Get(ctx, "x")
		wantAs[*StoreError](t, "Get of "+what, err)
		_, err = s.List(ctx, &ListRequest{})
		wantAs[*StoreError](t, "List with "+what, err)
	}
	// A name index entry that names a record of another name.
	kv, s := newFault(t)
	p := mustCreate(t, s, ctx, "a")
	if err := kv.Put(ctx, nameKey("acme", "b"), []byte(p.ID)); err != nil {
		t.Fatal(err)
	}
	_, err := s.GetByName(ctx, "b")
	wantAs[*StoreError](t, "GetByName through a wrong index", err)
}

type plainKV struct{ kvstore.KVStore }

// resolver routes each tenant to its own store.
type resolver map[string]kvstore.KVStore

func (r resolver) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	kv, ok := r[tenantID]
	if !ok {
		return nil, tenant.ErrTenantSealed
	}
	return kv, nil
}

func TestConstructors(t *testing.T) {
	_, err := NewStore(nil)
	wantAs[*StoreError](t, "NewStore(nil)", err)
	if err.Error() != "serviceprincipal: new: kvstore must not be nil" {
		t.Fatalf("message = %q", err)
	}
	// A memory store swaps one key and has no guarded batch.
	for _, kv := range []kvstore.KVStore{plainKV{kvstore.NewMemoryKVStore()}, kvstore.NewMemoryKVStore()} {
		if _, err := NewStore(kv); !errors.Is(err, ErrStoreNotAtomic) {
			t.Fatalf("NewStore(%T) = %v, want ErrStoreNotAtomic", kv, err)
		}
	}
	_, err = NewRoutingStore(nil)
	wantAs[*StoreError](t, "NewRoutingStore(nil)", err)
}

func TestRouting(t *testing.T) {
	own := kvstoretest.NewGuardedMemoryStore()
	s, err := NewRoutingStore(resolver{"acme": own, "plain": plainKV{own}})
	if err != nil {
		t.Fatal(err)
	}
	p := mustCreate(t, s, in("acme"), "a")
	if data, err := own.Get(context.Background(), primaryKey("acme", p.ID)); err != nil || data == nil {
		t.Fatalf("the tenant's own store holds %q, %v; want the record", data, err)
	}
	if _, err := s.Create(in("plain"), &CreateRequest{Name: "a"}); !errors.Is(err, ErrStoreNotAtomic) {
		t.Fatalf("Create in a store that is not atomic = %v", err)
	}
	sealed := in("sealed")
	_, e1 := s.Create(sealed, &CreateRequest{Name: "a"})
	_, e2 := s.Get(sealed, p.ID)
	_, e3 := s.GetByName(sealed, "a")
	_, e4 := s.List(sealed, &ListRequest{})
	_, e5 := s.Disable(sealed, p.ID)
	_, e6 := s.Delete(sealed, p.ID)
	for i, err := range []error{e1, e2, e3, e4, e5, e6} {
		if !errors.Is(err, tenant.ErrTenantSealed) {
			t.Fatalf("verb %d on a sealed tenant = %v, want ErrTenantSealed", i, err)
		}
	}
}

type recorder struct {
	audit.AuditLogger
	events []audit.AuditEvent
}

func (r *recorder) Emit(_ context.Context, ev audit.AuditEvent) error {
	r.events = append(r.events, ev)
	return nil
}

func TestAudit(t *testing.T) {
	_, plain := newFault(t)
	if WithAudit(plain, nil) != plain || WithAudit(nil, &recorder{}) != nil {
		t.Fatal("WithAudit without a logger or a store must return the store as it is")
	}
	log := &recorder{}
	s := WithAudit(plain, log)
	ctx := auth.WithIdentity(in("acme"), &auth.Identity{Subject: "7", TenantID: "acme"})
	p := mustCreate(t, s, ctx, "a")
	_, e1 := s.Get(ctx, p.ID)
	_, e2 := s.GetByName(ctx, "a")
	_, e3 := s.List(ctx, &ListRequest{})
	_, e4 := s.Disable(ctx, p.ID)
	_, e5 := s.Delete(ctx, p.ID)
	if err := errors.Join(e1, e2, e3, e4, e5); err != nil {
		t.Fatal(err)
	}
	want := []string{AuditActionCreate, AuditActionRead, AuditActionRead, AuditActionList, AuditActionDisable, AuditActionDelete}
	if len(log.events) != len(want) {
		t.Fatalf("%d events, want %d", len(log.events), len(want))
	}
	for i, ev := range log.events {
		resource := "service_principal:" + p.ID
		if want[i] == AuditActionList {
			resource = "service_principal"
		}
		if ev.Action != want[i] || ev.Actor != "7" || ev.TenantID != "acme" || ev.Resource != resource || ev.Outcome != audit.OutcomeSuccess {
			t.Fatalf("event %d = %+v, want %s by 7 in acme on %s", i, ev, want[i], resource)
		}
	}
	// A verb that did nothing leaves no record of success.
	_, err := s.Delete(ctx, p.ID)
	wantAs[*NotFoundError](t, "Delete of a deleted one", err)
	_, err = s.List(ctx, nil)
	wantAs[*ValidationError](t, "List(nil)", err)
	if len(log.events) != len(want) {
		t.Fatalf("a failed verb was audited as done: %+v", log.events[len(want):])
	}
}

// TestAuditNamesTheActingPrincipal acts as a service, gives its name to another
// principal, and acts again: the events tell the two apart.
func TestAuditNamesTheActingPrincipal(t *testing.T) {
	kv, plain := newFault(t)
	log := &recorder{}
	s := WithAudit(plain, log)
	acting := func(tenantID string) context.Context {
		return auth.WithIdentity(in("acme"), auth.NewServicePrincipal("billing", tenantID, nil))
	}
	last := func(what, tenantID, id string) {
		t.Helper()
		ev := log.events[len(log.events)-1]
		got, _ := ev.Attributes["actor_id"].(string)
		if ev.Actor != "qrdb-service:billing" || ev.Attributes["actor_tenant"] != tenantID || got != id {
			t.Fatalf("%s: event = %+v, want actor %s of %s", what, ev, id, tenantID)
		}
	}
	first := mustCreate(t, plain, in("acme"), "billing")
	foreign := mustCreate(t, plain, in("other"), "billing")
	mustCreate(t, s, acting("acme"), "a")
	last("create", "acme", first.ID)
	if _, err := s.List(acting("other"), &ListRequest{}); err != nil {
		t.Fatal(err)
	}
	last("a service of another tenant", "other", foreign.ID)
	// A principal that deletes itself is still named.
	mustDelete(t, s, "acme", mustCreate(t, s, in("acme"), "b").ID)
	if _, err := s.Delete(acting("acme"), first.ID); err != nil {
		t.Fatal(err)
	}
	last("delete of itself", "acme", first.ID)
	next := mustCreate(t, plain, in("acme"), "billing")
	if _, err := s.List(acting("acme"), &ListRequest{}); err != nil {
		t.Fatal(err)
	}
	last("the next principal of the name", "acme", next.ID)
	if _, err := s.Disable(acting("ghost"), next.ID); err != nil {
		t.Fatal(err)
	}
	last("a service with no record", "ghost", "")

	// A verb whose caller cannot be told does nothing.
	n := len(log.events)
	kv.get = func(key string) error {
		if key == nameKey("acme", "billing") {
			return errDown
		}
		return nil
	}
	_, err := s.Create(acting("acme"), &CreateRequest{Name: "c"})
	wantAs[*StoreError](t, "Create by an unreadable caller", err)
	_, err = s.List(acting("acme"), &ListRequest{})
	wantAs[*StoreError](t, "List by an unreadable caller", err)
	_, err = plain.GetByName(in("acme"), "c")
	wantAs[*NotFoundError](t, "the refused create", err)
	if len(log.events) != n {
		t.Fatalf("a refused verb was audited: %+v", log.events[n:])
	}
}

func TestSubjectResolver(t *testing.T) {
	if NewSubjectResolver(nil) != nil {
		t.Fatal("NewSubjectResolver(nil) must be nil")
	}
	kv, s := newFault(t)
	p := mustCreate(t, s, in("acme"), "a")
	r := NewSubjectResolver(s)
	resolve := func(tenantID, name string, want abac.ServiceRecord) {
		t.Helper()
		// The call's own tenant is another one: the subject's decides.
		if got, err := r.ResolveService(in("target"), tenantID, name); err != nil || got != want {
			t.Fatalf("ResolveService(%s, %s) = %+v, %v, want %+v", tenantID, name, got, err, want)
		}
	}
	resolve("acme", "a", abac.ServiceRecord{ID: p.ID, Active: true})
	resolve("target", "a", abac.ServiceRecord{})
	resolve("acme", "ghost", abac.ServiceRecord{})
	resolve("acme", "not/a/name", abac.ServiceRecord{})
	if _, err := s.Disable(in("acme"), p.ID); err != nil {
		t.Fatal(err)
	}
	resolve("acme", "a", abac.ServiceRecord{ID: p.ID})
	// A deleted one keeps its identifier for a deny and is never active.
	if _, err := s.Delete(in("acme"), p.ID); err != nil {
		t.Fatal(err)
	}
	resolve("acme", "a", abac.ServiceRecord{ID: p.ID})
	resolve("target", "a", abac.ServiceRecord{})
	next := mustCreate(t, s, in("acme"), "a")
	resolve("acme", "a", abac.ServiceRecord{ID: next.ID, Active: true})
	kv.get = func(string) error { return errDown }
	if _, err := r.ResolveService(in("acme"), "acme", "a"); !errors.Is(err, errDown) {
		t.Fatalf("ResolveService with the store down = %v, want its error", err)
	}
}

func TestErrorTexts(t *testing.T) {
	for want, err := range map[string]error{
		`serviceprincipal: not found: "x"`:                  &NotFoundError{Ref: "x"},
		`serviceprincipal: "x" ("n") is deleted`:            &DeletedError{ID: "x", Name: "n"},
		`serviceprincipal: name "n" is taken in tenant "t"`: &NameTakenError{Name: "n", TenantID: "t"},
		`serviceprincipal: concurrent change of "x"`:        &ConflictError{ID: "x"},
		`serviceprincipal: invalid name: must not be empty`: &ValidationError{Field: "name", Reason: "must not be empty"},
		`serviceprincipal: get: record lookup: store down`:  &StoreError{Op: "get", Detail: "record lookup", Err: errDown},
	} {
		if err.Error() != want {
			t.Errorf("Error() = %q, want %q", err, want)
		}
	}
}

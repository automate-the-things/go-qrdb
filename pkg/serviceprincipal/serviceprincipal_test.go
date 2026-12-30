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
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var errDown = errors.New("store down")

// faultKV fails or alters chosen calls of a memory store. A hook that returns
// false leaves the call to the store.
type faultKV struct {
	*kvstore.MemoryKVStore
	get  func(key string) error
	put  func(key string) (bool, error)
	del  func(key string) (bool, error)
	swap func(key string) (bool, error)
	scan error
}

func (f *faultKV) Get(ctx context.Context, key string) ([]byte, error) {
	if f.get != nil {
		if err := f.get(key); err != nil {
			return nil, err
		}
	}
	return f.MemoryKVStore.Get(ctx, key)
}

func (f *faultKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if f.put != nil {
		if hit, err := f.put(key); hit {
			return false, err
		}
	}
	return f.MemoryKVStore.PutIfAbsent(ctx, key, value)
}

func (f *faultKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if f.del != nil {
		if hit, err := f.del(key); hit {
			return false, err
		}
	}
	return f.MemoryKVStore.CompareAndDelete(ctx, key, expected)
}

func (f *faultKV) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if f.swap != nil {
		if hit, err := f.swap(key); hit {
			return false, err
		}
	}
	return f.MemoryKVStore.CompareAndSwap(ctx, key, expected, next)
}

func (f *faultKV) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	if f.scan != nil {
		return f.scan
	}
	return f.MemoryKVStore.Scan(ctx, prefix, fn)
}

func newFault(t *testing.T) (*faultKV, Store) {
	t.Helper()
	kv := &faultKV{MemoryKVStore: kvstore.NewMemoryKVStore()}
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
	if err != nil || !reflect.DeepEqual(got, p) {
		t.Fatalf("Get = %+v, %v, want %+v", got, err, p)
	}
	off, err := s.Disable(ctx, p.ID)
	if err != nil || off.State != StateDisabled || off.Active() || off.UpdatedAt.Before(p.UpdatedAt) {
		t.Fatalf("Disable = %+v, %v", off, err)
	}
	again, err := s.Disable(ctx, p.ID)
	if err != nil || !reflect.DeepEqual(again, off) {
		t.Fatalf("second Disable = %+v, %v, want no change", again, err)
	}
	if got, err := s.GetByName(ctx, "billing"); err != nil || got.State != StateDisabled {
		t.Fatalf("GetByName after disable = %+v, %v", got, err)
	}
	if gone, err := s.Delete(ctx, p.ID); err != nil || gone.ID != p.ID {
		t.Fatalf("Delete = %+v, %v", gone, err)
	}
	_, err = s.Get(ctx, p.ID)
	wantAs[*NotFoundError](t, "Get after delete", err)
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
	s, err := NewStore(kvstore.NewMemoryKVStore(), WithFeatureGate(func() error { return gate }))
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

func TestCreateFailureReleasesTheName(t *testing.T) {
	for _, prefix := range []string{keyPrefixPrimary, keyPrefixName} {
		kv, s := newFault(t)
		kv.put = func(key string) (bool, error) { return strings.HasPrefix(key, prefix), errDown }
		_, err := s.Create(in("acme"), &CreateRequest{Name: "a"})
		wantAs[*StoreError](t, "Create", err)
		if !errors.Is(err, errDown) {
			t.Fatalf("Create = %v, want the store's error wrapped", err)
		}
		kv.put = nil
		mustCreate(t, s, in("acme"), "a")
	}
	// An identifier already held refuses the create and frees the name.
	kv, s := newFault(t)
	kv.put = func(key string) (bool, error) { return strings.HasPrefix(key, keyPrefixPrimary), nil }
	_, err := s.Create(in("acme"), &CreateRequest{Name: "a"})
	wantAs[*ConflictError](t, "Create on a held identifier", err)
	kv.put = nil
	mustCreate(t, s, in("acme"), "a")
}

func TestCreateKeepsTheNameOfARecordItCouldNotRemove(t *testing.T) {
	kv, s := newFault(t)
	kv.put = func(key string) (bool, error) { return strings.HasPrefix(key, keyPrefixPrimary), errDown }
	kv.del = func(string) (bool, error) { return true, errDown }
	_, err := s.Create(in("acme"), &CreateRequest{Name: "a"})
	wantAs[*StoreError](t, "Create", err)
	kv.put, kv.del = nil, nil
	_, err = s.Create(in("acme"), &CreateRequest{Name: "a"})
	wantAs[*NameTakenError](t, "Create after an unknown outcome", err)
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
	for _, prefix := range []string{keyPrefixName, keyPrefixPrimary} {
		kv.del = func(key string) (bool, error) { return strings.HasPrefix(key, prefix), errDown }
		_, err = s.Delete(ctx, p.ID)
		check("Delete", err)
	}
	// Every interrupted delete is finished by a retry.
	kv.del = nil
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
	kv.del = func(key string) (bool, error) { return strings.HasPrefix(key, keyPrefixPrimary), nil }
	_, err = s.Delete(ctx, p.ID)
	wantAs[*ConflictError](t, "Delete that always loses", err)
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
	if _, err := NewStore(plainKV{kvstore.NewMemoryKVStore()}); !errors.Is(err, ErrStoreNotAtomic) {
		t.Fatalf("NewStore(not atomic) = %v", err)
	}
	_, err = NewRoutingStore(nil)
	wantAs[*StoreError](t, "NewRoutingStore(nil)", err)
}

func TestRouting(t *testing.T) {
	own := kvstore.NewMemoryKVStore()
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

// recorder keeps the events it is given, or refuses each with err.
type recorder struct {
	audit.AuditLogger
	events []audit.AuditEvent
	err    error
}

func (r *recorder) Emit(_ context.Context, ev audit.AuditEvent) error {
	if r.err != nil {
		return r.err
	}
	r.events = append(r.events, ev)
	return nil
}

// done returns the events of the verbs that were done.
func (r *recorder) done() []audit.AuditEvent {
	return slices.DeleteFunc(slices.Clone(r.events), func(ev audit.AuditEvent) bool { return ev.Outcome != audit.OutcomeSuccess })
}

// outcomes returns each event as "action outcome".
func (r *recorder) outcomes() []string {
	var out []string
	for _, ev := range r.events {
		out = append(out, ev.Action+" "+ev.Outcome)
	}
	return out
}

func TestAudit(t *testing.T) {
	kv, plain := newFault(t)
	if WithAudit(nil, &recorder{}, audit.FailClosed) != nil {
		t.Fatal("WithAudit without a store must return none")
	}
	log := &recorder{}
	s := WithAudit(plain, log, audit.FailClosed)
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
	// Each change is on record before it is made, and once more when it is.
	pending := []string{
		AuditActionCreate + " permitted", AuditActionCreate + " success",
		AuditActionRead + " success", AuditActionRead + " success", AuditActionList + " success",
		AuditActionDisable + " permitted", AuditActionDisable + " success",
		AuditActionDelete + " permitted", AuditActionDelete + " success",
	}
	if got := log.outcomes(); !slices.Equal(got, pending) {
		t.Fatalf("events = %q, want %q", got, pending)
	}
	for i, ev := range log.done() {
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
	if got, last := log.done(), log.events[len(log.events)-1]; len(got) != len(want) || last.Outcome != "failure:refused" {
		t.Fatalf("a failed verb was audited as done: %+v, last %+v", got[len(want):], last)
	}
	// A store that cannot say whether it wrote is not recorded as a refusal.
	q := mustCreate(t, s, ctx, "b")
	kv.swap = func(string) (bool, error) { return true, errDown }
	if _, err := s.Disable(ctx, q.ID); !errors.Is(err, errDown) {
		t.Fatalf("Disable with the store down = %v, want its error", err)
	}
	if last := log.events[len(log.events)-1]; last.Outcome != "failure:outcome-unknown" {
		t.Fatalf("last event = %+v, want outcome-unknown", last)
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
	kv.get = func(string) error { return errDown }
	if _, err := r.ResolveService(in("acme"), "acme", "a"); !errors.Is(err, errDown) {
		t.Fatalf("ResolveService with the store down = %v, want its error", err)
	}
}

func TestErrorTexts(t *testing.T) {
	for want, err := range map[string]error{
		`serviceprincipal: not found: "x"`:                  &NotFoundError{Ref: "x"},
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

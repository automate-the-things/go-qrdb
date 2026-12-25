// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package trusteddomain

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/domainname"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// refusals are every typed refusal of the store, its name form included.
var refusals = []error{
	domainname.ErrNotDNSName, domainname.ErrWildcard, domainname.ErrTopLevelDomain,
	ErrTenantRequired, ErrHeldByAnotherTenant, ErrNotFound, ErrContended, ErrUnknownVersion, ErrCorruptRecord,
}

// requireRefusal fails unless err is want, no other refusal and no store
// failure.
func requireRefusal(t *testing.T, what string, err, want error) {
	t.Helper()
	for _, refusal := range refusals {
		if got := errors.Is(err, refusal); got != (refusal == want) {
			t.Errorf("%s = %v: is %q = %v, want only %q", what, err, refusal, got, want)
		}
	}
	var failed *StoreError
	if errors.As(err, &failed) {
		t.Errorf("%s = %v, want a refusal and not a store failure", what, err)
	}
}

// requireStoreError fails unless err is a *StoreError of op that wraps cause
// and is no refusal.
func requireStoreError(t *testing.T, what string, err error, op string, cause error) {
	t.Helper()
	var failed *StoreError
	if !errors.As(err, &failed) || failed.Op != op || !errors.Is(err, cause) || !strings.Contains(err.Error(), op) {
		t.Errorf("%s = %v, want a *StoreError of %q wrapping %v", what, err, op, cause)
	}
	for _, refusal := range refusals {
		if errors.Is(err, refusal) {
			t.Errorf("%s = %v is the refusal %q, want a store failure only", what, err, refusal)
		}
	}
}

func mustSet(t *testing.T, s *Store, tenantID, name string) {
	t.Helper()
	if _, err := s.Set(context.Background(), tenantID, name); err != nil {
		t.Fatalf("Set(%s, %s): %v", tenantID, name, err)
	}
}

// faultStore is a memory store that runs a hook before a call; a hook's error
// is the call's answer.
type faultStore struct {
	*kvstore.MemoryKVStore
	beforeGet, beforePut, beforeDelete, beforeScan func(key string) error
}

func newFaultStore() *faultStore { return &faultStore{MemoryKVStore: kvstore.NewMemoryKVStore()} }

func run(hook func(string) error, key string) error {
	if hook == nil {
		return nil
	}
	return hook(key)
}

func (f *faultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := run(f.beforeGet, key); err != nil {
		return nil, err
	}
	return f.MemoryKVStore.Get(ctx, key)
}

func (f *faultStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := run(f.beforePut, key); err != nil {
		return false, err
	}
	return f.MemoryKVStore.PutIfAbsent(ctx, key, value)
}

func (f *faultStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if err := run(f.beforeDelete, key); err != nil {
		return false, err
	}
	return f.MemoryKVStore.CompareAndDelete(ctx, key, expected)
}

func (f *faultStore) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	if err := run(f.beforeScan, prefix); err != nil {
		return err
	}
	return f.MemoryKVStore.Scan(ctx, prefix, fn)
}

func TestSet_OneNameInEveryForm(t *testing.T) {
	ctx := context.Background()
	s := New(kvstore.NewMemoryKVStore())
	want := Entry{Name: "xn--bcher-kva.example", TenantID: "acme"}
	forms := []string{"bücher.example", "BÜCHER.example.", "bu\u0308cher.example", "XN--BCHER-KVA.example"}
	for _, form := range forms {
		if got, err := s.Set(ctx, "acme", form); err != nil || got != want {
			t.Errorf("Set(acme, %q) = %v, %v; want %v", form, got, err, want)
		}
		_, err := s.Set(ctx, "globex", form)
		requireRefusal(t, "Set(globex, "+form+")", err, ErrHeldByAnotherTenant)
		if strings.Contains(err.Error(), "acme") {
			t.Errorf("the refusal names the tenant that holds the domain: %v", err)
		}
		if got, err := s.Get(ctx, form); err != nil || got != want {
			t.Errorf("Get(%q) = %v, %v; want %v", form, got, err, want)
		}
	}
	if got, err := s.List(ctx, "acme"); err != nil || !slices.Equal(got, []Entry{want}) {
		t.Errorf("List(acme) = %v, %v; want one entry", got, err)
	}
}

func TestSet_Refusals(t *testing.T) {
	ctx := context.Background()
	kv := kvstore.NewMemoryKVStore()
	s := New(kv)
	for name, want := range map[string]error{
		"com": domainname.ErrTopLevelDomain, "internal": domainname.ErrTopLevelDomain, "co.uk": domainname.ErrTopLevelDomain,
		"*.acme.com": domainname.ErrWildcard, "": domainname.ErrNotDNSName, "a_b.acme.com": domainname.ErrNotDNSName,
	} {
		_, err := s.Set(ctx, "acme", name)
		requireRefusal(t, "Set("+name+")", err, want)
	}
	_, err := s.Set(ctx, "", "acme.com")
	requireRefusal(t, "Set without a tenant", err, ErrTenantRequired)
	if keys, err := kv.List(ctx, ""); err != nil || len(keys) != 0 {
		t.Errorf("the refused calls stored %v, %v", keys, err)
	}
	for _, name := range []string{"github.io", "corp.example"} {
		mustSet(t, s, "acme", name)
	}
}

// TestSet_OneWinner races tenants for one name. The holder read back must be
// the one caller that was told it won.
func TestSet_OneWinner(t *testing.T) {
	ctx := context.Background()
	for range 50 {
		s := New(kvstore.NewMemoryKVStore())
		tenants := []string{"acme", "globex", "initech", "umbrella"}
		errs := make([]error, len(tenants))
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i, id := range tenants {
			wg.Go(func() {
				<-start
				_, errs[i] = s.Set(ctx, id, "acme.com")
			})
		}
		close(start)
		wg.Wait()
		var winners []string
		for i, err := range errs {
			if err == nil {
				winners = append(winners, tenants[i])
				continue
			}
			requireRefusal(t, "the losing Set", err, ErrHeldByAnotherTenant)
		}
		got, err := s.Get(ctx, "acme.com")
		if err != nil || len(winners) != 1 || got.TenantID != winners[0] {
			t.Fatalf("winners %v, stored %v, %v; want one winner, stored", winners, got, err)
		}
	}
}

func TestSet_StoreFailureIsNeverAnUnownedName(t *testing.T) {
	ctx := context.Background()
	down := errors.New("no leader")
	kv := newFaultStore()
	s := New(kv)

	kv.beforePut = func(string) error { return down }
	_, err := s.Set(ctx, "acme", "acme.com")
	requireStoreError(t, "Set with a failing write", err, "set", down)
	kv.beforePut = nil

	mustSet(t, s, "acme", "acme.com")
	kv.beforeGet = func(string) error { return down }
	for _, tenantID := range []string{"acme", "globex"} {
		_, err := s.Set(ctx, tenantID, "acme.com")
		requireStoreError(t, "Set by "+tenantID+" with a failing read", err, "get", down)
	}
	kv.beforeGet = nil
	if got, err := s.Get(ctx, "acme.com"); err != nil || got.TenantID != "acme" {
		t.Errorf("after the failures the name is %v, %v; want still acme's", got, err)
	}
}

// TestSet_NameFreedMeanwhile frees the name between the declined write and the
// read: the call starts over, and gives up when that never ends.
func TestSet_NameFreedMeanwhile(t *testing.T) {
	ctx := context.Background()
	kv := newFaultStore()
	s := New(kv)
	mustSet(t, s, "globex", "acme.com")
	kv.beforeGet = func(key string) error { return kv.Delete(ctx, key) }
	if got, err := s.Set(ctx, "acme", "acme.com"); err != nil || got.TenantID != "acme" {
		t.Fatalf("Set after the name was freed = %v, %v; want acme's", got, err)
	}

	attempts := 0
	kv.beforePut = func(key string) error {
		attempts++
		return kv.Put(ctx, key, []byte("another writer"))
	}
	_, err := s.Set(ctx, "acme", "acme.com")
	requireRefusal(t, "Set of a name that keeps changing", err, ErrContended)
	if attempts != maxAttempts {
		t.Errorf("Set tried %d times, want %d", attempts, maxAttempts)
	}
}

func TestRemove(t *testing.T) {
	ctx := context.Background()
	s := New(kvstore.NewMemoryKVStore())
	mustSet(t, s, "acme", "acme.com")

	requireRefusal(t, "Remove by another tenant", s.Remove(ctx, "globex", "acme.com"), ErrHeldByAnotherTenant)
	requireRefusal(t, "Remove without a tenant", s.Remove(ctx, "", "acme.com"), ErrTenantRequired)
	requireRefusal(t, "Remove of a wildcard", s.Remove(ctx, "acme", "*.acme.com"), domainname.ErrWildcard)
	requireRefusal(t, "Remove of a name under the entry", s.Remove(ctx, "acme", "eng.acme.com"), ErrNotFound)
	if got, err := s.Get(ctx, "acme.com"); err != nil || got.TenantID != "acme" {
		t.Fatalf("after the refusals the name is %v, %v; want still acme's", got, err)
	}

	if err := s.Remove(ctx, "acme", "ACME.com."); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	requireRefusal(t, "a second Remove", s.Remove(ctx, "acme", "acme.com"), ErrNotFound)
	mustSet(t, s, "globex", "acme.com")
}

// TestRemove_NameChangedHands gives the name to another tenant between
// Remove's read and its delete: the new holder keeps it.
func TestRemove_NameChangedHands(t *testing.T) {
	ctx := context.Background()
	kv := newFaultStore()
	s := New(kv)
	mustSet(t, s, "acme", "acme.com")
	kv.beforeDelete = func(key string) error {
		if err := kv.Delete(ctx, key); err != nil {
			return err
		}
		_, err := s.Set(ctx, "globex", "acme.com")
		return err
	}
	requireRefusal(t, "Remove of a name that changed hands", s.Remove(ctx, "acme", "acme.com"), ErrHeldByAnotherTenant)
	if got, err := s.Get(ctx, "acme.com"); err != nil || got.TenantID != "globex" {
		t.Errorf("the name is %v, %v; want globex's", got, err)
	}
}

func TestRemove_StoreFailures(t *testing.T) {
	ctx := context.Background()
	down := errors.New("no leader")
	kv := newFaultStore()
	s := New(kv)
	mustSet(t, s, "acme", "acme.com")

	kv.beforeGet = func(string) error { return down }
	requireStoreError(t, "Remove with a failing read", s.Remove(ctx, "acme", "acme.com"), "get", down)
	kv.beforeGet = nil

	kv.beforeDelete = func(string) error { return down }
	requireStoreError(t, "Remove with a failing delete", s.Remove(ctx, "acme", "acme.com"), "remove", down)

	// The same record in other bytes on every attempt: the delete never meets
	// what was read.
	attempts := 0
	kv.beforeDelete = func(key string) error {
		attempts++
		value, err := kv.MemoryKVStore.Get(ctx, key)
		if err != nil {
			return err
		}
		return kv.Put(ctx, key, append(value, ' '))
	}
	requireRefusal(t, "Remove of a record that keeps changing", s.Remove(ctx, "acme", "acme.com"), ErrContended)
	if attempts != maxAttempts {
		t.Errorf("Remove tried %d times, want %d", attempts, maxAttempts)
	}
}

func TestMatch_LongestName(t *testing.T) {
	ctx := context.Background()
	s := New(kvstore.NewMemoryKVStore())
	mustSet(t, s, "acme", "acme.com")
	mustSet(t, s, "globex", "eng.acme.com")
	for name, want := range map[string]Entry{
		"acme.com":              {Name: "acme.com", TenantID: "acme"},
		"WWW.Acme.com.":         {Name: "acme.com", TenantID: "acme"},
		"myeng.acme.com":        {Name: "acme.com", TenantID: "acme"},
		"eng.acme.com":          {Name: "eng.acme.com", TenantID: "globex"},
		"a.b.eng.acme.com":      {Name: "eng.acme.com", TenantID: "globex"},
		"eng.acme.com.acme.com": {Name: "acme.com", TenantID: "acme"},
	} {
		if got, err := s.Match(ctx, name); err != nil || got != want {
			t.Errorf("Match(%q) = %v, %v; want %v", name, got, err, want)
		}
	}
	for _, name := range []string{"notacme.com", "acme.com.example", "com", "acme.org"} {
		_, err := s.Match(ctx, name)
		requireRefusal(t, "Match("+name+")", err, ErrNotFound)
	}
	_, err := s.Match(ctx, "not a name")
	requireRefusal(t, "Match of no DNS name", err, domainname.ErrNotDNSName)
	_, err = s.Get(ctx, "*.acme.com")
	requireRefusal(t, "Get of a wildcard", err, domainname.ErrWildcard)
	_, err = s.Get(ctx, "www.acme.com")
	requireRefusal(t, "Get of a name under an entry", err, ErrNotFound)
}

// TestMatch_UnreadableLongerName must not answer with the shorter name's
// tenant.
func TestMatch_UnreadableLongerName(t *testing.T) {
	ctx := context.Background()
	down := errors.New("no leader")
	kv := newFaultStore()
	s := New(kv)
	mustSet(t, s, "acme", "acme.com")

	kv.beforeGet = func(key string) error {
		if key == keyPrefix+"eng.acme.com" {
			return down
		}
		return nil
	}
	got, err := s.Match(ctx, "www.eng.acme.com")
	requireStoreError(t, "Match under an unreadable name", err, "get", down)
	if got != (Entry{}) {
		t.Errorf("Match answered %v beside its error", got)
	}
	kv.beforeGet = nil

	if err := kv.Put(ctx, keyPrefix+"eng.acme.com", []byte(`{"version":2}`)); err != nil {
		t.Fatal(err)
	}
	_, err = s.Match(ctx, "www.eng.acme.com")
	requireRefusal(t, "Match under a record of an unknown version", err, ErrUnknownVersion)
}

func TestList(t *testing.T) {
	ctx := context.Background()
	kv := newFaultStore()
	s := New(kv)
	// A tenant's own record beside the entries must not show up in them.
	if err := kv.Put(ctx, "__sys:tenants/acme", []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	mustSet(t, s, "acme", "www.acme.com")
	mustSet(t, s, "globex", "globex.com")
	mustSet(t, s, "acme", "acme.com")
	want := []Entry{{Name: "acme.com", TenantID: "acme"}, {Name: "www.acme.com", TenantID: "acme"}}
	if got, err := s.List(ctx, "acme"); err != nil || !slices.Equal(got, want) {
		t.Errorf("List(acme) = %v, %v; want %v", got, err, want)
	}
	if got, err := s.List(ctx, "initech"); err != nil || len(got) != 0 {
		t.Errorf("List(initech) = %v, %v; want none", got, err)
	}
	if keys, err := kv.List(ctx, "__sys:tenants/"); err != nil || len(keys) != 1 {
		t.Errorf("a scan of the tenant records meets %v, %v; want the tenant's record only", keys, err)
	}
	_, err := s.List(ctx, "")
	requireRefusal(t, "List without a tenant", err, ErrTenantRequired)

	down := errors.New("no leader")
	kv.beforeScan = func(string) error { return down }
	_, err = s.List(ctx, "acme")
	requireStoreError(t, "List with a failing scan", err, "list", down)
}

// TestStoredRecordRefused reads records this build cannot vouch for: each call
// refuses, and none overwrites or deletes the record.
func TestStoredRecordRefused(t *testing.T) {
	ctx := context.Background()
	for value, want := range map[string]error{
		`{"version":2,"name":"acme.com","tenant_id":"acme"}`:                  ErrUnknownVersion,
		`{"name":"acme.com","tenant_id":"acme"}`:                              ErrUnknownVersion,
		`{"version":1,"name":"acme.com","tenant_id":"acme","suspended":true}`: ErrCorruptRecord,
		`{"version":1,"name":"globex.com","tenant_id":"acme"}`:                ErrCorruptRecord,
		`{"version":1,"name":"acme.com"}`:                                     ErrCorruptRecord,
		`not json`:                                                            ErrCorruptRecord,
		``:                                                                    ErrCorruptRecord,
	} {
		kv := kvstore.NewMemoryKVStore()
		s := New(kv)
		if err := kv.Put(ctx, keyPrefix+"acme.com", []byte(value)); err != nil {
			t.Fatal(err)
		}
		_, err := s.Set(ctx, "acme", "acme.com")
		requireRefusal(t, "Set over "+value, err, want)
		requireRefusal(t, "Remove of "+value, s.Remove(ctx, "acme", "acme.com"), want)
		_, err = s.Get(ctx, "acme.com")
		requireRefusal(t, "Get of "+value, err, want)
		_, err = s.List(ctx, "acme")
		requireRefusal(t, "List with "+value, err, want)
		if got, err := kv.Get(ctx, keyPrefix+"acme.com"); err != nil || string(got) != value {
			t.Errorf("the record %q became %q, %v", value, got, err)
		}
	}
}

// TestNameThatBecameATopLevelDomain stores names this build's public suffix
// list refuses, as an earlier build may have: they are found and removed, and
// not set again.
func TestNameThatBecameATopLevelDomain(t *testing.T) {
	ctx := context.Background()
	for normal, form := range map[string]string{"co.uk": "CO.uk.", "sch.uk": "sch.uk", "xn--55qx5d.cn": "公司.cn"} {
		kv := kvstore.NewMemoryKVStore()
		s := New(kv)
		if err := kv.Put(ctx, keyPrefix+normal, []byte(`{"version":1,"name":"`+normal+`","tenant_id":"acme"}`)); err != nil {
			t.Fatal(err)
		}
		_, err := s.Set(ctx, "acme", form)
		requireRefusal(t, "Set("+form+")", err, domainname.ErrTopLevelDomain)
		want := Entry{Name: normal, TenantID: "acme"}
		if got, err := s.Get(ctx, form); err != nil || got != want {
			t.Errorf("Get(%q) = %v, %v; want %v", form, got, err, want)
		}
		if got, err := s.Match(ctx, "www."+form); err != nil || got != want {
			t.Errorf("Match(www.%s) = %v, %v; want %v", form, got, err, want)
		}
		if err := s.Remove(ctx, "acme", form); err != nil {
			t.Errorf("Remove(%q): %v", form, err)
		}
	}
}

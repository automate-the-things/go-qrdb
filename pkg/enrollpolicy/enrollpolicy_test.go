// Copyright (c) 2026 Jeremy Hahn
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

package enrollpolicy

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// mapResolver resolves each tenant to its own store, as the routed resolver
// does for barrier-isolated tenants (each tenant's home store).
type mapResolver struct {
	stores map[string]kvstore.KVStore
	err    error
}

func (r *mapResolver) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	if r.err != nil {
		return nil, r.err
	}
	kv, ok := r.stores[tenantID]
	if !ok {
		return nil, errors.New("no store for tenant")
	}
	return kv, nil
}

type lookup map[string]bool

func (l lookup) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	if !l[id] {
		return nil, tenant.ErrTenantNotFound
	}
	return &tenant.TenantInfo{ID: id}, nil
}

// recorder captures audit events; the embedded nil AuditLogger is never
// reached because the service calls only Emit.
type recorder struct {
	audit.AuditLogger
	mu     sync.Mutex
	events []audit.AuditEvent
}

func (r *recorder) Emit(_ context.Context, ev audit.AuditEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev)
	return nil
}

// failPut fails every Put.
type failPut struct{ kvstore.KVStore }

func (failPut) Put(context.Context, string, []byte) error { return errors.New("disk full") }

// failGet fails every Get.
type failGet struct{ kvstore.KVStore }

func (failGet) Get(context.Context, string) ([]byte, error) { return nil, errors.New("io error") }

// nilStore resolves every tenant to no store and no error.
type nilStore struct{}

func (nilStore) Resolve(context.Context, string) (kvstore.KVStore, error) { return nil, nil }

// nilInfo finds every tenant but answers no record.
type nilInfo struct{}

func (nilInfo) GetTenant(context.Context, string) (*tenant.TenantInfo, error) { return nil, nil }

var fixed = time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

func newSvc(t *testing.T, stores map[string]kvstore.KVStore, rec *recorder) *Service {
	t.Helper()
	known := lookup{}
	for id := range stores {
		known[id] = true
	}
	svc, err := NewService(&mapResolver{stores: stores}, known, WithAuditLogger(rec), WithClock(func() time.Time { return fixed }))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return svc
}

func adminCtx(tenantID string) context.Context {
	return auth.WithIdentity(context.Background(), &auth.Identity{Subject: "admin-1", TenantID: tenantID})
}

func TestGet_DefaultIsRequired(t *testing.T) {
	svc := newSvc(t, map[string]kvstore.KVStore{"acme": kvstore.NewMemoryKVStore()}, &recorder{})
	got, err := svc.Get(context.Background(), "acme")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !got.EKRequired || got.Set || got.TenantID != "acme" {
		t.Fatalf("default setting = %+v, want ek_required true, not set", got)
	}
}

func TestSetEKRequired_ReadBackAndAudited(t *testing.T) {
	rec := &recorder{}
	acme := kvstore.NewMemoryKVStore()
	svc := newSvc(t, map[string]kvstore.KVStore{"acme": acme}, rec)
	ctx := adminCtx("acme")

	set, err := svc.SetEKRequired(ctx, "acme", false)
	if err != nil {
		t.Fatalf("SetEKRequired: %v", err)
	}
	if set.EKRequired || !set.Set || set.UpdatedBy != "admin-1" || !set.UpdatedAt.Equal(fixed) {
		t.Fatalf("set result = %+v", set)
	}
	got, err := svc.Get(ctx, "acme")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.EKRequired || !got.Set || got.UpdatedBy != "admin-1" || !got.UpdatedAt.Equal(fixed) {
		t.Fatalf("read back = %+v, want ek_required false set by admin-1", got)
	}

	if len(rec.events) != 1 {
		t.Fatalf("audit events = %d, want 1", len(rec.events))
	}
	ev := rec.events[0]
	if ev.TenantID != "acme" || ev.Actor != "admin-1" || ev.Action != AuditActionSet || ev.Resource != AuditResource || ev.Outcome != audit.OutcomeSuccess {
		t.Fatalf("audit event = %+v", ev)
	}
	if ev.Attributes["previous"] != true || ev.Attributes["value"] != false || ev.Attributes["setting"] != SettingEKRequired {
		t.Fatalf("audit attributes = %v", ev.Attributes)
	}

	// Setting it back to true is a second audited change.
	if _, err := svc.SetEKRequired(ctx, "acme", true); err != nil {
		t.Fatalf("SetEKRequired(true): %v", err)
	}
	if got, _ := svc.Get(ctx, "acme"); !got.EKRequired || !got.Set {
		t.Fatalf("after reset read back = %+v", got)
	}
	if len(rec.events) != 2 || rec.events[1].Attributes["previous"] != false {
		t.Fatalf("second audit event missing or wrong: %+v", rec.events)
	}
}

// TestSetEKRequired_StaysInTenantStore proves the record is written only to
// the store resolved for its tenant: another tenant's store (the shared
// store, or another strict tenant's home store) holds no copy, and the other
// tenant still reads the default.
func TestSetEKRequired_StaysInTenantStore(t *testing.T) {
	strict := kvstore.NewMemoryKVStore()
	other := kvstore.NewMemoryKVStore()
	svc := newSvc(t, map[string]kvstore.KVStore{"strict": strict, "other": other}, &recorder{})
	ctx := context.Background()

	if _, err := svc.SetEKRequired(ctx, "strict", false); err != nil {
		t.Fatalf("SetEKRequired: %v", err)
	}
	if ok, err := strict.Exists(ctx, key("strict")); err != nil || !ok {
		t.Fatalf("strict tenant's store lacks the record: ok=%v err=%v", ok, err)
	}
	keys, err := other.List(ctx, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(keys) != 0 {
		t.Fatalf("other tenant's store holds %v, want nothing", keys)
	}
	if got, err := svc.Get(ctx, "other"); err != nil || !got.EKRequired || got.Set {
		t.Fatalf("other tenant reads %+v (err %v), want the default", got, err)
	}
}

func TestRefusals(t *testing.T) {
	acme := kvstore.NewMemoryKVStore()
	rec := &recorder{}
	svc := newSvc(t, map[string]kvstore.KVStore{"acme": acme}, rec)
	ctx := context.Background()

	t.Run("empty tenant", func(t *testing.T) {
		if _, err := svc.Get(ctx, " "); !errors.Is(err, ErrInvalidTenantID) {
			t.Fatalf("Get err = %v, want ErrInvalidTenantID", err)
		}
		if _, err := svc.SetEKRequired(ctx, "", false); !errors.Is(err, ErrInvalidTenantID) {
			t.Fatalf("Set err = %v, want ErrInvalidTenantID", err)
		}
	})
	t.Run("unknown tenant", func(t *testing.T) {
		if _, err := svc.Get(ctx, "ghost"); !errors.Is(err, tenant.ErrTenantNotFound) {
			t.Fatalf("Get err = %v, want ErrTenantNotFound", err)
		}
		if _, err := svc.SetEKRequired(ctx, "ghost", false); !errors.Is(err, tenant.ErrTenantNotFound) {
			t.Fatalf("Set err = %v, want ErrTenantNotFound", err)
		}
	})
	t.Run("sealed tenant", func(t *testing.T) {
		sealed, err := NewService(&mapResolver{err: tenant.ErrTenantSealed}, lookup{"acme": true})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sealed.Get(ctx, "acme"); !errors.Is(err, tenant.ErrTenantSealed) {
			t.Fatalf("Get err = %v, want ErrTenantSealed", err)
		}
		if _, err := sealed.SetEKRequired(ctx, "acme", false); !errors.Is(err, tenant.ErrTenantSealed) {
			t.Fatalf("Set err = %v, want ErrTenantSealed", err)
		}
	})
	t.Run("unreadable record", func(t *testing.T) {
		if err := acme.Put(ctx, key("acme"), []byte("{not json")); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = acme.Delete(ctx, key("acme")) })
		var e *Error
		if _, err := svc.Get(ctx, "acme"); !errors.As(err, &e) || e.Op != "get" || e.TenantID != "acme" {
			t.Fatalf("Get err = %v, want a get *Error for acme", err)
		}
		if _, err := svc.SetEKRequired(ctx, "acme", false); err == nil {
			t.Fatal("Set over an unreadable record succeeded")
		}
	})
	t.Run("write failure", func(t *testing.T) {
		before := len(rec.events)
		failing := newSvc(t, map[string]kvstore.KVStore{"acme": failPut{kvstore.NewMemoryKVStore()}}, rec)
		var e *Error
		if _, err := failing.SetEKRequired(ctx, "acme", false); !errors.As(err, &e) || e.Op != "set" {
			t.Fatalf("Set err = %v, want a set *Error", err)
		}
		if len(rec.events) != before {
			t.Fatal("a failed write was audited as a change")
		}
	})
	t.Run("unreadable store", func(t *testing.T) {
		broken := newSvc(t, map[string]kvstore.KVStore{"acme": failGet{kvstore.NewMemoryKVStore()}}, rec)
		var e *Error
		if _, err := broken.Get(ctx, "acme"); !errors.As(err, &e) || e.Op != "get" || e.TenantID != "acme" {
			t.Fatalf("Get err = %v, want a get *Error for acme", err)
		}
		if got := e.Error(); got != `enrollpolicy: get tenant "acme": read record: io error` {
			t.Fatalf("Error() = %q", got)
		}
		if _, err := broken.SetEKRequired(ctx, "acme", false); err == nil {
			t.Fatal("Set over an unreadable store succeeded")
		}
	})
	t.Run("resolver returns no store", func(t *testing.T) {
		none, err := NewService(nilStore{}, lookup{"acme": true})
		if err != nil {
			t.Fatal(err)
		}
		var e *Error
		if _, err := none.Get(ctx, "acme"); !errors.As(err, &e) || e.Op != "get" {
			t.Fatalf("Get err = %v, want a get *Error", err)
		}
		if _, err := none.SetEKRequired(ctx, "acme", false); err == nil {
			t.Fatal("Set without a store succeeded")
		}
	})
	t.Run("lookup returns no tenant", func(t *testing.T) {
		blank, err := NewService(&mapResolver{stores: map[string]kvstore.KVStore{"acme": acme}}, nilInfo{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := blank.Get(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
			t.Fatalf("Get err = %v, want ErrTenantNotFound", err)
		}
		if _, err := blank.SetEKRequired(ctx, "acme", false); !errors.Is(err, tenant.ErrTenantNotFound) {
			t.Fatalf("Set err = %v, want ErrTenantNotFound", err)
		}
	})
	if len(rec.events) != 0 {
		t.Fatalf("refused calls emitted audit events: %+v", rec.events)
	}
}

func TestNewService_RequiresDependencies(t *testing.T) {
	if _, err := NewService(nil, lookup{}); err == nil {
		t.Fatal("nil resolver accepted")
	}
	if _, err := NewService(&mapResolver{}, nil); err == nil {
		t.Fatal("nil lookup accepted")
	}
}

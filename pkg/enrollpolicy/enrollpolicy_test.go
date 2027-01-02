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

package enrollpolicy

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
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
	err    error // when set, every Emit fails with it
}

func (r *recorder) Emit(_ context.Context, ev audit.AuditEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return r.err
	}
	r.events = append(r.events, ev)
	return nil
}

// outcomes returns the recorded outcomes in order.
func (r *recorder) outcomes() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.events))
	for i, ev := range r.events {
		out[i] = ev.Outcome
	}
	return out
}

// failPut fails every write with err.
type failPut struct {
	kvstore.AtomicKVStore
	err error
}

func (f failPut) Put(context.Context, string, []byte) error { return f.err }

func (f failPut) PutIfAbsent(context.Context, string, []byte) (bool, error) { return false, f.err }

func (f failPut) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, f.err
}

// plainStore hides its store's conditional writes.
type plainStore struct{ kvstore.KVStore }

// racedStore runs race after each read, so another writer commits between a
// setter's read and its write.
type racedStore struct {
	kvstore.AtomicKVStore
	race func()
}

func (r *racedStore) Get(ctx context.Context, k string) ([]byte, error) {
	raw, err := r.AtomicKVStore.Get(ctx, k)
	r.race()
	return raw, err
}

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
	svc, err := NewService(&mapResolver{stores: stores}, known, nil, WithAuditLogger(rec), WithClock(func() time.Time { return fixed }))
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
	if got != (Setting{TenantID: "acme", EKRequired: true}) {
		t.Fatalf("default settings = %+v, want ek_required true and endorsement_enabled false, neither set", got)
	}
}

// Every record that names a setting reads: the one it does not name is its
// default and not set. The first is the form stored before
// endorsement_enabled existed.
func TestGet_StoredRecords(t *testing.T) {
	mem := kvstore.NewMemoryKVStore()
	svc := newSvc(t, map[string]kvstore.KVStore{"acme": mem}, &recorder{})
	ctx := context.Background()
	for _, tc := range []struct {
		name, raw string
		want      Setting
	}{
		{"older record", `{"ek_required":false,"updated_at":"2026-12-22T10:00:00Z","updated_by":"admin-1"}`,
			Setting{TenantID: "acme", Set: true, UpdatedAt: fixed, UpdatedBy: "admin-1"}},
		{"only endorsement_enabled", `{"endorsement_enabled":true,"updated_at":"2026-12-22T10:00:00Z"}`,
			Setting{TenantID: "acme", EKRequired: true, EndorsementEnabled: true, EndorsementEnabledSet: true, UpdatedAt: fixed}},
		{"endorsement_enabled stored false", `{"endorsement_enabled":false,"updated_at":"2026-12-22T10:00:00Z"}`,
			Setting{TenantID: "acme", EKRequired: true, EndorsementEnabledSet: true, UpdatedAt: fixed}},
		{"both", `{"ek_required":false,"endorsement_enabled":true,"updated_at":"2026-12-22T10:00:00Z"}`,
			Setting{TenantID: "acme", Set: true, EndorsementEnabled: true, EndorsementEnabledSet: true, UpdatedAt: fixed}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := mem.Put(ctx, key("acme"), []byte(tc.raw)); err != nil {
				t.Fatal(err)
			}
			if got, err := svc.Get(ctx, "acme"); err != nil || got != tc.want {
				t.Fatalf("Get over %s = %+v, %v, want %+v", tc.raw, got, err, tc.want)
			}
		})
	}
}

// auditedChange is what one audit record says of a change.
type auditedChange struct {
	outcome, setting             string
	previous, previousSet, value any
}

func (r *recorder) changes() []auditedChange {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]auditedChange, len(r.events))
	for i, ev := range r.events {
		setting, _ := ev.Attributes["setting"].(string)
		out[i] = auditedChange{ev.Outcome, setting, ev.Attributes["previous"], ev.Attributes["previous_set"], ev.Attributes["value"]}
	}
	return out
}

// A change stores the settings it names, audits each of them, and leaves the
// other, and whether it was set, as it is.
func TestSet_ChangesOnlyTheNamedSettings(t *testing.T) {
	rec := &recorder{}
	mem := kvstore.NewMemoryKVStore()
	svc := newSvc(t, map[string]kvstore.KVStore{"acme": mem}, rec)
	ctx := adminCtx("acme")
	yes, no := true, false
	const ek, endorse = SettingEKRequired, SettingEndorsementEnabled
	for _, step := range []struct {
		name    string
		change  Change
		want    Setting
		audited []auditedChange // each recorded as permitted, then as a success
		stored  string
	}{
		{"endorsement_enabled first", Change{EndorsementEnabled: &yes},
			Setting{EKRequired: true, EndorsementEnabled: true, EndorsementEnabledSet: true},
			[]auditedChange{{setting: endorse, previous: false, previousSet: false, value: true}},
			`{"endorsement_enabled":true,"updated_at":"2026-12-22T10:00:00Z","updated_by":"admin-1"}`},
		{"then ek_required", Change{EKRequired: &no},
			Setting{Set: true, EndorsementEnabled: true, EndorsementEnabledSet: true},
			[]auditedChange{{setting: ek, previous: true, previousSet: false, value: false}},
			`{"ek_required":false,"endorsement_enabled":true,"updated_at":"2026-12-22T10:00:00Z","updated_by":"admin-1"}`},
		{"endorsement_enabled off again", Change{EndorsementEnabled: &no},
			Setting{Set: true, EndorsementEnabledSet: true},
			[]auditedChange{{setting: endorse, previous: true, previousSet: true, value: false}},
			`{"ek_required":false,"endorsement_enabled":false,"updated_at":"2026-12-22T10:00:00Z","updated_by":"admin-1"}`},
		{"both at once", Change{EKRequired: &yes, EndorsementEnabled: &yes},
			Setting{EKRequired: true, Set: true, EndorsementEnabled: true, EndorsementEnabledSet: true},
			[]auditedChange{
				{setting: ek, previous: false, previousSet: true, value: true},
				{setting: endorse, previous: false, previousSet: true, value: true},
			},
			`{"ek_required":true,"endorsement_enabled":true,"updated_at":"2026-12-22T10:00:00Z","updated_by":"admin-1"}`},
	} {
		rec.events = nil
		step.want.TenantID, step.want.UpdatedAt, step.want.UpdatedBy = "acme", fixed, "admin-1"
		if got, err := svc.Set(ctx, "acme", step.change); err != nil || got != step.want {
			t.Fatalf("%s: Set = %+v, %v, want %+v", step.name, got, err, step.want)
		}
		if got, err := svc.Get(ctx, "acme"); err != nil || got != step.want {
			t.Fatalf("%s: read back %+v, %v, want %+v", step.name, got, err, step.want)
		}
		if raw, err := mem.Get(ctx, key("acme")); err != nil || string(raw) != step.stored {
			t.Fatalf("%s: stored %s, %v, want %s", step.name, raw, err, step.stored)
		}
		var want []auditedChange
		for _, outcome := range []string{audit.OutcomePermitted, audit.OutcomeSuccess} {
			for _, c := range step.audited {
				c.outcome = outcome
				want = append(want, c)
			}
		}
		if got := rec.changes(); !slices.Equal(got, want) {
			t.Fatalf("%s: audited %+v, want %+v", step.name, got, want)
		}
		for _, ev := range rec.events {
			if ev.Actor != "admin-1" || ev.TenantID != "acme" || ev.Action != AuditActionSet || ev.Resource != AuditResource {
				t.Fatalf("%s: audit event = %+v", step.name, ev)
			}
		}
	}
}

// A change that names no setting is refused before the tenant is looked up,
// and nothing is written or recorded.
func TestSet_NoSettingRefused(t *testing.T) {
	rec := &recorder{}
	mem := kvstore.NewMemoryKVStore()
	svc := newSvc(t, map[string]kvstore.KVStore{"acme": mem}, rec)
	if _, err := svc.Set(adminCtx("acme"), "acme", Change{}); !errors.Is(err, ErrNoSetting) {
		t.Fatalf("Set err = %v, want ErrNoSetting", err)
	}
	if ok, err := mem.Exists(context.Background(), key("acme")); err != nil || ok || len(rec.events) != 0 {
		t.Fatalf("a refused set left a record: ok=%v err=%v events=%+v", ok, err, rec.events)
	}
}

// While a member of the cluster may still drop endorsement_enabled from the
// record, a change that names it is refused whole: the record stays as it was
// and nothing is audited. Reads and changes of ek_required go on, and the
// setting is stored once every member supports it.
func TestSet_EndorsementWaitsForEveryMember(t *testing.T) {
	active := false
	rec := &recorder{}
	mem := kvstore.NewMemoryKVStore()
	svc, err := NewService(&mapResolver{stores: map[string]kvstore.KVStore{"acme": mem}}, lookup{"acme": true},
		func() error {
			if active {
				return nil
			}
			return &feature.NotActiveError{Feature: "endorsement"}
		}, WithAuditLogger(rec), WithClock(func() time.Time { return fixed }))
	if err != nil {
		t.Fatal(err)
	}
	ctx := adminCtx("acme")
	yes, no := true, false
	want, err := svc.Set(ctx, "acme", Change{EKRequired: &no})
	if err != nil || want.EKRequired || !want.Set {
		t.Fatalf("a change of ek_required alone = %+v, %v, want it stored", want, err)
	}
	stored, err := mem.Get(ctx, key("acme"))
	if err != nil {
		t.Fatal(err)
	}
	rec.events = nil
	for name, change := range map[string]Change{
		"on":   {EndorsementEnabled: &yes},
		"off":  {EndorsementEnabled: &no},
		"both": {EKRequired: &yes, EndorsementEnabled: &yes},
	} {
		var notActive *feature.NotActiveError
		if _, err := svc.Set(ctx, "acme", change); !errors.As(err, &notActive) {
			t.Fatalf("%s: Set err = %v, want a *feature.NotActiveError", name, err)
		}
		if raw, err := mem.Get(ctx, key("acme")); err != nil || !slices.Equal(raw, stored) {
			t.Fatalf("%s: a refused set left %s, %v, want %s", name, raw, err, stored)
		}
		if got, err := svc.Get(ctx, "acme"); err != nil || got != want {
			t.Fatalf("%s: read back %+v, %v, want %+v", name, got, err, want)
		}
	}
	if len(rec.events) != 0 {
		t.Fatalf("a refused set was audited: %+v", rec.events)
	}
	active = true
	if got, err := svc.Set(ctx, "acme", Change{EndorsementEnabled: &yes}); err != nil || !got.EndorsementEnabled || !got.EndorsementEnabledSet {
		t.Fatalf("Set once every member supports the setting = %+v, %v, want it stored", got, err)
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

	// The change is recorded as permitted before the write and as a success
	// after it.
	if got := rec.outcomes(); !slices.Equal(got, []string{audit.OutcomePermitted, audit.OutcomeSuccess}) {
		t.Fatalf("audit outcomes = %v, want permitted then success", got)
	}
	ev := rec.events[1]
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
	if len(rec.events) != 4 || rec.events[3].Outcome != audit.OutcomeSuccess || rec.events[3].Attributes["previous"] != false {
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
		sealed, err := NewService(&mapResolver{err: tenant.ErrTenantSealed}, lookup{"acme": true}, nil)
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
	t.Run("record without a setting", func(t *testing.T) {
		t.Cleanup(func() { _ = acme.Delete(ctx, key("acme")) })
		for _, raw := range []string{`{}`, `null`, `{"ek_required":null}`, `{"endorsement_enabled":null}`, `{"updated_by":"admin-1"}`} {
			if err := acme.Put(ctx, key("acme"), []byte(raw)); err != nil {
				t.Fatal(err)
			}
			var e *Error
			if got, err := svc.Get(ctx, "acme"); !errors.As(err, &e) || e.Op != "get" {
				t.Fatalf("Get over %s = %+v, %v, want a get *Error", raw, got, err)
			}
			if _, err := svc.SetEKRequired(ctx, "acme", true); err == nil {
				t.Fatalf("Set over %s succeeded", raw)
			}
		}
	})
	t.Run("store without conditional writes", func(t *testing.T) {
		mem := kvstore.NewMemoryKVStore()
		plain := newSvc(t, map[string]kvstore.KVStore{"acme": plainStore{mem}}, rec)
		if _, err := plain.SetEKRequired(ctx, "acme", false); !errors.Is(err, kvstore.ErrAtomicWriteUnsupported) {
			t.Fatalf("Set err = %v, want ErrAtomicWriteUnsupported", err)
		}
		if ok, err := mem.Exists(ctx, key("acme")); err != nil || ok {
			t.Fatalf("a refused set wrote a record: ok=%v err=%v", ok, err)
		}
	})
	t.Run("write failure", func(t *testing.T) {
		for want, cause := range map[string]error{
			audit.OutcomeFailure + ":not-written":     kvstore.ErrNotApplied,
			audit.OutcomeFailure + ":outcome-unknown": errors.New("disk full"),
		} {
			rec := &recorder{}
			failing := newSvc(t, map[string]kvstore.KVStore{"acme": failPut{kvstore.NewMemoryKVStore(), cause}}, rec)
			var e *Error
			if _, err := failing.SetEKRequired(ctx, "acme", false); !errors.As(err, &e) || e.Op != "set" || !errors.Is(err, cause) {
				t.Fatalf("Set err = %v, want a set *Error over %v", err, cause)
			}
			// A failed write is never audited as a change made.
			if got := rec.outcomes(); !slices.Equal(got, []string{audit.OutcomePermitted, want}) {
				t.Fatalf("audit outcomes = %v, want permitted then %s", got, want)
			}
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
		none, err := NewService(nilStore{}, lookup{"acme": true}, nil)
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
		blank, err := NewService(&mapResolver{stores: map[string]kvstore.KVStore{"acme": acme}}, nilInfo{}, nil)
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

// A change the audit trail cannot take is refused before anything is written.
func TestSetEKRequired_AuditFailureRefuses(t *testing.T) {
	down := errors.New("audit sink down")
	mem := kvstore.NewMemoryKVStore()
	svc := newSvc(t, map[string]kvstore.KVStore{"acme": mem}, &recorder{err: down})
	ctx := adminCtx("acme")
	var gate *audit.GateError
	if _, err := svc.SetEKRequired(ctx, "acme", false); !errors.As(err, &gate) || !errors.Is(err, down) {
		t.Fatalf("Set err = %v, want an *audit.GateError over the sink's error", err)
	}
	if got, err := svc.Get(ctx, "acme"); err != nil || got.Set || !got.EKRequired {
		t.Fatalf("after a refused set Get = %+v, %v, want the default", got, err)
	}
}

// Without an audit logger a change that names endorsement_enabled is refused
// whole and the stored record stays as it was. ek_required alone is stored.
func TestSet_EndorsementNeedsAnAuditLogger(t *testing.T) {
	mem := kvstore.NewMemoryKVStore()
	svc, err := NewService(&mapResolver{stores: map[string]kvstore.KVStore{"acme": mem}}, lookup{"acme": true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := adminCtx("acme")
	yes, no := true, false
	if got, err := svc.Set(ctx, "acme", Change{EKRequired: &no}); err != nil || got.EKRequired || !got.Set {
		t.Fatalf("a change of ek_required alone = %+v, %v, want it stored", got, err)
	}
	stored, err := mem.Get(ctx, key("acme"))
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]Change{
		"alone": {EndorsementEnabled: &yes},
		"both":  {EKRequired: &yes, EndorsementEnabled: &yes},
	} {
		var gate *audit.GateError
		if _, err := svc.Set(ctx, "acme", change); !errors.As(err, &gate) {
			t.Errorf("%s: Set err = %v, want an *audit.GateError", name, err)
		}
		if raw, err := mem.Get(ctx, key("acme")); err != nil || !slices.Equal(raw, stored) {
			t.Errorf("%s: a refused set left %s, %v, want %s", name, raw, err, stored)
		}
	}
}

// failAfter fails every Emit of a permitted change after the first n.
type failAfter struct {
	*recorder
	n   int
	err error
}

func (f *failAfter) Emit(ctx context.Context, ev audit.AuditEvent) error {
	if ev.Outcome == audit.OutcomePermitted {
		if f.n == 0 {
			return f.err
		}
		f.n--
	}
	return f.recorder.Emit(ctx, ev)
}

// A change of both settings is refused, and neither is written, when the
// second cannot be recorded; the first is settled as not written.
func TestSet_SecondAuditFailureRefusesBoth(t *testing.T) {
	down := errors.New("audit sink down")
	mem := kvstore.NewMemoryKVStore()
	rec := &recorder{}
	svc, err := NewService(&mapResolver{stores: map[string]kvstore.KVStore{"acme": mem}}, lookup{"acme": true}, nil,
		WithAuditLogger(&failAfter{recorder: rec, n: 1, err: down}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := adminCtx("acme")
	required, enabled := false, true
	var gate *audit.GateError
	if _, err := svc.Set(ctx, "acme", Change{EKRequired: &required, EndorsementEnabled: &enabled}); !errors.As(err, &gate) || !errors.Is(err, down) {
		t.Fatalf("Set err = %v, want an *audit.GateError over the sink's error", err)
	}
	if ok, err := mem.Exists(ctx, key("acme")); err != nil || ok {
		t.Fatalf("a refused set wrote a record: ok=%v err=%v", ok, err)
	}
	want := []auditedChange{
		{audit.OutcomePermitted, SettingEKRequired, true, false, false},
		{audit.OutcomeFailure + ":not-written", SettingEKRequired, true, false, false},
	}
	if got := rec.changes(); !slices.Equal(got, want) {
		t.Fatalf("audited %+v, want %+v", got, want)
	}
}

// A setter that loses to another between its read and its write retries on
// the committed record, so its success names the value it replaced.
func TestSetEKRequired_LostRaceAuditsCommittedPrevious(t *testing.T) {
	mem := kvstore.NewMemoryKVStore()
	other := newSvc(t, map[string]kvstore.KVStore{"acme": mem}, &recorder{})
	ctx := adminCtx("acme")
	for _, tc := range []struct {
		name string
		seed bool // a record exists before the race
	}{{"first record", false}, {"existing record", true}} {
		t.Run(tc.name, func(t *testing.T) {
			_ = mem.Delete(ctx, key("acme"))
			if tc.seed {
				if _, err := other.SetEKRequired(ctx, "acme", true); err != nil {
					t.Fatal(err)
				}
			}
			var once sync.Once
			raced := &racedStore{AtomicKVStore: mem, race: func() {
				once.Do(func() {
					if _, err := other.SetEKRequired(ctx, "acme", false); err != nil {
						t.Errorf("racing set: %v", err)
					}
				})
			}}
			rec := &recorder{}
			svc := newSvc(t, map[string]kvstore.KVStore{"acme": raced}, rec)
			if _, err := svc.SetEKRequired(ctx, "acme", true); err != nil {
				t.Fatalf("SetEKRequired: %v", err)
			}
			want := []string{
				audit.OutcomePermitted, audit.OutcomeFailure + ":superseded",
				audit.OutcomePermitted, audit.OutcomeSuccess,
			}
			if got := rec.outcomes(); !slices.Equal(got, want) {
				t.Fatalf("audit outcomes = %v, want %v", got, want)
			}
			last := rec.events[3].Attributes
			if last["previous"] != false || last["previous_set"] != true || last["value"] != true {
				t.Fatalf("audited change = %v, want false (set) to true", last)
			}
		})
	}
}

// Two administrators change one setting each at the same time: the one that
// loses its write is decided again on what the other stored, so both succeed
// and both values are stored.
func TestSet_TwoWritersOneSettingEach(t *testing.T) {
	ctx := adminCtx("acme")
	required, enabled := false, true
	ek, endorse := Change{EKRequired: &required}, Change{EndorsementEnabled: &enabled}
	want := Setting{TenantID: "acme", Set: true, EndorsementEnabled: true, EndorsementEnabledSet: true, UpdatedAt: fixed, UpdatedBy: "admin-1"}
	for _, tc := range []struct {
		name          string
		first, second Change // first commits between second's read and write
	}{{"ek_required first", ek, endorse}, {"endorsement_enabled first", endorse, ek}} {
		t.Run(tc.name, func(t *testing.T) {
			mem := kvstore.NewMemoryKVStore()
			other := newSvc(t, map[string]kvstore.KVStore{"acme": mem}, &recorder{})
			var once sync.Once
			raced := &racedStore{AtomicKVStore: mem, race: func() {
				once.Do(func() {
					if _, err := other.Set(ctx, "acme", tc.first); err != nil {
						t.Errorf("racing set: %v", err)
					}
				})
			}}
			svc := newSvc(t, map[string]kvstore.KVStore{"acme": raced}, &recorder{})
			if got, err := svc.Set(ctx, "acme", tc.second); err != nil || got != want {
				t.Fatalf("Set = %+v, %v, want %+v", got, err, want)
			}
			if got, err := other.Get(ctx, "acme"); err != nil || got != want {
				t.Fatalf("read back %+v, %v, want %+v", got, err, want)
			}
		})
	}
	t.Run("at once", func(t *testing.T) {
		for range 50 {
			svc := newSvc(t, map[string]kvstore.KVStore{"acme": kvstore.NewMemoryKVStore()}, &recorder{})
			var wg sync.WaitGroup
			for _, change := range []Change{ek, endorse} {
				wg.Go(func() {
					if _, err := svc.Set(ctx, "acme", change); err != nil {
						t.Errorf("Set: %v", err)
					}
				})
			}
			wg.Wait()
			if got, err := svc.Get(ctx, "acme"); err != nil || got != want {
				t.Fatalf("read back %+v, %v, want %+v", got, err, want)
			}
		}
	})
}

// Under endless contention the setter gives up with an error, not a blind
// write, and a cancelled caller stops retrying.
func TestSetEKRequired_ContentionIsBounded(t *testing.T) {
	ctx, cancel := context.WithCancel(adminCtx("acme"))
	defer cancel()
	var contended *EnrollmentContendedError
	if err := assertNeverSets(ctx, t, "contended", func() {}); !errors.As(err, &contended) || contended.TenantID != "acme" {
		t.Fatalf("contended: err = %v, want an *EnrollmentContendedError for acme", err)
	}
	if err := assertNeverSets(ctx, t, "cancelled", cancel); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: err = %v, want context.Canceled", err)
	}
}

// assertNeverSets sets over a store where another record lands after every
// read, checks the set fails and leaves that record in place, and returns the
// set's error.
func assertNeverSets(ctx context.Context, t *testing.T, name string, onRead func()) error {
	t.Helper()
	mem := kvstore.NewMemoryKVStore()
	n := 0
	raced := &racedStore{AtomicKVStore: mem, race: func() {
		n++
		raw := `{"ek_required":true,"updated_by":"other-` + strconv.Itoa(n) + `"}`
		if err := mem.Put(context.Background(), key("acme"), []byte(raw)); err != nil {
			t.Errorf("%s: racing put: %v", name, err)
		}
		onRead()
	}}
	rec := &recorder{}
	svc := newSvc(t, map[string]kvstore.KVStore{"acme": raced}, rec)
	_, setErr := svc.SetEKRequired(ctx, "acme", false)
	var e *Error
	if !errors.As(setErr, &e) || e.Op != "set" {
		t.Fatalf("%s: Set err = %v, want a set *Error", name, setErr)
	}
	if slices.Contains(rec.outcomes(), audit.OutcomeSuccess) {
		t.Fatalf("%s: a set that failed was audited as a success", name)
	}
	quiet := newSvc(t, map[string]kvstore.KVStore{"acme": mem}, &recorder{})
	if got, err := quiet.Get(context.Background(), "acme"); err != nil || !got.EKRequired {
		t.Fatalf("%s: stored setting = %+v, %v, want the other writer's", name, got, err)
	}
	return setErr
}

// Setters running at once audit one unbroken chain: every success names as
// its previous value the one the success before it stored.
func TestSetEKRequired_ConcurrentSettersAuditOneChain(t *testing.T) {
	mem := kvstore.NewMemoryKVStore()
	rec := &recorder{}
	svc := newSvc(t, map[string]kvstore.KVStore{"acme": mem}, rec)
	ctx := adminCtx("acme")
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Go(func() {
			_, err := svc.SetEKRequired(ctx, "acme", i%2 == 0)
			if err != nil {
				t.Errorf("setter %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	// Each stored value is replaced once, except the last: the previous
	// values are the default, then every stored value but the final one.
	var trues, unset, prevTrues int
	for _, ev := range rec.events {
		if ev.Outcome != audit.OutcomeSuccess {
			continue
		}
		if ev.Attributes["value"] == true {
			trues++
		}
		if ev.Attributes["previous_set"] == false {
			unset++
		} else if ev.Attributes["previous"] == true {
			prevTrues++
		}
	}
	final, err := svc.Get(ctx, "acme")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if final.EKRequired {
		trues--
	}
	if unset != 1 || prevTrues != trues {
		t.Fatalf("audited previous values break the chain: unset=%d previous true=%d, want 1 and %d", unset, prevTrues, trues)
	}
}

// Two nodes that serve the tenant's store read one value whichever of them
// set it; a node that cannot serve the tenant's home fails closed and never
// answers the default. Replication itself is an integration test's to prove.
func TestServingNodesReadOneValue(t *testing.T) {
	home := kvstore.NewMemoryKVStore()
	nodeA := newSvc(t, map[string]kvstore.KVStore{"strict": home}, &recorder{})
	nodeB := newSvc(t, map[string]kvstore.KVStore{"strict": home}, &recorder{})
	outside, err := NewService(&mapResolver{err: &tenant.TenantHomeUnavailableError{
		TenantID: "strict", Err: tenant.ErrTenantHomeNotAttached,
	}}, lookup{"strict": true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := adminCtx("strict")
	for _, step := range []struct {
		setter *Service
		value  bool
	}{{nodeA, false}, {nodeB, true}, {nodeA, false}} {
		if _, err := step.setter.SetEKRequired(ctx, "strict", step.value); err != nil {
			t.Fatalf("SetEKRequired(%v): %v", step.value, err)
		}
		for name, node := range map[string]*Service{"a": nodeA, "b": nodeB} {
			if got, err := node.Get(ctx, "strict"); err != nil || !got.Set || got.EKRequired != step.value {
				t.Fatalf("node %s reads %+v, %v, want %v", name, got, err, step.value)
			}
		}
		if got, err := outside.Get(ctx, "strict"); !errors.Is(err, tenant.ErrTenantSealed) || got != (Setting{}) {
			t.Fatalf("outside node reads %+v, %v, want a refusal", got, err)
		}
	}
}

func TestNewService_RequiresDependencies(t *testing.T) {
	if _, err := NewService(nil, lookup{}, nil); err == nil {
		t.Fatal("nil resolver accepted")
	}
	if _, err := NewService(&mapResolver{}, nil, nil); err == nil {
		t.Fatal("nil lookup accepted")
	}
}

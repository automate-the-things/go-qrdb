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

package holds

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// failingSink refuses every audit record.
type failingSink struct {
	audit.AuditLogger
	err error
}

func (f *failingSink) Emit(context.Context, audit.AuditEvent) error { return f.err }

// countingKV counts the operations that reach the store.
type countingKV struct {
	kvstore.AtomicKVStore
	calls int
}

func (c *countingKV) Get(ctx context.Context, key string) ([]byte, error) {
	c.calls++
	return c.AtomicKVStore.Get(ctx, key)
}

func (c *countingKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	c.calls++
	return c.AtomicKVStore.PutIfAbsent(ctx, key, value)
}

func (c *countingKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	c.calls++
	return c.AtomicKVStore.CompareAndDelete(ctx, key, expected)
}

var errNotYou = errors.New("not this subject")

// onlySubject lets one subject act as a source.
func onlySubject(subject string) ActRule {
	return func(_ context.Context, id *auth.Identity) error {
		if id.Subject != subject {
			return errNotYou
		}
		return nil
	}
}

func as(subject string) context.Context {
	return auth.WithIdentity(context.Background(), &auth.Identity{Subject: subject, TenantID: "ops"})
}

// newTestService returns a service with the kind "tenant" and the sources
// "billing", whose rule allows ada and whose reasons are "unpaid" and "other",
// and "abuse", whose rule allows bob and whose reason is "spam".
func newTestService(t *testing.T, kv kvstore.AtomicKVStore, sink audit.AuditLogger, policy audit.FailurePolicy) *Service {
	t.Helper()
	reg := NewRegistry()
	if err := errors.Join(
		reg.RegisterKind("tenant"),
		reg.RegisterSource("billing", onlySubject("ada"), "unpaid", "other"),
		reg.RegisterSource("abuse", onlySubject("bob"), "spam"),
	); err != nil {
		t.Fatalf("register: %v", err)
	}
	s, _, err := NewService(context.Background(), reg, newTestStore(t, kv), &member{kv: kv}, sink, policy)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return s
}

// requireChange checks the answer of a Place or a Lift that succeeds.
func requireChange(t *testing.T, call string, changed bool, err error, want bool) {
	t.Helper()
	if err != nil || changed != want {
		t.Fatalf("%s = %v, %v, want %v and no error", call, changed, err, want)
	}
}

// requireEvents checks the events recorded since the last call and returns
// the count to pass to the next.
func requireEvents(t *testing.T, ring *audit.RingBuffer, seen int, want ...audit.AuditEvent) int {
	t.Helper()
	evs := ring.Snapshot()
	if len(evs) != seen+len(want) {
		t.Fatalf("recorded %d events, want %d", len(evs)-seen, len(want))
	}
	for i, w := range want {
		got := evs[seen+i]
		if got.Actor != w.Actor || got.Resource != "hold" || got.Action != w.Action ||
			got.Outcome != w.Outcome || got.TenantID != "" || !maps.Equal(got.Attributes, w.Attributes) {
			t.Fatalf("event %d = %+v, want %+v", i, got, w)
		}
	}
	return len(evs)
}

func placeEvent(outcome string, extra map[string]any) audit.AuditEvent {
	attrs := map[string]any{
		"kind": "tenant", "target": "acme", "source": "billing", "reason": "unpaid", "reference": "",
		"actor_tenant": "ops",
	}
	maps.Copy(attrs, extra)
	return audit.AuditEvent{Actor: "ada", Action: "hold.place", Outcome: outcome, Attributes: attrs}
}

func liftEvent(outcome string, extra map[string]any) audit.AuditEvent {
	attrs := map[string]any{"kind": "tenant", "target": "acme", "source": "billing", "actor_tenant": "ops"}
	maps.Copy(attrs, extra)
	return audit.AuditEvent{Actor: "ada", Action: "hold.lift", Outcome: outcome, Attributes: attrs}
}

// Placing and lifting are each recorded before and after, and the second of
// each succeeds, changes nothing and says so in its record.
func TestService_PlacesAndLiftsOnce(t *testing.T) {
	ring := audit.NewRingBuffer(16)
	s := newTestService(t, kvstore.NewMemoryKVStore(), ring, audit.FailClosed)
	ctx := as("ada")
	id := ID{Kind: "tenant", Target: "acme", Source: "billing"}
	did, didNot := map[string]any{"changed": true}, map[string]any{"changed": false}

	before := time.Now()
	changed, err := s.Place(ctx, id, "unpaid", "")
	requireChange(t, "Place", changed, err, true)
	placed, ok, err := s.store.Get(ctx, id)
	if err != nil || !ok {
		t.Fatalf("Get = %v, %v, want the hold", ok, err)
	}
	if placed.Reason != "unpaid" || placed.RequestedBy != "ada" {
		t.Fatalf("placed %+v, want reason unpaid, asked by ada", placed)
	}
	if placed.PlacedAt.Before(before) || placed.PlacedAt.After(time.Now()) {
		t.Fatalf("placed at %v, want the time of the call", placed.PlacedAt)
	}
	seen := requireEvents(t, ring, 0,
		placeEvent(audit.OutcomePermitted, nil), placeEvent(audit.OutcomeSuccess, did))

	changed, err = s.Place(ctx, id, "other", "")
	requireChange(t, "a second Place", changed, err, false)
	requireHold(t, s.store, placed)
	other := map[string]any{"reason": "other"}
	seen = requireEvents(t, ring, seen, placeEvent(audit.OutcomePermitted, other),
		placeEvent(audit.OutcomeSuccess, map[string]any{"reason": "other", "changed": false}))

	changed, err = s.Lift(ctx, id)
	requireChange(t, "Lift", changed, err, true)
	if _, ok, err := s.store.Get(ctx, id); ok || err != nil {
		t.Fatalf("Get after Lift = %v, %v, want none", ok, err)
	}
	seen = requireEvents(t, ring, seen,
		liftEvent(audit.OutcomePermitted, nil), liftEvent(audit.OutcomeSuccess, did))

	changed, err = s.Lift(ctx, id)
	requireChange(t, "a second Lift", changed, err, false)
	requireEvents(t, ring, seen,
		liftEvent(audit.OutcomePermitted, nil), liftEvent(audit.OutcomeSuccess, didNot))
}

func TestService_SourceLiftsOnlyItsOwn(t *testing.T) {
	s := newTestService(t, kvstore.NewMemoryKVStore(), audit.NewRingBuffer(8), audit.FailClosed)
	billing := ID{Kind: "tenant", Target: "acme", Source: "billing"}
	abuse := ID{Kind: "tenant", Target: "acme", Source: "abuse"}
	changed, err := s.Place(as("ada"), billing, "unpaid", "")
	requireChange(t, "Place for billing", changed, err, true)

	// abuse holds nothing yet: lifting its own leaves billing's.
	changed, err = s.Lift(as("bob"), abuse)
	requireChange(t, "Lift of no hold", changed, err, false)
	changed, err = s.Place(as("bob"), abuse, "spam", "")
	requireChange(t, "Place for abuse", changed, err, true)

	var notSource *NotSourceError
	if changed, err := s.Lift(as("bob"), billing); changed || !errors.As(err, &notSource) || !errors.Is(err, errNotYou) {
		t.Fatalf("Lift of another source's hold = %v, %v, want a NotSourceError", changed, err)
	}
	changed, err = s.Lift(as("bob"), abuse)
	requireChange(t, "Lift for abuse", changed, err, true)
	if _, ok, err := s.store.Get(context.Background(), billing); !ok || err != nil {
		t.Fatalf("billing's hold after abuse lifted its own = %v, %v, want it standing", ok, err)
	}
}

// A refused call reaches neither the store nor the audit trail, and is
// refused alike whether or not the hold stands.
func TestService_RefusesBeforeTheStore(t *testing.T) {
	standing := ID{Kind: "tenant", Target: "acme", Source: "billing"}
	isUnregistered := func(role NameRole, name string) func(error) bool {
		return func(err error) bool {
			var e *UnregisteredError
			return errors.As(err, &e) && e.Role == role && e.Name == name
		}
	}
	isNotSource := func(err error) bool { var e *NotSourceError; return errors.As(err, &e) }
	isInvalid := func(err error) bool { var e *InvalidFieldError; return errors.As(err, &e) }
	for name, tc := range map[string]struct {
		ctx  context.Context
		id   ID
		want func(error) bool
	}{
		"unregistered kind":   {as("ada"), ID{Kind: "peer", Target: "acme", Source: "billing"}, isUnregistered(RoleKind, "peer")},
		"unregistered source": {as("ada"), ID{Kind: "tenant", Target: "acme", Source: "legal"}, isUnregistered(RoleSource, "legal")},
		"another's source":    {as("bob"), standing, isNotSource},
		"another's, no hold":  {as("bob"), ID{Kind: "tenant", Target: "globex", Source: "billing"}, isNotSource},
		"no identity":         {context.Background(), standing, isNotSource},
		"no target":           {as("ada"), ID{Kind: "tenant", Source: "billing"}, isInvalid},
	} {
		t.Run(name, func(t *testing.T) {
			ring := audit.NewRingBuffer(4)
			kv := &countingKV{AtomicKVStore: kvstore.NewMemoryKVStore()}
			s := newTestService(t, kv, ring, audit.FailClosed)
			mustPut(t, s.store, testRecord("tenant", "acme", "billing"))
			kv.calls = 0
			if changed, err := s.Place(tc.ctx, tc.id, "unpaid", ""); changed || !tc.want(err) {
				t.Errorf("Place = %v, %v, want the typed refusal", changed, err)
			}
			if changed, err := s.Lift(tc.ctx, tc.id); changed || !tc.want(err) {
				t.Errorf("Lift = %v, %v, want the typed refusal", changed, err)
			}
			if kv.calls != 0 {
				t.Errorf("a refused call reached the store %d times", kv.calls)
			}
			requireEvents(t, ring, 0)
		})
	}
}

// A reason the source did not register is refused before the audit trail and
// the store, whoever else registered it.
func TestService_PlaceRefusesAnUnregisteredReason(t *testing.T) {
	id := ID{Kind: "tenant", Target: "acme", Source: "billing"}
	ring := audit.NewRingBuffer(4)
	kv := &countingKV{AtomicKVStore: kvstore.NewMemoryKVStore()}
	s := newTestService(t, kv, ring, audit.FailClosed)
	for name, reason := range map[string]Reason{
		"unknown":          "legal",
		"empty":            "",
		"another source's": "spam",
		"free text":        "did not pay",
		"another spelling": "Unpaid",
	} {
		var refused *UnregisteredError
		changed, err := s.Place(as("ada"), id, reason, "")
		if changed || !errors.As(err, &refused) || *refused != (UnregisteredError{RoleReason, string(reason)}) {
			t.Errorf("%s: Place = %v, %v, want an UnregisteredError of the reason", name, changed, err)
		}
	}

	// A caller that may not act as the source does not learn its reasons.
	var notSource *NotSourceError
	if changed, err := s.Place(as("bob"), id, "legal", ""); changed || !errors.As(err, &notSource) {
		t.Errorf("Place by another caller = %v, %v, want a NotSourceError", changed, err)
	}
	if kv.calls != 0 {
		t.Errorf("a refused reason reached the store %d times", kv.calls)
	}
	requireEvents(t, ring, 0)
}

// The reference is stored and audited as given; one that is too long or not
// text is refused before the audit trail and the store.
func TestService_PlaceChecksTheReference(t *testing.T) {
	id := ID{Kind: "tenant", Target: "acme", Source: "billing"}
	ring := audit.NewRingBuffer(4)
	kv := &countingKV{AtomicKVStore: kvstore.NewMemoryKVStore()}
	s := newTestService(t, kv, ring, audit.FailClosed)
	for name, reference := range map[string]string{
		"too long":  strings.Repeat("x", maxReferenceLen+1),
		"not UTF-8": "ticket\xff",
	} {
		var invalid *InvalidFieldError
		changed, err := s.Place(as("ada"), id, "unpaid", reference)
		if changed || !errors.As(err, &invalid) || invalid.Field != "reference" {
			t.Errorf("%s: Place = %v, %v, want an InvalidFieldError of the reference", name, changed, err)
		}
	}
	if kv.calls != 0 {
		t.Errorf("a refused reference reached the store %d times", kv.calls)
	}
	requireEvents(t, ring, 0)

	const reference = "Ticket 7: <überfällig>"
	changed, err := s.Place(as("ada"), id, "unpaid", reference)
	requireChange(t, "Place with a reference", changed, err, true)
	if got, ok, err := s.store.Get(context.Background(), id); !ok || err != nil || got.Reference != reference {
		t.Fatalf("Get = %+v, %v, %v, want the hold with its reference unchanged", got, ok, err)
	}
	requireEvents(t, ring, 0,
		placeEvent(audit.OutcomePermitted, map[string]any{"reference": reference}),
		placeEvent(audit.OutcomeSuccess, map[string]any{"reference": reference, "changed": true}))
}

// The same subject in two tenants is two callers, and the trail tells them
// apart.
func TestService_RecordNamesTheCallersTenant(t *testing.T) {
	for _, tenant := range []string{"ops", "globex"} {
		t.Run(tenant, func(t *testing.T) {
			ring := audit.NewRingBuffer(8)
			s := newTestService(t, kvstore.NewMemoryKVStore(), ring, audit.FailClosed)
			ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "ada", TenantID: tenant})
			id := ID{Kind: "tenant", Target: "acme", Source: "billing"}
			by, did := map[string]any{"actor_tenant": tenant}, map[string]any{"actor_tenant": tenant, "changed": true}

			changed, err := s.Place(ctx, id, "unpaid", "")
			requireChange(t, "Place", changed, err, true)
			got, ok, err := s.store.Get(ctx, id)
			if !ok || err != nil || got.RequestedBy != "ada" || got.RequestedByTenant != tenant {
				t.Fatalf("Get = %+v, %v, %v, want a hold asked for by ada of %s", got, ok, err, tenant)
			}
			changed, err = s.Lift(ctx, id)
			requireChange(t, "Lift", changed, err, true)
			requireEvents(t, ring, 0,
				placeEvent(audit.OutcomePermitted, by), placeEvent(audit.OutcomeSuccess, did),
				liftEvent(audit.OutcomePermitted, by), liftEvent(audit.OutcomeSuccess, did))
		})
	}

	t.Run("an identity without a tenant is refused", func(t *testing.T) {
		ring := audit.NewRingBuffer(4)
		kv := &countingKV{AtomicKVStore: kvstore.NewMemoryKVStore()}
		s := newTestService(t, kv, ring, audit.FailClosed)
		ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "ada"})
		var invalid *InvalidFieldError
		changed, err := s.Place(ctx, ID{Kind: "tenant", Target: "acme", Source: "billing"}, "unpaid", "")
		if changed || !errors.As(err, &invalid) || invalid.Field != "requested_by_tenant" {
			t.Errorf("Place = %v, %v, want an InvalidFieldError of the tenant", changed, err)
		}
		if kv.calls != 0 {
			t.Errorf("the refused call reached the store %d times", kv.calls)
		}
		requireEvents(t, ring, 0)
	})
}

// A standing record that no longer reads still stands: placing over it changes
// nothing, and its source clears it by lifting it.
func TestService_AnUnreadableHoldStandsUntilLifted(t *testing.T) {
	ctx := as("ada")
	kv := kvstore.NewMemoryKVStore()
	s := newTestService(t, kv, audit.NewRingBuffer(8), audit.FailClosed)
	id := ID{Kind: "tenant", Target: "acme", Source: "billing"}
	if err := kv.Put(ctx, mustKey(t, id), []byte("{}")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	changed, err := s.Place(ctx, id, "unpaid", "")
	requireChange(t, "Place over an unreadable hold", changed, err, false)
	changed, err = s.Lift(ctx, id)
	requireChange(t, "Lift of an unreadable hold", changed, err, true)
	changed, err = s.Place(ctx, id, "unpaid", "")
	requireChange(t, "Place after the Lift", changed, err, true)
}

// Under fail-closed a record that cannot be written refuses the call, and
// nothing changes; under fail-open the call goes through.
func TestService_AuditGateFollowsThePolicy(t *testing.T) {
	ctx := as("ada")
	id := ID{Kind: "tenant", Target: "acme", Source: "billing"}
	sinkErr := errors.New("audit sink unavailable")
	sink := &failingSink{err: sinkErr}
	var gate *audit.GateError

	closed := newTestService(t, kvstore.NewMemoryKVStore(), sink, audit.FailClosed)
	if changed, err := closed.Place(ctx, id, "unpaid", ""); changed || !errors.As(err, &gate) || !errors.Is(err, sinkErr) {
		t.Fatalf("fail-closed Place = %v, %v, want a GateError", changed, err)
	}
	if _, ok, err := closed.store.Get(ctx, id); ok || err != nil {
		t.Fatalf("Get after a refused Place = %v, %v, want none", ok, err)
	}
	standing := testRecord("tenant", "acme", "billing")
	mustPut(t, closed.store, standing)
	if changed, err := closed.Lift(ctx, id); changed || !errors.As(err, &gate) {
		t.Fatalf("fail-closed Lift = %v, %v, want a GateError", changed, err)
	}
	requireHold(t, closed.store, standing)

	open := newTestService(t, kvstore.NewMemoryKVStore(), sink, audit.FailOpen)
	changed, err := open.Place(ctx, id, "unpaid", "")
	requireChange(t, "fail-open Place", changed, err, true)
	changed, err = open.Lift(ctx, id)
	requireChange(t, "fail-open Lift", changed, err, true)
}

// A change the store fails is returned and recorded as a failure.
func TestService_RecordsAStoreFailure(t *testing.T) {
	ring := audit.NewRingBuffer(8)
	fault := errors.New("no quorum")
	kv := &faultyKV{AtomicKVStore: kvstore.NewMemoryKVStore(), putErr: fault, getErr: fault}
	s := newTestService(t, kv, ring, audit.FailClosed)
	id := ID{Kind: "tenant", Target: "acme", Source: "billing"}
	if changed, err := s.Place(as("ada"), id, "unpaid", ""); changed || !errors.Is(err, fault) {
		t.Fatalf("Place = %v, %v, want the store's error", changed, err)
	}
	if changed, err := s.Lift(as("ada"), id); changed || !errors.Is(err, fault) {
		t.Fatalf("Lift = %v, %v, want the store's error", changed, err)
	}
	const failed = audit.OutcomeFailure + ":store-failed"
	requireEvents(t, ring, 0,
		placeEvent(audit.OutcomePermitted, nil), placeEvent(failed, nil),
		liftEvent(audit.OutcomePermitted, nil), liftEvent(failed, nil))
}

// The outcome is recorded on a context of its own: a caller that goes away
// during the change does not lose the record of it.
func TestService_RecordsTheOutcomeAfterCancellation(t *testing.T) {
	for name, tc := range map[string]struct {
		arrange func(kv *faultyKV, cancel func())
		lifted  bool
		outcome audit.AuditEvent
	}{
		"before the delete": {
			arrange: func(kv *faultyKV, cancel func()) { kv.beforeDelete = cancel },
			outcome: liftEvent(audit.OutcomeFailure+":store-failed", nil),
		},
		"after the delete": {
			arrange: func(kv *faultyKV, cancel func()) { kv.afterDelete = cancel },
			lifted:  true,
			outcome: liftEvent(audit.OutcomeSuccess, map[string]any{"changed": true}),
		},
	} {
		t.Run(name, func(t *testing.T) {
			ring := audit.NewRingBuffer(8)
			ctx, cancel := context.WithCancel(as("ada"))
			defer cancel()
			kv := &faultyKV{AtomicKVStore: kvstore.NewMemoryKVStore()}
			tc.arrange(kv, cancel)
			s := newTestService(t, kv, &contextSink{AuditLogger: ring}, audit.FailClosed)
			r := testRecord("tenant", "acme", "billing")
			mustPut(t, s.store, r)
			lifted, err := s.Lift(ctx, r.ID)
			if tc.lifted {
				requireChange(t, "Lift", lifted, err, true)
			} else if lifted || !errors.Is(err, context.Canceled) {
				t.Fatalf("Lift = %v, %v, want context.Canceled", lifted, err)
			}
			requireEvents(t, ring, 0, liftEvent(audit.OutcomePermitted, nil), tc.outcome)
		})
	}
}

// contextSink refuses a record whose context has ended.
type contextSink struct{ audit.AuditLogger }

func (c *contextSink) Emit(ctx context.Context, ev audit.AuditEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.AuditLogger.Emit(ctx, ev)
}

func TestNewService_RequiresRegistryAndStores(t *testing.T) {
	var noRegistry *RegistryRequiredError
	if _, _, err := NewService(context.Background(), nil, &Store{}, &member{}, nil, audit.FailClosed); !errors.As(err, &noRegistry) || noRegistry.Error() == "" {
		t.Errorf("NewService without a registry error = %v, want a RegistryRequiredError", err)
	}
	var noStore *StoreRequiredError
	if _, _, err := NewService(context.Background(), NewRegistry(), nil, &member{}, nil, audit.FailClosed); !errors.As(err, &noStore) {
		t.Errorf("NewService without a store error = %v, want a StoreRequiredError", err)
	}
	noStore = nil
	if _, _, err := NewService(context.Background(), NewRegistry(), &Store{}, nil, nil, audit.FailClosed); !errors.As(err, &noStore) {
		t.Errorf("NewService without the member's own copy error = %v, want a StoreRequiredError", err)
	}
}

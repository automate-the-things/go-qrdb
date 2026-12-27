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
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// as is a call in acme by the user subject.
func as(subject string) context.Context {
	return auth.WithIdentity(in("acme"), &auth.Identity{Subject: subject, TenantID: "acme"})
}

// deletes returns the delete events trail holds for id.
func deletes(t *testing.T, trail audit.AuditLogger, id string) []audit.AuditEvent {
	t.Helper()
	page, err := trail.Query(context.Background(), audit.Filter{
		TenantID: "acme", Resource: "service_principal:" + id, Action: AuditActionDelete, Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	return page.Events
}

// expire ages the claim of every owed event of acme past its lease.
func expire(t *testing.T, kv *faultKV) (n int) {
	t.Helper()
	entries := map[string][]byte{}
	if err := kv.guardedKV.Scan(in("acme"), owedKey("acme", ""), func(key string, value []byte) error {
		var e owedEvent
		if err := json.Unmarshal(value, &e); err != nil {
			return err
		}
		e.ClaimedAt = e.ClaimedAt.Add(-owedLease)
		aged, err := json.Marshal(&e)
		entries[key] = aged
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for key, value := range entries {
		if err := kv.Put(in("acme"), key, value); err != nil {
			t.Fatal(err)
		}
	}
	return len(entries)
}

// wantOne checks that trail holds one delete event for id, by actor.
func wantOne(t *testing.T, trail audit.AuditLogger, id, actor string) audit.AuditEvent {
	t.Helper()
	got := deletes(t, trail, id)
	if len(got) != 1 || got[0].Actor != actor {
		t.Fatalf("delete events = %+v, want one by %s", got, actor)
	}
	return got[0]
}

// TestDeleteThatLosesItsReplyIsAudited applies a delete, loses the reply and
// cancels its caller.
func TestDeleteThatLosesItsReplyIsAudited(t *testing.T) {
	kv, plain := newFault(t)
	trail := audit.NewRingBuffer(32)
	s := WithAudit(plain, trail)
	p := mustCreate(t, s, as("7"), "a")
	ctx, cancel := context.WithCancel(as("7"))
	kv.after = func() error { kv.after = nil; cancel(); return errDown }
	if _, err := s.Delete(ctx, p.ID); err != nil {
		t.Fatalf("Delete that was applied = %v", err)
	}
	wantOne(t, trail, p.ID, "7")
	if n := expire(t, kv); n != 0 {
		t.Fatalf("%d events are still owed", n)
	}
}

// TestDeleteWhoseCallerDiedIsAudited leaves a committed delete without an
// event: a later verb of another caller writes it, for the one who deleted.
func TestDeleteWhoseCallerDiedIsAudited(t *testing.T) {
	kv, plain := newFault(t)
	trail := audit.NewRingBuffer(32)
	s := WithAudit(plain, trail)
	p := mustCreate(t, s, as("7"), "a")
	kv.after = func() error {
		kv.after = nil
		kv.get = func(string) error { return errDown }
		return errDown
	}
	before := time.Now().UTC()
	_, err := s.Delete(as("7"), p.ID)
	wantAs[*StoreError](t, "Delete that cannot be settled", err)
	after := time.Now().UTC()
	kv.get = nil

	// Its deleter may still be at work, so the event is left alone for now.
	_, err = s.Delete(as("8"), p.ID)
	wantAs[*DeletedError](t, "second Delete", err)
	if got := deletes(t, trail, p.ID); len(got) != 0 {
		t.Fatalf("claimed event was written: %+v", got)
	}
	if n := expire(t, kv); n != 1 {
		t.Fatalf("%d events are owed, want one", n)
	}
	if _, err := s.List(as("8"), &ListRequest{}); err != nil {
		t.Fatal(err)
	}
	ev := wantOne(t, trail, p.ID, "7")
	if ev.Timestamp.Before(before) || ev.Timestamp.After(after) || ev.Attributes["actor_tenant"] != "acme" || ev.Attributes["name"] != "a" {
		t.Fatalf("event = %+v, want the delete's own time, caller and name", ev)
	}
	if n := expire(t, kv); n != 0 {
		t.Fatalf("%d events are still owed", n)
	}
	mustCreate(t, s, as("8"), "a")
	wantOne(t, trail, p.ID, "7")
}

// queryLog is a trail without EmitOnce whose writes and reads can fail.
type queryLog struct {
	recorder
	emit, query error
}

func (l *queryLog) Emit(ctx context.Context, ev audit.AuditEvent) error {
	if l.emit != nil {
		return l.emit
	}
	return l.recorder.Emit(ctx, ev)
}

func (l *queryLog) Query(_ context.Context, f audit.Filter) (*audit.Page, error) {
	page := &audit.Page{}
	for _, ev := range l.events {
		if ev.Resource == f.Resource && ev.Action == f.Action && ev.TenantID == f.TenantID {
			page.Events = append(page.Events, ev)
		}
	}
	return page, l.query
}

// TestDeleteEventReachesEveryTrailOnce fails one of two trails, and then the
// removal of the owed event.
func TestDeleteEventReachesEveryTrailOnce(t *testing.T) {
	kv, plain := newFault(t)
	ring, log := audit.NewRingBuffer(32), &queryLog{}
	s := WithAudit(plain, audit.NewAggregateLogger(ring, log))
	p := mustCreate(t, s, as("7"), "a")
	log.emit = errDown
	if _, err := s.Delete(as("7"), p.ID); err != nil {
		t.Fatal(err)
	}
	log.emit = nil
	next := func(owed int) {
		t.Helper()
		if n := expire(t, kv); n != owed {
			t.Fatalf("%d events are owed, want %d", n, owed)
		}
		if _, err := s.List(as("8"), &ListRequest{}); err != nil {
			t.Fatal(err)
		}
		wantOne(t, ring, p.ID, "7")
	}
	log.query = errDown
	next(1)
	log.query = nil
	kv.batch = func([]kvstore.KV) (bool, error) { return true, errDown }
	next(1)
	wantOne(t, log, p.ID, "7")
	kv.batch = nil
	next(1)
	wantOne(t, log, p.ID, "7")
	next(0)
}

// TestOverdueFailuresFailNoVerb lists while the owed events cannot be read.
func TestOverdueFailuresFailNoVerb(t *testing.T) {
	kv, plain := newFault(t)
	store := plain.(*kvStore)
	owe := func() string {
		t.Helper()
		p := mustCreate(t, plain, in("acme"), "a")
		if _, _, err := store.deleteOwing(in("acme"), p.ID, func(p *ServicePrincipal) audit.AuditEvent {
			return actor{subject: "7"}.on(AuditActionDelete, p)
		}); err != nil {
			t.Fatal(err)
		}
		return p.ID
	}
	owe()
	expire(t, kv)
	kv.scan = errDown
	_, err := store.overdue(in("acme"))
	wantAs[*StoreError](t, "overdue with the store down", err)
	kv.scan = nil
	kv.swap = func(string) (bool, error) { return true, errDown }
	if late, err := store.overdue(in("acme")); len(late) != 0 || !errors.Is(err, errDown) {
		t.Fatalf("overdue without a claim = %v, %v", late, err)
	}
	// Another caller's claim wins.
	kv.swap = func(string) (bool, error) { return true, nil }
	if late, err := store.overdue(in("acme")); len(late) != 0 || err != nil {
		t.Fatalf("overdue that loses its claim = %v, %v", late, err)
	}
	kv.swap = nil
	// An entry that does not decode stops no other.
	if err := kv.Put(in("acme"), owedKey("acme", "bad"), []byte("{")); err != nil {
		t.Fatal(err)
	}
	if late, err := store.overdue(in("acme")); len(late) != 1 || err == nil {
		t.Fatalf("overdue beside a damaged entry = %v, %v, want the good one and an error", late, err)
	}
	if _, err := WithAudit(plain, audit.NewRingBuffer(8)).List(as("8"), &ListRequest{}); err != nil {
		t.Fatalf("List beside a damaged entry: %v", err)
	}
	if late, err := store.overdue(in("other")); len(late) != 0 || err != nil {
		t.Fatalf("another tenant's overdue = %v, %v", late, err)
	}
}

// TestSecondDeleterIsNotNamed loses the reply of a delete that another caller's
// delete overtook.
func TestSecondDeleterIsNotNamed(t *testing.T) {
	kv, plain := newFault(t)
	trail := audit.NewRingBuffer(32)
	s := WithAudit(plain, trail)
	p := mustCreate(t, s, as("7"), "a")
	kv.batch = func([]kvstore.KV) (bool, error) {
		kv.batch = nil
		if _, err := s.Delete(as("7"), p.ID); err != nil {
			t.Fatal(err)
		}
		return true, errDown
	}
	_, err := s.Delete(as("8"), p.ID)
	wantAs[*DeletedError](t, "overtaken Delete", err)
	wantOne(t, trail, p.ID, "7")
}

// foreignStore is a Store of another package: it keeps no event.
type foreignStore struct{ Store }

func TestDeleteInAnotherStoreIsAudited(t *testing.T) {
	_, plain := newFault(t)
	trail := audit.NewRingBuffer(8)
	s := WithAudit(foreignStore{plain}, trail)
	p := mustCreate(t, s, as("7"), "a")
	mustDelete(t, s, "acme", p.ID)
	if got := deletes(t, trail, p.ID); len(got) != 1 {
		t.Fatalf("delete events = %+v, want one", got)
	}
}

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

package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
)

// refusingTrail refuses the action refuse and reports its Close.
type refusingTrail struct {
	*audit.RingBuffer
	refuse   string
	err      error
	closeErr error
	closed   int
}

func (r *refusingTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	if ev.Action == r.refuse {
		return r.err
	}
	return r.RingBuffer.Emit(ctx, ev)
}

func (r *refusingTrail) Close() error { r.closed++; return r.closeErr }

// plainTrail counts the records of a trail that cannot append once.
type plainTrail struct {
	audit.AuditLogger
	got []string
}

func (p *plainTrail) Emit(_ context.Context, ev audit.AuditEvent) error {
	p.got = append(p.got, ev.Action)
	return nil
}

func opening(l audit.AuditLogger) func(context.Context) (audit.AuditLogger, error) {
	return func(context.Context) (audit.AuditLogger, error) { return l, nil }
}

func actions(r *audit.RingBuffer) []string {
	var got []string
	for _, ev := range r.Snapshot() {
		got = append(got, ev.Action)
	}
	return got
}

func claimEvent(id string) audit.AuditEvent {
	return audit.AuditEvent{Action: "claim", Attributes: map[string]any{"claim": id}}
}

func emitAll(t *testing.T, l audit.AuditLogger, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := l.Emit(context.Background(), audit.AuditEvent{Action: name}); err != nil {
			t.Fatalf("Emit(%s): %v", name, err)
		}
	}
}

func wantWriteError(t *testing.T, err, cause error) {
	t.Helper()
	var we *audit.WriteError
	if !errors.As(err, &we) || !errors.Is(err, cause) {
		t.Fatalf("error = %v; want a *audit.WriteError for %v", err, cause)
	}
}

// A boot restore's records are held until the trail opens and are then
// appended in the order they were emitted; a trail closed before it opened
// was never opened, and Close reports the held records dropped with it.
func TestHeldTrail_RecordsReachTheTrailOnlyOnceItOpens(t *testing.T) {
	ctx := context.Background()
	ring := audit.NewRingBuffer(16)
	opened := 0
	held := newHeldTrail(func(context.Context) (audit.AuditLogger, error) {
		opened++
		return ring, nil
	})
	emitAll(t, held, "unseal", "restore")
	keyed := claimEvent("c1")
	if appended, err := held.EmitOnce(ctx, keyed, "claim"); err != nil || !appended {
		t.Fatalf("first EmitOnce = %v, %v; want appended", appended, err)
	}
	if appended, err := held.EmitOnce(ctx, keyed, "claim"); err != nil || appended {
		t.Fatalf("second EmitOnce = %v, %v; want the held event matched", appended, err)
	}
	keyed.Attributes["claim"] = "reused"
	if opened != 0 || len(ring.Snapshot()) != 0 {
		t.Fatalf("trail opened %d times holding %d records before openLive; want neither", opened, len(ring.Snapshot()))
	}
	for range 2 {
		if err := held.openLive(ctx); err != nil {
			t.Fatalf("openLive: %v", err)
		}
	}
	emitAll(t, held, "serve")
	if got, want := actions(ring), []string{"unseal", "restore", "claim", "serve"}; !slices.Equal(got, want) || opened != 1 {
		t.Fatalf("trail records = %v after %d opens, want %v after one", got, opened, want)
	}
	for _, ev := range ring.Snapshot() {
		if ev.Timestamp.IsZero() {
			t.Errorf("record %s reached the trail without the time it was emitted", ev.Action)
		}
		if ev.Action == "claim" && ev.Attributes["claim"] != "c1" {
			t.Errorf("held attributes = %v; want them as they were emitted", ev.Attributes)
		}
	}

	never := newHeldTrail(func(context.Context) (audit.AuditLogger, error) {
		t.Error("a trail closed before openLive was opened")
		return audit.NewNoopLogger(), nil
	})
	emitAll(t, never, "unseal")
	wantWriteError(t, never.Close(), errHeldTrailDropped)
	wantWriteError(t, never.Emit(ctx, audit.AuditEvent{Action: "late"}), errHeldTrailClosed)
	wantWriteError(t, never.openLive(ctx), errHeldTrailClosed)
	if err := never.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
}

// A record refused at capacity is an error, and every earlier one is kept.
func TestHeldTrail_RefusesPastCapacity(t *testing.T) {
	ctx := context.Background()
	ring := audit.NewRingBuffer(heldTrailCapacity + 1)
	held := newHeldTrail(opening(ring))
	for range heldTrailCapacity {
		emitAll(t, held, "kept")
	}
	wantWriteError(t, held.Emit(ctx, audit.AuditEvent{Action: "over"}), errHeldTrailFull)
	appended, err := held.EmitOnce(ctx, claimEvent("over"), "claim")
	wantWriteError(t, err, errHeldTrailFull)
	if appended {
		t.Fatal("EmitOnce reported a refused record appended")
	}
	if err := held.openLive(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(ring.Snapshot()); got != heldTrailCapacity {
		t.Fatalf("trail holds %d records, want %d", got, heldTrailCapacity)
	}
}

// A trail that cannot be opened, or that refuses a held record, fails the
// start; no later record is taken.
func TestHeldTrail_OpenFailures(t *testing.T) {
	ctx := context.Background()
	errOpen, errEmit, errClose := errors.New("open"), errors.New("emit"), errors.New("close")

	unopenable := newHeldTrail(func(context.Context) (audit.AuditLogger, error) { return nil, errOpen })
	emitAll(t, unopenable, "unseal")
	if err := unopenable.openLive(ctx); !errors.Is(err, errOpen) {
		t.Fatalf("openLive = %v; want the open's error", err)
	}
	wantWriteError(t, unopenable.Emit(ctx, audit.AuditEvent{Action: "late"}), errHeldTrailClosed)

	trail := &refusingTrail{RingBuffer: audit.NewRingBuffer(8), refuse: "second", err: errEmit, closeErr: errClose}
	refused := newHeldTrail(opening(trail))
	emitAll(t, refused, "first", "second", "third")
	err := refused.openLive(ctx)
	wantWriteError(t, err, errEmit)
	wantWriteError(t, err, errClose)
	if trail.closed != 1 {
		t.Fatalf("the refused trail was closed %d times, want once", trail.closed)
	}
	wantWriteError(t, refused.Emit(ctx, audit.AuditEvent{Action: "late"}), errHeldTrailClosed)
}

// A keyed event the restored trail already holds is not appended again, by
// the open or after it, in any destination of the node's trail.
func TestHeldTrail_KeyedEventsReachEachDestinationOnce(t *testing.T) {
	ctx := context.Background()
	first, second, plain := audit.NewRingBuffer(8), audit.NewRingBuffer(8), &plainTrail{}
	for _, r := range []*audit.RingBuffer{first, second} {
		if err := r.Emit(ctx, claimEvent("restored")); err != nil {
			t.Fatal(err)
		}
	}
	held := newHeldTrail(opening(audit.NewAggregateLogger(first, second, plain)))
	for _, id := range []string{"restored", "new"} {
		if appended, err := held.EmitOnce(ctx, claimEvent(id), "claim"); err != nil || !appended {
			t.Fatalf("EmitOnce(%s) = %v, %v", id, appended, err)
		}
	}
	if err := held.openLive(ctx); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id   string
		want bool
	}{{"new", false}, {"later", true}, {"later", false}} {
		if appended, err := held.EmitOnce(ctx, claimEvent(tc.id), "claim"); err != nil || appended != tc.want {
			t.Fatalf("EmitOnce(%s) after the open = %v, %v; want %v", tc.id, appended, err, tc.want)
		}
	}
	for name, r := range map[string]*audit.RingBuffer{"first": first, "second": second} {
		var got []any
		for _, ev := range r.Snapshot() {
			got = append(got, ev.Attributes["claim"])
		}
		if want := []any{"restored", "new", "later"}; !slices.Equal(got, want) {
			t.Errorf("%s destination holds %v, want %v", name, got, want)
		}
	}
	if len(plain.got) != 2 {
		t.Errorf("the plain destination took %v, want the two new events", plain.got)
	}

	errEmit := errors.New("emit")
	failing := newHeldTrail(opening(&struct{ audit.AuditLogger }{&refusingTrail{RingBuffer: audit.NewRingBuffer(1), refuse: "claim", err: errEmit}}))
	if err := failing.openLive(ctx); err != nil {
		t.Fatal(err)
	}
	if appended, err := failing.EmitOnce(ctx, claimEvent("x"), "claim"); appended || !errors.Is(err, errEmit) {
		t.Fatalf("EmitOnce on a refusing trail = %v, %v; want its error", appended, err)
	}
}

// Events that differ in any part of the key are different events.
func TestSameHeldEvent(t *testing.T) {
	base := claimEvent("c1")
	other := func(change func(*audit.AuditEvent)) audit.AuditEvent {
		ev := claimEvent("c1")
		change(&ev)
		return ev
	}
	if !sameHeldEvent(base, claimEvent("c1"), "claim") {
		t.Error("the same keyed event does not match")
	}
	for name, ev := range map[string]audit.AuditEvent{
		"tenant":   other(func(e *audit.AuditEvent) { e.TenantID = "acme" }),
		"resource": other(func(e *audit.AuditEvent) { e.Resource = "r" }),
		"action":   other(func(e *audit.AuditEvent) { e.Action = "a" }),
		"key":      claimEvent("c2"),
		"no key":   claimEvent(""),
	} {
		if sameHeldEvent(base, ev, "claim") {
			t.Errorf("an event with another %s matches", name)
		}
	}
}

// The held trail stays the node's audit sink after the restore: reads and
// chain verification answer from the trail it opened, and refuse before.
func TestHeldTrail_ReadsAnswerFromTheOpenTrail(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	held := newHeldTrail(func(context.Context) (audit.AuditLogger, error) {
		return audit.OpenTrailIn(dir, complianceAuditFile)
	})
	emitAll(t, held, "unseal")
	id := audit.DestinationID(held)
	var fe *audit.FileError
	if page, err := held.Query(ctx, audit.Filter{}); page != nil || !errors.As(err, &fe) || !errors.Is(err, errHeldTrailNotOpen) {
		t.Fatalf("Query before the open = %v, %v; want *audit.FileError", page, err)
	}
	if rep, err := audit.Verify(ctx, held); rep != nil || !errors.Is(err, errHeldTrailNotOpen) {
		t.Fatalf("Verify before the open = %v, %v; want it refused", rep, err)
	}
	if err := held.openLive(ctx); err != nil {
		t.Fatal(err)
	}
	if page, err := held.Query(ctx, audit.Filter{}); err != nil || len(page.Events) != 1 || page.Events[0].Action != "unseal" {
		t.Fatalf("Query = %+v, %v; want the held record", page, err)
	}
	if rep, err := audit.Verify(ctx, held); err != nil || !rep.Verified || rep.Records != 1 {
		t.Fatalf("Verify = %+v, %v; want one verified record", rep, err)
	}
	if got := audit.DestinationID(held); got != id || got == "" {
		t.Fatalf("destination ID changed from %q to %q at the open", id, got)
	}
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := held.Query(ctx, audit.Filter{}); !errors.Is(err, errHeldTrailClosed) {
		t.Fatalf("Query after Close = %v; want it refused", err)
	}

	unchained := newHeldTrail(opening(audit.NewRingBuffer(1)))
	if err := unchained.openLive(ctx); err != nil {
		t.Fatal(err)
	}
	var unsupported *audit.VerificationUnsupportedError
	if _, err := audit.Verify(ctx, unchained); !errors.As(err, &unsupported) {
		t.Fatalf("Verify of a trail without a chain = %v; want it unsupported", err)
	}
}

// Records emitted while the trail opens all reach it, each writer's in order.
func TestHeldTrail_ConcurrentEmitsDuringOpen(t *testing.T) {
	const writers, each = 8, 100
	ctx := context.Background()
	ring := audit.NewRingBuffer(writers * each)
	held := newHeldTrail(opening(ring))
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range each {
				if err := held.Emit(ctx, audit.AuditEvent{Actor: fmt.Sprint(w), Action: fmt.Sprint(i)}); err != nil {
					t.Errorf("Emit: %v", err)
				}
			}
		})
	}
	if err := held.openLive(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	next := map[string]int{}
	for _, ev := range ring.Snapshot() {
		if ev.Action != fmt.Sprint(next[ev.Actor]) {
			t.Fatalf("writer %s: record %s where %d was due", ev.Actor, ev.Action, next[ev.Actor])
		}
		next[ev.Actor]++
	}
	for w := range writers {
		if next[fmt.Sprint(w)] != each {
			t.Errorf("writer %d: %d records reached the trail, want %d", w, next[fmt.Sprint(w)], each)
		}
	}
}

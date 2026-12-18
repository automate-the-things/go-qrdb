package main

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
)

// A boot restore's records are held until the trail opens and are then
// appended in the order they were emitted; a trail closed before it opened
// was never opened, and the held records are dropped with it.
func TestHeldTrail_RecordsReachTheTrailOnlyOnceItOpens(t *testing.T) {
	ctx := context.Background()
	ring := audit.NewRingBuffer(16)
	opened := 0
	held := newHeldTrail(func(context.Context) (audit.AuditLogger, error) {
		opened++
		return ring, nil
	})
	for _, action := range []string{"unseal", "restore"} {
		if err := held.Emit(ctx, audit.AuditEvent{Action: action}); err != nil {
			t.Fatalf("Emit(%s): %v", action, err)
		}
	}
	keyed := audit.AuditEvent{Action: "claim", Attributes: map[string]any{"claim": "c1"}}
	if appended, err := held.EmitOnce(ctx, keyed, "claim"); err != nil || !appended {
		t.Fatalf("first EmitOnce = %v, %v; want appended", appended, err)
	}
	if appended, err := held.EmitOnce(ctx, keyed, "claim"); err != nil || appended {
		t.Fatalf("second EmitOnce = %v, %v; want the held event matched", appended, err)
	}
	if opened != 0 || len(ring.Snapshot()) != 0 {
		t.Fatalf("trail opened %d times holding %d records before openLive; want neither", opened, len(ring.Snapshot()))
	}
	if err := held.openLive(ctx); err != nil {
		t.Fatalf("openLive: %v", err)
	}
	if err := held.Emit(ctx, audit.AuditEvent{Action: "serve"}); err != nil {
		t.Fatalf("Emit after open: %v", err)
	}
	var got []string
	for _, ev := range ring.Snapshot() {
		got = append(got, ev.Action)
		if ev.Timestamp.IsZero() {
			t.Errorf("record %s reached the trail without the time it was emitted", ev.Action)
		}
	}
	if want := []string{"unseal", "restore", "claim", "serve"}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] || got[3] != want[3] {
		t.Fatalf("trail records = %v, want %v", got, want)
	}

	never := newHeldTrail(func(context.Context) (audit.AuditLogger, error) {
		t.Fatal("a trail closed before openLive was opened")
		return nil, nil
	})
	if err := never.Emit(ctx, audit.AuditEvent{Action: "unseal"}); err != nil {
		t.Fatal(err)
	}
	if err := never.Close(); err != nil {
		t.Fatal(err)
	}
	var we *audit.WriteError
	if err := never.Emit(ctx, audit.AuditEvent{Action: "late"}); !errors.As(err, &we) {
		t.Fatalf("Emit after Close = %v, want a *audit.WriteError", err)
	}
}

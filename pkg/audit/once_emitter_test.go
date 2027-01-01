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

package audit

import (
	"context"
	"errors"
	"testing"
)

// EmitOnce appends a keyed event once per key on every trail that can
// dedupe, and still appends events with a different key.
func TestEmitOnce(t *testing.T) {
	file, err := NewFileLogger(t.TempDir() + "/audit.log")
	if err != nil {
		t.Fatalf("NewFileLogger: %v", err)
	}
	t.Cleanup(func() { _ = file.Close() })
	trails := map[string]interface {
		OnceEmitter
		AuditLogger
	}{"ring": NewRingBuffer(8), "file": file}
	ctx := context.Background()
	ev := func(id string) AuditEvent {
		return AuditEvent{TenantID: "acme", Resource: "tenant", Action: "tenant_deleted", Outcome: OutcomeSuccess,
			Attributes: map[string]any{"deletion_id": id}}
	}
	for name, trail := range trails {
		t.Run(name, func(t *testing.T) {
			for i, c := range []struct {
				id   string
				want bool
			}{{"d-1", true}, {"d-1", false}, {"d-2", true}} {
				got, err := trail.EmitOnce(ctx, ev(c.id), "deletion_id")
				if err != nil || got != c.want {
					t.Fatalf("EmitOnce #%d(%s) = %v, %v; want %v", i, c.id, got, err, c.want)
				}
			}
			page, err := trail.Query(ctx, Filter{TenantID: "acme", Action: "tenant_deleted"})
			if err != nil || len(page.Events) != 2 {
				t.Fatalf("Query = %v, %v; want two events", page, err)
			}
		})
	}
}

func keyedDeletion(id string) AuditEvent {
	return AuditEvent{TenantID: "acme", Resource: "tenant", Action: "tenant_deleted", Outcome: OutcomeSuccess,
		Attributes: map[string]any{"deletion_id": id}}
}

// countKeyed counts the events across the whole rotation set whose
// deletion_id is id.
func countKeyed(t *testing.T, l *ChainFileLogger, id string) int {
	t.Helper()
	paths, _, err := rotationSetFiles(l.dir, l.path)
	if err != nil {
		t.Fatalf("rotationSetFiles: %v", err)
	}
	n := 0
	for _, p := range paths {
		evs, err := scanFile(l.dir, p, Filter{TenantID: "acme", Action: "tenant_deleted"})
		if err != nil {
			t.Fatalf("scanFile %s: %v", p, err)
		}
		for _, ev := range evs {
			if got, _ := ev.Attributes["deletion_id"].(string); got == id {
				n++
			}
		}
	}
	return n
}

// TestEmitOnce_ExistingMatchIsReportedOnlyOnceSynced: a line whose fsync
// failed is readable but not durable, so a retry of the same keyed event
// syncs before it answers "already held" (go-qrdb#1783).
func TestEmitOnce_ExistingMatchIsReportedOnlyOnceSynced(t *testing.T) {
	ioErr := errors.New("input/output error")
	for _, c := range []struct {
		name      string
		failSyncs int
	}{{"sync recovers", 1}, {"sync keeps failing", 1 << 30}} {
		t.Run(c.name, func(t *testing.T) {
			l, err := NewFileLogger(t.TempDir() + "/audit.log")
			if err != nil {
				t.Fatalf("NewFileLogger: %v", err)
			}
			t.Cleanup(func() { _ = l.Close() })
			syncs, fails := 0, c.failSyncs
			l.syncFunc = func() error {
				syncs++
				if fails > 0 {
					fails--
					return ioErr
				}
				return nil
			}
			ctx := context.Background()
			var we *WriteError
			if got, err := l.EmitOnce(ctx, keyedDeletion("d-1"), "deletion_id"); !errors.As(err, &we) || got {
				t.Fatalf("first EmitOnce = %v, %v; want a *WriteError", got, err)
			}
			before := syncs
			got, err := l.EmitOnce(ctx, keyedDeletion("d-1"), "deletion_id")
			if syncs != before+1 {
				t.Fatalf("retry synced %d times, want once", syncs-before)
			}
			if c.failSyncs == 1 {
				if err != nil || got {
					t.Fatalf("retry EmitOnce = %v, %v; want false, nil", got, err)
				}
			} else if !errors.As(err, &we) || got {
				t.Fatalf("retry EmitOnce with sync failing = %v, %v; want a *WriteError", got, err)
			}
			if n := countKeyed(t, l, "d-1"); n != 1 {
				t.Fatalf("events with deletion_id d-1 = %d, want one", n)
			}
		})
	}
}

// TestEmitOnce_DedupsAcrossRotatedArchives: an event that ordinary traffic
// rotated into an archive before the retry is still found (go-qrdb#1783).
func TestEmitOnce_DedupsAcrossRotatedArchives(t *testing.T) {
	l, err := NewFileLogger(t.TempDir()+"/audit.log", WithMaxBytes(512))
	if err != nil {
		t.Fatalf("NewFileLogger: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	ctx := context.Background()
	if got, err := l.EmitOnce(ctx, keyedDeletion("x"), "deletion_id"); err != nil || !got {
		t.Fatalf("first EmitOnce = %v, %v; want appended", got, err)
	}
	for i := 0; i < 8; i++ {
		if err := l.Emit(ctx, AuditEvent{TenantID: "acme", Resource: "kv", Action: "put", Outcome: OutcomeSuccess}); err != nil {
			t.Fatalf("Emit %d: %v", i, err)
		}
	}
	active, err := scanFile(l.dir, l.path, Filter{TenantID: "acme", Action: "tenant_deleted"})
	if err != nil || len(active) != 0 {
		t.Fatalf("active file tenant_deleted = %v, %v; want the event rotated out", active, err)
	}
	if got, err := l.EmitOnce(ctx, keyedDeletion("x"), "deletion_id"); err != nil || got {
		t.Fatalf("retry EmitOnce = %v, %v; want false, nil", got, err)
	}
	if n := countKeyed(t, l, "x"); n != 1 {
		t.Fatalf("events with deletion_id x across the rotation set = %d, want one", n)
	}
}

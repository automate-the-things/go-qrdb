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
	"sync"
	"testing"
	"time"
)

// TestEmitOnce_ArchiveScanDoesNotBlockEmit: EmitOnce scans the rotation
// archives without the writer's lock, so an Emit -- every authorized
// request's audit record -- completes while an EmitOnce is still walking the
// archives (go-qrdb#1972).
func TestEmitOnce_ArchiveScanDoesNotBlockEmit(t *testing.T) {
	l, err := NewFileLogger(t.TempDir()+"/audit.log", WithMaxBytes(512))
	if err != nil {
		t.Fatalf("NewFileLogger: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	ctx := context.Background()
	if got, err := l.EmitOnce(ctx, keyedDeletion("x"), "deletion_id"); err != nil || !got {
		t.Fatalf("first EmitOnce = %v, %v; want appended", got, err)
	}
	put := AuditEvent{TenantID: "acme", Resource: "kv", Action: "put", Outcome: OutcomeSuccess}
	for i := 0; i < 8; i++ {
		if err := l.Emit(ctx, put); err != nil {
			t.Fatalf("Emit %d: %v", i, err)
		}
	}
	// Rotate x into an archive for certain, so the scan below is the
	// cross-file one and not a pass over the active file alone.
	l.mu.Lock()
	rotErr := l.rotate()
	l.mu.Unlock()
	if rotErr != nil {
		t.Fatalf("rotate: %v", rotErr)
	}
	keyed := Filter{TenantID: "acme", Action: "tenant_deleted"}
	if active, err := scanFile(l.dir, l.path, keyed); err != nil || len(active) != 0 {
		t.Fatalf("active file tenant_deleted = %v, %v; want x rotated into an archive", active, err)
	}

	entered, release := make(chan struct{}), make(chan struct{})
	var enter sync.Once
	l.scanFunc = func(path string, f Filter) ([]AuditEvent, error) {
		if path != l.path {
			enter.Do(func() { close(entered) })
			<-release
		}
		return scanFile(l.dir, path, f)
	}
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)

	type result struct {
		appended bool
		err      error
	}
	once := make(chan result, 1)
	go func() {
		got, err := l.EmitOnce(ctx, keyedDeletion("y"), "deletion_id")
		once <- result{got, err}
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("EmitOnce never scanned an archive")
	}

	emitted := make(chan error, 1)
	go func() { emitted <- l.Emit(ctx, put) }()
	select {
	case err := <-emitted:
		if err != nil {
			t.Fatalf("Emit during the archive scan: %v", err)
		}
	case <-time.After(5 * time.Second):
		unblock()
		t.Fatal("Emit waited behind EmitOnce's archive scan")
	}

	unblock()
	if r := <-once; r.err != nil || !r.appended {
		t.Fatalf("EmitOnce = %v, %v; want appended", r.appended, r.err)
	}
	if n := countKeyed(t, l, "y"); n != 1 {
		t.Fatalf("events with deletion_id y = %d, want one", n)
	}
	// x lives only in an archive; the cross-file scan still finds it.
	if got, err := l.EmitOnce(ctx, keyedDeletion("x"), "deletion_id"); err != nil || got {
		t.Fatalf("EmitOnce of the archived x = %v, %v; want false, nil", got, err)
	}
	if n := countKeyed(t, l, "x"); n != 1 {
		t.Fatalf("events with deletion_id x = %d, want one", n)
	}
}

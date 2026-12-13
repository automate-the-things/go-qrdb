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
}

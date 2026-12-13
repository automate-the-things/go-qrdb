package audit

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestChainFileLogger_FsyncRecovery_RefusesAReplacedFile: recovery reopens
// the active name and truncates it to the durable offset. When the name no
// longer leads to the file whose fsync failed -- rotated away or replaced
// under the logger -- recovery refuses and leaves the new file untouched
// (go-qrdb#1972).
func TestChainFileLogger_FsyncRecovery_RefusesAReplacedFile(t *testing.T) {
	h := newPoisonHarness(t, func(n int) bool { return n == 1 })
	ctx := context.Background()
	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); err == nil {
		t.Fatal("the failed fsync must be reported")
	}

	if err := os.Rename(h.path, h.path+".moved"); err != nil {
		t.Fatalf("move: %v", err)
	}
	const replacement = "a file the logger did not write\n"
	if err := os.WriteFile(h.path, []byte(replacement), 0o600); err != nil {
		t.Fatalf("replace: %v", err)
	}

	var we *WriteError
	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "after"}); !errors.As(err, &we) {
		t.Fatalf("emit over a replaced file = %v; want a *WriteError", err)
	}
	data, err := os.ReadFile(h.path)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if string(data) != replacement {
		t.Fatalf("recovery changed the replacement file: %q", data)
	}
	if !h.l.poisoned {
		t.Fatal("a refused recovery must leave the logger poisoned")
	}
}

// TestEmitOnce_RecoversBeforeTheScan: an event whose fsync failed may be
// missing from the file until recovery rewrites it. EmitOnce recovers BEFORE
// it scans, so the retry finds the rewritten event instead of appending it a
// second time behind the rewrite.
func TestEmitOnce_RecoversBeforeTheScan(t *testing.T) {
	h := newPoisonHarness(t, func(n int) bool { return n == 1 })
	ctx := context.Background()
	if got, err := h.l.EmitOnce(ctx, keyedDeletion("z"), "deletion_id"); err == nil || got {
		t.Fatalf("first EmitOnce = %v, %v; want the fsync failure", got, err)
	}
	h.dropUnsynced(t)

	if _, err := h.l.EmitOnce(ctx, keyedDeletion("z"), "deletion_id"); err != nil {
		t.Fatalf("retry EmitOnce: %v", err)
	}
	if n := countKeyed(t, h.l, "z"); n != 1 {
		t.Fatalf("events with deletion_id z = %d, want exactly one", n)
	}
	if err := h.l.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
}

// TestChainFileLogger_AnchorFsyncFailure_PoisonsAndRecovers: a failed fsync
// of the rotation anchor poisons the descriptor like a failed append. The
// rotation stops before the rename, and the same Emit rewrites the anchor on a
// fresh descriptor before it appends, so the anchor the failed fsync lost is
// back in the file and the chain over it verifies.
func TestChainFileLogger_AnchorFsyncFailure_PoisonsAndRecovers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.ndjson")
	l, err := NewFileLogger(path, WithMaxBytes(1))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	ctx := context.Background()
	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "before"}); err != nil {
		t.Fatalf("healthy emit: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	durable := info.Size()
	poisoned := l.f

	syncs := 0
	l.syncFunc = func() error {
		syncs++
		if syncs == 1 {
			// The anchor's fsync: fail it, and lose the bytes it covered.
			if err := os.Truncate(path, durable); err != nil {
				t.Errorf("truncate: %v", err)
			}
			return errors.New("input/output error")
		}
		return l.f.Sync()
	}

	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); err != nil {
		t.Fatalf("emit after the anchor fsync failed: %v", err)
	}
	if l.poisoned {
		t.Fatal("the logger is still poisoned after the emit that recovered it")
	}
	if l.f == poisoned {
		t.Fatal("the emit kept the descriptor whose anchor fsync failed")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	for _, want := range []string{`"before"`, `"during"`, `"action":"` + chainAnchorAction + `"`} {
		if strings.Count(string(data), want) != 1 {
			t.Errorf("%s is not in the active file exactly once: %q", want, data)
		}
	}
	if err := l.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain after the anchor recovery: %v", err)
	}
}

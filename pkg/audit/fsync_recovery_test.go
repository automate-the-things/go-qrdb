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

	// The replacement is exactly the durable offset long, so neither the
	// size check nor the unaccounted-tail check refuses it: only the
	// identity check can.
	if _, err := os.Stat(h.path); err != nil {
		t.Fatalf("stat: %v", err)
	}
	durable := int(h.l.durableSize)
	if durable == 0 {
		t.Fatal("the harness left no durable bytes")
	}
	if err := os.Rename(h.path, h.path+".moved"); err != nil {
		t.Fatalf("move: %v", err)
	}
	replacement := strings.Repeat("r", durable-1) + "\n"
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

// TestChainFileLogger_SingleWriter_SecondOpenRefusedUntilClose: the logger
// is its trail's only writer. A second logger on the same path is refused
// with ErrTrailInUse while the first is live -- recovery truncates past the
// synced offset, which is only safe when no other writer can have appended
// there (go-qrdb#1972) -- and opens normally once the first is closed.
func TestChainFileLogger_SingleWriter_SecondOpenRefusedUntilClose(t *testing.T) {
	h := newPoisonHarness(t, func(int) bool { return false })
	ctx := context.Background()

	other, err := NewFileLogger(h.path)
	if !errors.Is(err, ErrTrailInUse) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("second NewFileLogger on a live trail = %v; want ErrTrailInUse", err)
	}
	var fe *FileError
	if !errors.As(err, &fe) || fe.Path != h.path {
		t.Fatalf("refusal = %v; want a *FileError naming %s", err, h.path)
	}
	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "still-writing"}); err != nil {
		t.Fatalf("the first logger must keep writing after a refused second open: %v", err)
	}

	if err := h.l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := NewFileLogger(h.path)
	if err != nil {
		t.Fatalf("reopen after Close: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if err := reopened.Emit(ctx, AuditEvent{Actor: "b", Action: "after-reopen"}); err != nil {
		t.Fatalf("emit after reopen: %v", err)
	}
	if err := reopened.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain across the reopen: %v", err)
	}
}

// TestChainFileLogger_FsyncRecovery_LostPagesAtUnchangedLengthAreRewritten:
// a failed fsync may drop pages and leave zeros at the file's old length.
// The sole writer truncates to the synced offset and rewrites what it holds,
// rather than refusing forever (go-qrdb#1972).
func TestChainFileLogger_FsyncRecovery_LostPagesAtUnchangedLengthAreRewritten(t *testing.T) {
	h := newPoisonHarness(t, func(n int) bool { return n == 1 })
	ctx := context.Background()
	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); err == nil {
		t.Fatal("the failed fsync must be reported")
	}
	// The failed fsync dropped a page: the file keeps its length, but part
	// of the unsynced record reads back as zeros.
	f, err := os.OpenFile(h.path, os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := f.WriteAt(make([]byte, 8), h.l.durableSize+2); err != nil {
		t.Fatalf("zero a page: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "after"}); err != nil {
		t.Fatalf("emit after a lost page: %v", err)
	}
	if h.l.poisoned {
		t.Fatal("a recovery that rewrote the lost page must clear the poison")
	}
	for _, action := range []string{"before", "during", "after"} {
		assertEventReadsBack(t, h.l, action)
	}
	if err := h.l.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
}

// TestChainFileLogger_FsyncRecovery_RefusesALongerTail: bytes past the synced
// offset beyond everything the logger wrote since are not its own; recovery
// refuses to truncate them and stays poisoned.
func TestChainFileLogger_FsyncRecovery_RefusesALongerTail(t *testing.T) {
	h := newPoisonHarness(t, func(n int) bool { return n == 1 })
	ctx := context.Background()
	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); err == nil {
		t.Fatal("the failed fsync must be reported")
	}
	f, err := os.OpenFile(h.path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := f.Write([]byte(`{"action":"foreign"}` + "\n")); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	var we *WriteError
	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "after"}); !errors.As(err, &we) {
		t.Fatalf("emit over a longer tail = %v; want a *WriteError", err)
	}
	data, err := os.ReadFile(h.path)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if !strings.Contains(string(data), `"foreign"`) {
		t.Fatalf("recovery truncated bytes it did not write: %q", data)
	}
	if !h.l.poisoned {
		t.Fatal("a refused recovery must leave the logger poisoned")
	}
}

// shortenAnchor makes the logger's next rotation anchor write only half its
// bytes, and reports through the returned pointer whether it did.
func shortenAnchor(l *ChainFileLogger) *bool {
	shortened := new(bool)
	l.writeFunc = func(p []byte) (int, error) {
		if !*shortened && strings.Contains(string(p), chainAnchorActor) {
			*shortened = true
			return l.f.Write(p[:len(p)/2])
		}
		return l.f.Write(p)
	}
	return shortened
}

func countFiles(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	return len(entries)
}

func assertEventReadsBack(t *testing.T, l *ChainFileLogger, action string) {
	t.Helper()
	page, err := l.Query(context.Background(), Filter{Action: action})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(page.Events) != 1 {
		t.Fatalf("events with action %q = %d, want 1", action, len(page.Events))
	}
}

// TestChainFileLogger_ShortAnchorAndFailedFsync_NextEventSurvives: a rotation
// anchor written short, then a failed fsync. The torn prefix has no newline;
// kept in the file, the next record would join it into one unreadable line.
// Recovery truncates it away instead, so the next Emit's record reads back
// and the chain verifies.
func TestChainFileLogger_ShortAnchorAndFailedFsync_NextEventSurvives(t *testing.T) {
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
	files := countFiles(t, filepath.Dir(path))
	shortened := shortenAnchor(l)
	syncs := 0
	l.syncFunc = func() error {
		syncs++
		if syncs == 1 {
			return errors.New("input/output error")
		}
		return l.f.Sync()
	}

	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); err != nil {
		t.Fatalf("emit after the short anchor: %v", err)
	}
	if !*shortened {
		t.Fatal("the anchor write was not shortened")
	}
	if got := countFiles(t, filepath.Dir(path)); got != files {
		t.Fatalf("files = %d, want %d: a file ending in a torn anchor was archived", got, files)
	}
	assertEventReadsBack(t, l, "during")
	if err := l.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
}

// TestChainFileLogger_ShortAnchor_SyncedRotationStops: a short anchor whose
// fsync succeeds still records no handoff, so the rotation stops before the
// rename and the torn prefix is truncated away before the next record.
func TestChainFileLogger_ShortAnchor_SyncedRotationStops(t *testing.T) {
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
	files := countFiles(t, filepath.Dir(path))
	shortened := shortenAnchor(l)

	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); err != nil {
		t.Fatalf("emit after the short anchor: %v", err)
	}
	if !*shortened {
		t.Fatal("the anchor write was not shortened")
	}
	if got := countFiles(t, filepath.Dir(path)); got != files {
		t.Fatalf("files = %d, want %d: a file ending in a torn anchor was archived", got, files)
	}
	assertEventReadsBack(t, l, "during")
	if err := l.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
}

// TestChainFileLogger_NoSyncPerWrite_AnchorFsyncFailureStopsRotation: without
// per-write sync a failed anchor fsync still stops the rotation and poisons.
// The rotation syncs the appends before the anchor, so the anchor is the only
// byte recovery has to rewrite. Here the recovery's own fsync fails too, so
// the Emit is refused, nothing is archived, and the next Emit recovers.
func TestChainFileLogger_NoSyncPerWrite_AnchorFsyncFailureStopsRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.ndjson")
	l, err := NewFileLogger(path, WithMaxBytes(1), WithSyncPerWrite(false))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	ctx := context.Background()
	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "before"}); err != nil {
		t.Fatalf("healthy emit: %v", err)
	}
	files := countFiles(t, filepath.Dir(path))
	syncs := 0
	l.syncFunc = func() error {
		syncs++
		// 1: the pre-rotation sync of the appends. 2: the anchor's fsync.
		// 3: the recovery's fsync in the same Emit.
		if syncs == 2 || syncs == 3 {
			return errors.New("input/output error")
		}
		return l.f.Sync()
	}

	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); err == nil {
		t.Fatal("emit after a failed anchor fsync and a failed recovery must be refused")
	}
	if got := countFiles(t, filepath.Dir(path)); got != files {
		t.Fatalf("files = %d, want %d: the rotation renamed after a failed anchor fsync", got, files)
	}
	if !l.poisoned {
		t.Fatal("a failed anchor fsync must poison without per-write sync too")
	}

	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "after"}); err != nil {
		t.Fatalf("the next emit must recover: %v", err)
	}
	if l.poisoned {
		t.Fatal("still poisoned after the emit that recovered")
	}
	assertEventReadsBack(t, l, "after")
	if err := l.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
}

// TestChainFileLogger_NoSyncPerWrite_PreRotationSyncFailureReopens: the sync
// of the appends before the anchor fails. The rotation stops without
// poisoning -- the mode never promised those appends -- and the descriptor
// the failure came from is replaced, so the next Emit still lands.
func TestChainFileLogger_NoSyncPerWrite_PreRotationSyncFailureReopens(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.ndjson")
	l, err := NewFileLogger(path, WithMaxBytes(1), WithSyncPerWrite(false))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	ctx := context.Background()
	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "before"}); err != nil {
		t.Fatalf("healthy emit: %v", err)
	}
	files := countFiles(t, filepath.Dir(path))
	old := l.f
	l.syncFunc = func() error { return errors.New("input/output error") }

	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); err != nil {
		t.Fatalf("emit: %v", err)
	}
	if l.poisoned {
		t.Fatal("a failed pre-rotation sync must not poison")
	}
	if l.f == old {
		t.Fatal("the descriptor whose fsync failed was kept")
	}
	if got := countFiles(t, filepath.Dir(path)); got != files {
		t.Fatalf("files = %d, want %d", got, files)
	}
	assertEventReadsBack(t, l, "during")
}

// TestChainFileLogger_ShortAppend_IsCutBeforeTheNextRecord: a short event
// write leaves a line prefix with no newline. It is not a record and not an
// unsynced byte: the next Emit cuts it off before appending, and a recovery
// from a later failed fsync does not replay it into the record after it.
func TestChainFileLogger_ShortAppend_IsCutBeforeTheNextRecord(t *testing.T) {
	h := newPoisonHarness(t, func(n int) bool { return n == 1 })
	ctx := context.Background()
	write := h.l.writeFunc
	h.l.writeFunc = func(p []byte) (int, error) {
		h.l.writeFunc = write
		return h.l.f.Write(p[:len(p)/2])
	}
	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "torn"}); err == nil {
		t.Fatal("a short append must be reported")
	}
	if len(h.l.unsynced) != 0 {
		t.Fatalf("the torn prefix was kept as %d unsynced bytes", len(h.l.unsynced))
	}
	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); err == nil {
		t.Fatal("the failed fsync must be reported")
	}
	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "after"}); err != nil {
		t.Fatalf("emit after the recovery: %v", err)
	}
	for _, action := range []string{"before", "during", "after"} {
		assertEventReadsBack(t, h.l, action)
	}
	page, err := h.l.Query(ctx, Filter{Action: "torn"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(page.Events) != 0 {
		t.Fatal("the torn record must not read back")
	}
	if err := h.l.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
}

// TestChainFileLogger_ShortAppend_CutFailureRefusesTheNextRecord: when the
// torn prefix cannot be cut, the next record is refused rather than joined
// onto it.
func TestChainFileLogger_ShortAppend_CutFailureRefusesTheNextRecord(t *testing.T) {
	h := newPoisonHarness(t, func(int) bool { return false })
	ctx := context.Background()
	write := h.l.writeFunc
	h.l.writeFunc = func(p []byte) (int, error) {
		h.l.writeFunc = write
		n, _ := h.l.f.Write(p[:len(p)/2])
		return n, errors.New("no space left on device")
	}
	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "torn"}); err == nil {
		t.Fatal("a short append must be reported")
	}
	live := h.l.f
	ro, err := os.Open(h.path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	h.l.f = ro // Truncate on a read-only descriptor fails
	var we *WriteError
	err = h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "refused"})
	h.l.f = live
	_ = ro.Close()
	if !errors.As(err, &we) {
		t.Fatalf("emit over an uncut torn prefix = %v; want a *WriteError", err)
	}
	if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "after"}); err != nil {
		t.Fatalf("emit once the cut succeeds: %v", err)
	}
	assertEventReadsBack(t, h.l, "after")
	if err := h.l.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
}

// TestChainFileLogger_NoSyncPerWrite_EmptyReopenResumesFromTheDurableDigest:
// after a successful rotation, a failed pre-rotation fsync that lost every
// append to the new active file reopens it empty. The next record links to
// the digest at the last good sync -- the archive's handoff -- not to the
// lost appends', so the set verifies across the rotation.
func TestChainFileLogger_NoSyncPerWrite_EmptyReopenResumesFromTheDurableDigest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.ndjson")
	l, err := NewFileLogger(path, WithSyncPerWrite(false))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	ctx := context.Background()
	emit := func(action string) {
		t.Helper()
		if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: action}); err != nil {
			t.Fatalf("emit %s: %v", action, err)
		}
	}
	emit("first")
	l.maxBytes = 1
	emit("rotated") // a real, successful rotation
	l.maxBytes = 1 << 20
	emit("lost")
	if got := countFiles(t, filepath.Dir(path)); got < 3 {
		t.Fatalf("files = %d; the test needs an archive, the active file and the lock", got)
	}

	l.syncFunc = func() error {
		l.syncFunc = nil
		if err := os.Truncate(path, 0); err != nil {
			t.Errorf("truncate: %v", err)
		}
		return errors.New("input/output error")
	}
	l.maxBytes = 1
	emit("after")

	assertEventReadsBack(t, l, "after")
	if err := l.VerifyChain(ctx); err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
	if _, err := l.VerifyChainSet(ctx); err != nil {
		t.Fatalf("VerifyChainSet across the rotation: %v", err)
	}
}

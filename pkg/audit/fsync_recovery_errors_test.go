// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The error paths of the fsync recovery and of the EmitOnce scans
// (go-qrdb#1972).

package audit

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// poisonedHarness returns a harness whose first record after the healthy one
// failed its fsync, so the logger is poisoned and the next write recovers.
func poisonedHarness(t *testing.T, failSync func(n int) bool) *poisonHarness {
	t.Helper()
	h := newPoisonHarness(t, failSync)
	if err := h.l.Emit(context.Background(), AuditEvent{Actor: "a", Action: "during"}); err == nil {
		t.Fatal("the failed fsync must be reported")
	}
	if !h.l.poisoned {
		t.Fatal("a failed fsync must poison the logger")
	}
	return h
}

// assertRecoveryRefused checks that an Emit over a recovery that cannot
// complete returns *WriteError, appends nothing and leaves the logger
// poisoned.
func assertRecoveryRefused(t *testing.T, h *poisonHarness) {
	t.Helper()
	var we *WriteError
	if err := h.l.Emit(context.Background(), AuditEvent{Actor: "a", Action: "refused"}); !errors.As(err, &we) {
		t.Fatalf("emit while the recovery fails = %v, want *WriteError", err)
	}
	if !h.l.poisoned {
		t.Fatal("a failed recovery must leave the logger poisoned")
	}
	if data, err := os.ReadFile(h.path); err == nil && strings.Contains(string(data), `"refused"`) {
		t.Fatalf("a record was appended over a failed recovery: %q", data)
	}
}

// TestRecoverPoisoned_MissingFileIsNotRecreated: recovery opens the active
// file without O_CREATE, so a file that vanished after the failed fsync is an
// error and no empty file is created in its place.
func TestRecoverPoisoned_MissingFileIsNotRecreated(t *testing.T) {
	h := poisonedHarness(t, func(n int) bool { return n == 1 })
	if err := os.Remove(h.path); err != nil {
		t.Fatalf("remove: %v", err)
	}
	assertRecoveryRefused(t, h)
	if _, err := os.Stat(h.path); !os.IsNotExist(err) {
		t.Fatalf("recovery recreated the missing active file: %v", err)
	}
	if h.l.f != nil {
		t.Fatal("a failed recovery must leave no descriptor behind")
	}
}

// TestRecoverPoisoned_FileShorterThanDurable: a file that lost bytes which
// were already synced cannot be repaired by truncating to the durable offset;
// recovery refuses and leaves the file as it found it.
func TestRecoverPoisoned_FileShorterThanDurable(t *testing.T) {
	h := poisonedHarness(t, func(n int) bool { return n == 1 })
	short := h.durable - 1
	if err := os.Truncate(h.path, short); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	assertRecoveryRefused(t, h)
	info, err := os.Stat(h.path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Size() != short {
		t.Fatalf("file size after the refused recovery = %d, want %d", info.Size(), short)
	}
}

// TestRecoverPoisoned_RewriteFails: when rewriting the unsynced bytes on the
// fresh descriptor fails, or writes short, recovery fails and the next Emit
// retries it; once the disk recovers the trail holds every record once.
func TestRecoverPoisoned_RewriteFails(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(l *ChainFileLogger, p []byte) (int, error)
	}{
		{"error", func(*ChainFileLogger, []byte) (int, error) { return 0, errors.New("no space left on device") }},
		{"short", func(l *ChainFileLogger, p []byte) (int, error) { return l.f.Write(p[:len(p)-1]) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := poisonedHarness(t, func(n int) bool { return n == 1 })
			h.dropUnsynced(t)
			h.l.writeFunc = func(p []byte) (int, error) { return tc.write(h.l, p) }
			assertRecoveryRefused(t, h)

			h.l.writeFunc = nil
			h.dropUnsynced(t)
			ctx := context.Background()
			if err := h.l.Emit(ctx, AuditEvent{Actor: "a", Action: "after"}); err != nil {
				t.Fatalf("emit once the disk recovers: %v", err)
			}
			data, err := os.ReadFile(h.path)
			if err != nil {
				t.Fatalf("read back: %v", err)
			}
			for _, want := range []string{`"before"`, `"during"`, `"after"`} {
				if strings.Count(string(data), want) != 1 {
					t.Errorf("record %s is not in the trail exactly once: %q", want, data)
				}
			}
			if err := h.l.VerifyChain(ctx); err != nil {
				t.Fatalf("VerifyChain after the recovery: %v", err)
			}
		})
	}
}

// TestChainFileLogger_AnchorFsyncFailure_RecoveryFails: when the rotation
// anchor's fsync fails and the recovery's fsync fails too, the Emit that
// rotated returns *WriteError without appending its record, and the logger
// stays poisoned.
func TestChainFileLogger_AnchorFsyncFailure_RecoveryFails(t *testing.T) {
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
	l.syncFunc = func() error { return errors.New("input/output error") }

	var we *WriteError
	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "during"}); !errors.As(err, &we) {
		t.Fatalf("emit while the anchor recovery fails = %v, want *WriteError", err)
	}
	if !l.poisoned {
		t.Fatal("a failed anchor recovery must leave the logger poisoned")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if strings.Contains(string(data), `"during"`) {
		t.Fatalf("a record was appended after an anchor whose recovery failed: %q", data)
	}
}

// TestEmitOnce_ScanErrors: a failure to read the active file or an archive
// while looking for the keyed event is *WriteError, and nothing is emitted.
func TestEmitOnce_ScanErrors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		archive bool
	}{
		{"active", false},
		{"archive", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "audit.ndjson")
			l, err := NewFileLogger(path)
			if err != nil {
				t.Fatalf("new: %v", err)
			}
			t.Cleanup(func() { _ = l.Close() })
			if tc.archive {
				archive := filepath.Join(filepath.Dir(path), "audit-20260101T000000Z.ndjson")
				if err := os.WriteFile(archive, nil, 0o600); err != nil {
					t.Fatalf("archive: %v", err)
				}
			}
			l.scanFunc = func(p string, f Filter) ([]AuditEvent, error) {
				if (p == path) != tc.archive {
					return nil, errors.New("read: input/output error")
				}
				return scanFile(l.dir, p, f)
			}

			var we *WriteError
			got, err := l.EmitOnce(context.Background(), keyedDeletion("s"), "deletion_id")
			if got || !errors.As(err, &we) {
				t.Fatalf("EmitOnce over a failing scan = %v, %v; want false, *WriteError", got, err)
			}
			l.scanFunc = nil
			if n := countKeyed(t, l, "s"); n != 0 {
				t.Fatalf("events with deletion_id s = %d, want none", n)
			}
		})
	}
}

// TestEmitOnce_ArchiveListingFails: a trail whose directory cannot be listed
// cannot prove the event is absent; EmitOnce returns *WriteError.
func TestEmitOnce_ArchiveListingFails(t *testing.T) {
	h := poisonedHarness(t, func(n int) bool { return n == 1 })
	if err := h.l.Close(); err != nil {
		t.Logf("close: %v", err)
	}
	var we *WriteError
	got, err := h.l.EmitOnce(context.Background(), keyedDeletion("c"), "deletion_id")
	if got || !errors.As(err, &we) {
		t.Fatalf("EmitOnce on a closed logger = %v, %v; want false, *WriteError", got, err)
	}
}

// TestEmitOnce_RotationDuringTheScanRescans: a rotation that completes while
// the unlocked archive scan runs makes EmitOnce scan the archives again under
// the lock, so an event the rotation moved into an archive is still found.
func TestEmitOnce_RotationDuringTheScanRescans(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.ndjson")
	l, err := NewFileLogger(path)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	ctx := context.Background()
	if got, err := l.EmitOnce(ctx, keyedDeletion("r"), "deletion_id"); err != nil || !got {
		t.Fatalf("first EmitOnce = %v, %v; want true, nil", got, err)
	}

	archive := filepath.Join(filepath.Dir(path), "audit-20260101T000000Z.ndjson")
	scans := 0
	if err := os.WriteFile(archive, nil, 0o600); err != nil {
		t.Fatalf("archive: %v", err)
	}
	// The archive the "rotation" produced holds the record by the time the
	// locked rescan reads it.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read active: %v", err)
	}
	l.scanFunc = func(p string, f Filter) ([]AuditEvent, error) {
		if p == archive {
			scans++
			if scans == 1 {
				if err := os.WriteFile(archive, data, 0o600); err != nil {
					t.Errorf("write archive: %v", err)
				}
				l.rotations.Add(2)
				return nil, nil
			}
		}
		return scanFile(l.dir, p, f)
	}

	got, err := l.EmitOnce(ctx, keyedDeletion("r"), "deletion_id")
	if err != nil || got {
		t.Fatalf("EmitOnce after the rotation = %v, %v; want false, nil", got, err)
	}
	if scans != 2 {
		t.Fatalf("archive scans = %d, want the unlocked scan and the locked rescan", scans)
	}
}

// TestEmitOnce_SyncOfTheMatchFails: a keyed event found in the active file is
// reported only once the file is synced; when that fsync fails EmitOnce
// returns *WriteError, poisons the logger and appends nothing.
func TestEmitOnce_SyncOfTheMatchFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.ndjson")
	l, err := NewFileLogger(path)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	ctx := context.Background()
	if got, err := l.EmitOnce(ctx, keyedDeletion("m"), "deletion_id"); err != nil || !got {
		t.Fatalf("first EmitOnce = %v, %v; want true, nil", got, err)
	}
	l.syncFunc = func() error { return errors.New("input/output error") }

	var we *WriteError
	got, err := l.EmitOnce(ctx, keyedDeletion("m"), "deletion_id")
	if got || !errors.As(err, &we) {
		t.Fatalf("EmitOnce whose sync fails = %v, %v; want false, *WriteError", got, err)
	}
	if !l.poisoned {
		t.Fatal("a failed fsync of the match must poison the logger")
	}
	l.syncFunc = nil
	if n := countKeyed(t, l, "m"); n != 1 {
		t.Fatalf("events with deletion_id m = %d, want exactly one", n)
	}
}

// TestChainFileLogger_ReopenSkipsBlankAndCorruptLines: reopening a trail
// whose file holds blank and unparseable lines seeds the chain from the
// records it can read, and Query skips the same lines and honours To.
func TestChainFileLogger_ReopenSkipsBlankAndCorruptLines(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.ndjson")
	// A file in the trail directory that is not part of this trail is left
	// alone by retention pruning.
	other := filepath.Join(dir, "unrelated.txt")
	if err := os.WriteFile(other, []byte("x"), 0o600); err != nil {
		t.Fatalf("unrelated: %v", err)
	}
	old := time.Now().AddDate(0, 0, -365)
	if err := os.Chtimes(other, old, old); err != nil {
		t.Fatalf("chtimes: %v", err)
	}

	l, err := NewFileLogger(path)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	ctx := context.Background()
	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "first"}); err != nil {
		t.Fatalf("emit: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	fh, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := fh.WriteString("\n{not json\n"); err != nil {
		t.Fatalf("append junk: %v", err)
	}
	if err := fh.Close(); err != nil {
		t.Fatalf("close junk: %v", err)
	}

	l, err = NewFileLogger(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	if _, err := os.Stat(other); err != nil {
		t.Fatalf("pruning removed a file outside the trail: %v", err)
	}
	if err := l.Emit(ctx, AuditEvent{Actor: "a", Action: "second"}); err != nil {
		t.Fatalf("emit after reopen: %v", err)
	}

	page, err := l.Query(ctx, Filter{})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(page.Events) != 2 {
		t.Fatalf("query returned %d events, want the two records", len(page.Events))
	}
	page, err = l.Query(ctx, Filter{To: time.Now().AddDate(0, 0, -1)})
	if err != nil {
		t.Fatalf("query with To: %v", err)
	}
	if len(page.Events) != 0 {
		t.Fatalf("query with a past To returned %d events, want none", len(page.Events))
	}
}

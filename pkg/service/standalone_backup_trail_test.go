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

package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
)

// openChainTrail opens the audit trail at path, rotated before every record
// that follows another one.
func openChainTrail(t *testing.T, path string) *audit.ChainFileLogger {
	t.Helper()
	l, err := audit.NewFileLogger(path, audit.WithMaxBytes(1))
	if err != nil {
		t.Fatalf("open the trail: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func emitEvents(t *testing.T, l *audit.ChainFileLogger, actors ...string) {
	t.Helper()
	for _, actor := range actors {
		ev := audit.AuditEvent{Actor: actor, Resource: "barrier", Action: "unseal", Outcome: audit.OutcomeSuccess}
		if err := l.Emit(context.Background(), ev); err != nil {
			t.Fatalf("Emit: %v", err)
		}
	}
}

// trailContents is every file of dir by name, the trail's lock file aside.
func trailContents(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".lock") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out[e.Name()] = string(data)
	}
	return out
}

func writeTrailFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// A trail rotated before the backup comes back on an empty node with its
// rotated files, verifies across all of them, and goes on as one chain.
// Rotating the trail and pruning a rotated file between the cut and the
// export does not change what the backup holds.
func TestStandaloneTrail_RotatedFilesAreBackedUpAndRestored(t *testing.T) {
	ctx := context.Background()
	n := newStandaloneNode(t)
	source := filepath.Dir(n.audit)
	l := openChainTrail(t, n.audit)
	emitEvents(t, l, "alice", "bob", "carol")
	atCut := trailContents(t, source)
	before, err := l.VerifyChainSet(ctx)
	if err != nil || before.Files != 3 || before.Records != 3 {
		t.Fatalf("source trail = %+v, %v; want 3 records in 3 files", before, err)
	}
	// Files beside the trail that are not part of it.
	writeTrailFiles(t, source, map[string]string{"audit-notes.txt": "x", "other-2026.trail": "x"})

	p := n.provider()
	fence := p.fence
	p.fence = BackupFenceFunc(func(ctx context.Context) (func(), error) {
		release, err := fence.Acquire(ctx)
		return func() {
			release()
			emitEvents(t, l, "late", "later")
			if err := os.Remove(before.Order[0]); err != nil {
				t.Error(err)
			}
		}, err
	})
	c, err := p.Capture(ctx, nil)
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if want := int64(len(atCut[filepath.Base(n.audit)])); c.AuditOffset != want {
		t.Errorf("AuditOffset = %d, want the active file's size %d", c.AuditOffset, want)
	}

	same := filepath.Join(t.TempDir(), filepath.Base(n.audit))
	if err := restoreTrail(same, c.Audit); err != nil {
		t.Fatalf("restoreTrail: %v", err)
	}
	if got := trailContents(t, filepath.Dir(same)); !maps.Equal(got, atCut) {
		t.Errorf("restored trail files = %q, want those at the cut %q", got, atCut)
	}

	// The target may name its trail otherwise, and may have created it.
	renamed := filepath.Join(t.TempDir(), "compliance.ndjson")
	writeTrailFiles(t, filepath.Dir(renamed), map[string]string{"compliance.ndjson": ""})
	if err := restoreTrail(renamed, c.Audit); err != nil {
		t.Fatalf("restoreTrail under another name: %v", err)
	}
	for _, path := range []string{same, renamed} {
		restored := openChainTrail(t, path)
		v, err := restored.VerifyChainSet(ctx)
		if err != nil || v.Files != before.Files || v.Records != before.Records || !v.Genesis || v.Handoff != before.Handoff {
			t.Errorf("%s: restored trail = %+v, %v; want the source's %+v", path, v, err, before)
		}
		emitEvents(t, restored, "dave")
		if v, err := restored.VerifyChainSet(ctx); err != nil || v.Records != before.Records+1 {
			t.Errorf("%s: restored trail after a record = %+v, %v; want one chain of %d records", path, v, err, before.Records+1)
		}
	}
}

// A whole-node backup carries the rotated files through its sealed units,
// also when the active file is empty at the cut, and a target that holds only
// a rotated file is refused before anything is imported.
func TestStandaloneBackup_RestoresRotatedTrail(t *testing.T) {
	ctx := context.Background()
	for name, active := range map[string]string{"active file written": "new", "active file empty": ""} {
		t.Run(name, func(t *testing.T) {
			src := newStandaloneNode(t)
			src.put(t, "default/x", "1", src.system)
			want := map[string]string{"audit-1.trail": "old", filepath.Base(src.audit): active}
			writeTrailFiles(t, filepath.Dir(src.audit), want)
			sink := newMapSink()
			info, err := src.restorer(t, sink).CreateBackup(ctx, standaloneOpts(t))
			if err != nil {
				t.Fatalf("CreateBackup: %v", err)
			}

			dst := newStandaloneNode(t)
			if _, err := dst.restorer(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
				t.Fatalf("RestoreBackup: %v", err)
			}
			if got := trailContents(t, filepath.Dir(dst.audit)); !maps.Equal(got, want) {
				t.Errorf("restored trail files = %q, want %q", got, want)
			}

			held := newStandaloneNode(t)
			own := map[string]string{"audit-9.trail": "own"}
			writeTrailFiles(t, filepath.Dir(held.audit), own)
			before := held.state(t)
			if _, err := held.restorer(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); !hasError[*RestoreTargetNotEmptyError](err) {
				t.Errorf("RestoreBackup beside a rotated file = %v, want the target not empty", err)
			}
			if got := trailContents(t, filepath.Dir(held.audit)); !maps.Equal(got, own) || !maps.Equal(held.state(t), before) {
				t.Errorf("the refused restore left the trail files %q and %v", got, held.state(t))
			}
		})
	}
}

// The trail's writer does not pass the write fence, so it may rotate the
// trail while the capture opens it: a capture then holds one state of the
// trail, or is refused.
func TestStandaloneTrail_CaptureDuringRotationsIsOneChain(t *testing.T) {
	ctx := context.Background()
	n := newStandaloneNode(t)
	l := openChainTrail(t, n.audit)
	emitEvents(t, l, "first")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 60 {
			ev := audit.AuditEvent{Actor: fmt.Sprint(i), Resource: "barrier", Action: "unseal", Outcome: audit.OutcomeSuccess}
			if err := l.Emit(ctx, ev); err != nil {
				t.Errorf("Emit: %v", err)
			}
		}
	}()
	defer func() { <-done }()
	for running := true; running; {
		select {
		case <-done:
			running = false // one capture more, of the trail at rest
		default:
		}
		c, err := n.provider().Capture(ctx, nil)
		if err != nil {
			if !running || !errors.Is(err, errTrailRotating) && !errors.Is(err, errTrailNoActive) {
				t.Fatalf("Capture: %v", err)
			}
			continue
		}
		path := filepath.Join(t.TempDir(), "audit.trail")
		if err := restoreTrail(path, c.Audit); err != nil {
			t.Fatalf("restoreTrail: %v", err)
		}
		restored := openChainTrail(t, path)
		if v, err := restored.VerifyChainSet(ctx); err != nil || !v.Genesis {
			t.Fatalf("captured trail = %+v, %v; want one whole chain", v, err)
		}
		if err := restored.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// A trail whose files cannot all be read refuses the backup, with an error
// that names the file.
func TestStandaloneTrail_UnreadableFileRefusesTheBackup(t *testing.T) {
	const rotated = "audit-2026-12-29-000.trail"
	link := func(target string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) {
			if err := os.Symlink(target, filepath.Join(dir, rotated)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, tc := range map[string]struct {
		files   map[string]string
		prepare func(t *testing.T, dir string)
		text    string
		want    error
	}{
		"link to itself": {
			files: map[string]string{"audit.trail": "active"}, prepare: link(rotated),
			text: rotated, want: syscall.ELOOP,
		},
		"link to nothing": {
			files: map[string]string{"audit.trail": "active"}, prepare: link("gone"),
			text: rotated, want: os.ErrNotExist,
		},
		"link out of the directory": {
			files: map[string]string{"audit.trail": "active"}, prepare: link(os.TempDir()),
			text: rotated,
		},
		"not a regular file": {
			files: map[string]string{"audit.trail": "active"}, prepare: link("."),
			text: rotated + ": it is not a regular file",
		},
		"active file missing": {
			files: map[string]string{rotated: "old"},
			text:  "audit.trail", want: errTrailNoActive,
		},
	} {
		t.Run(name, func(t *testing.T) {
			n := newStandaloneNode(t)
			writeTrailFiles(t, filepath.Dir(n.audit), tc.files)
			if tc.prepare != nil {
				tc.prepare(t, filepath.Dir(n.audit))
			}
			c, err := n.provider().Capture(context.Background(), nil)
			if c != nil || err == nil || !strings.Contains(err.Error(), tc.text) || tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("Capture = %v, %v; want an error with %q that wraps %v", c, err, tc.text, tc.want)
			}
			if !n.fence.TryLock() {
				t.Error("the refused capture left the fence held")
			}
		})
	}
}

func TestOpenTrail_NoTrailAndCanceledWait(t *testing.T) {
	dir := t.TempDir()
	for _, path := range []string{"", filepath.Join(dir, "audit.trail"), filepath.Join(dir, "missing", "audit.trail")} {
		if files, err := openTrail(context.Background(), path); len(files) != 0 || err != nil {
			t.Errorf("openTrail(%q) = %v, %v; want no trail", path, files, err)
		}
	}
	writeTrailFiles(t, dir, map[string]string{"audit-1.trail": "old"})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := openTrail(ctx, filepath.Join(dir, "audit.trail")); !errors.Is(err, context.Canceled) {
		t.Errorf("openTrail = %v; want the wait for the active file canceled", err)
	}
	// Reading the trail stops with its context too.
	writeTrailFiles(t, dir, map[string]string{"audit.trail": "new"})
	files, err := openTrail(context.Background(), filepath.Join(dir, "audit.trail"))
	if err != nil {
		t.Fatal(err)
	}
	if data, err := encodeTrail(ctx, files); data != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("encodeTrail = %q, %v; want it canceled", data, err)
	}
	if err := closeTrail(files); err != nil {
		t.Error(err)
	}
}

// frameTrail frames suffix and content pairs as a backup holds them.
func frameTrail(parts ...string) []byte {
	var out []byte
	for _, p := range parts {
		out = append(append(out, byte(len(p))), p...)
	}
	return out
}

// A refused or failed restore leaves the target as it was.
func TestRestoreTrail_Refusals(t *testing.T) {
	good := frameTrail("-1", "old", "", "new")
	for name, tc := range map[string]struct {
		target map[string]string
		data   []byte
		text   string
	}{
		"target holds a trail":        {map[string]string{"audit.trail": "own"}, good, "already holds the trail file audit.trail"},
		"target holds a rotated file": {map[string]string{"audit-9.trail": ""}, good, "already holds the trail file audit-9.trail"},
		"no active file":              {nil, frameTrail("-1", "old"), "the active file is not the last one"},
		"active file first":           {nil, frameTrail("", "new", "-1", "old"), "the active file is not the last one"},
		"name leaves the directory":   {nil, frameTrail("-/../../x", "old", "", "new"), "does not name a rotated file"},
		"name of another file":        {nil, frameTrail("x", "old", "", "new"), "does not name a rotated file"},
		"cut in a name":               {nil, []byte{5, '-'}, "read the name of audit trail file 0"},
		"cut in a file":               {nil, good[:len(good)-1], "read audit trail file 1"},
		"a file twice":                {nil, frameTrail("-1", "old", "-1", "old", "", "new"), "audit-1.trail"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeTrailFiles(t, dir, tc.target)
			err := restoreTrail(filepath.Join(dir, "audit.trail"), tc.data)
			if err == nil || !strings.Contains(err.Error(), tc.text) {
				t.Errorf("restoreTrail = %v; want an error with %q", err, tc.text)
			}
			if got := trailContents(t, dir); !maps.Equal(got, tc.target) {
				t.Errorf("target after the refusal = %q, want %q", got, tc.target)
			}
		})
	}

	dir := t.TempDir()
	if err := restoreTrail(filepath.Join(dir, "audit.trail"), nil); err != nil || len(trailContents(t, dir)) != 0 {
		t.Errorf("restoreTrail of no trail = %v; want nothing written", err)
	}
	if err := restoreTrail(filepath.Join(dir, "missing", "audit.trail"), good); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("restoreTrail = %v; want the missing directory reported", err)
	}
}

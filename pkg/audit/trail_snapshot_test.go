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
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/trailhook"
)

// readSnapshot takes a snapshot of the trail at path and returns its bytes.
func readSnapshot(t *testing.T, path string) []byte {
	t.Helper()
	trail, err := trailhook.Snapshot(path)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if trail == nil {
		t.Fatal("Snapshot reports no trail")
	}
	data, err := trail.Read()
	if err := errors.Join(err, trail.Close()); err != nil {
		t.Fatalf("read the snapshot: %v", err)
	}
	return data
}

// wantOneChain writes data as the trail of a new directory, appends to it
// with a logger, and checks that the result is one chain from the first
// record on with records records before the appended one.
func wantOneChain(t *testing.T, data []byte, records int64) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "audit.ndjson")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	l, err := NewFileLogger(path)
	if err != nil {
		t.Fatalf("NewFileLogger over the snapshot: %v", err)
	}
	defer func() { _ = l.Close() }()
	emitN(t, l, 1, "after")
	chain, err := l.VerifyChainSet(context.Background())
	if err != nil {
		t.Fatalf("the snapshot is not one chain: %v", err)
	}
	if !chain.Genesis || chain.Records != records+1 {
		t.Errorf("the snapshot holds %d records, from the first on: %t; want %d", chain.Records-1, chain.Genesis, records)
	}
}

// TestTrailSnapshot_JoinsTheRotationSet checks that a snapshot holds the
// archives and the active file as one chain, with the logger open, with it
// closed, and after failed renames left an anchor inside a file.
func TestTrailSnapshot_JoinsTheRotationSet(t *testing.T) {
	tests := []struct {
		name string
		emit func(t *testing.T, l *ChainFileLogger)
		// anchors is how many anchors the joined trail keeps.
		anchors int
	}{
		{name: "rotated", emit: func(t *testing.T, l *ChainFileLogger) {
			emitN(t, l, 12, "put")
		}},
		{name: "an anchor of a failed rename", anchors: 1, emit: func(t *testing.T, l *ChainFileLogger) {
			l.mu.Lock()
			l.renameFunc = func(string, string) error { return os.ErrPermission }
			l.mu.Unlock()
			emitN(t, l, 4, "put")
			l.mu.Lock()
			l.renameFunc, l.rotateRetryAt = nil, time.Time{}
			l.mu.Unlock()
			emitN(t, l, 8, "put")
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l, dir, path := rotatingLogger(t, 800)
			defer func() { _ = l.Close() }()
			tt.emit(t, l)
			if n := len(setFiles(t, dir)); n < 3 {
				t.Fatalf("%d files; the case needs archives", n)
			}
			open := readSnapshot(t, path)
			wantOneChain(t, open, 12)
			if n := bytes.Count(open, []byte(`"action":"chain-anchor"`)); n != tt.anchors {
				t.Errorf("the snapshot holds %d anchors, want %d", n, tt.anchors)
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			if closed := readSnapshot(t, path); !bytes.Equal(closed, open) {
				t.Errorf("the snapshot of the closed trail has %d bytes, want the same %d", len(closed), len(open))
			}
		})
	}
}

// TestTrailSnapshot_WaitsForTheRotation checks that a snapshot asked for
// between the rename of the active file and the opening of the next one is
// taken after the rotation, with every record.
func TestTrailSnapshot_WaitsForTheRotation(t *testing.T) {
	l, _, path := rotatingLogger(t, 800)
	defer func() { _ = l.Close() }()
	renamed, release := make(chan struct{}), make(chan struct{})
	l.mu.Lock()
	l.renameFunc = func(from, to string) error {
		err := os.Rename(from, to)
		close(renamed)
		<-release
		l.renameFunc = nil
		return err
	}
	l.mu.Unlock()

	const records = 4
	emitted := make(chan error, 1)
	go func() {
		for range records {
			if err := l.Emit(context.Background(), testEvent("alice", "kv", "put")); err != nil {
				emitted <- err
				return
			}
		}
		emitted <- nil
	}()
	select {
	case <-renamed:
	case err := <-emitted:
		t.Fatalf("no rotation took place: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the active file during the rotation: %v, want it renamed", err)
	}
	type result struct {
		trail trailhook.Trail
		err   error
	}
	taken := make(chan result, 1)
	go func() {
		trail, err := trailhook.Snapshot(path)
		taken <- result{trail, err}
	}()
	select {
	case r := <-taken:
		close(release)
		t.Fatalf("the snapshot did not wait for the rotation: %v, %v", r.trail, r.err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	r := <-taken
	if r.err != nil || r.trail == nil {
		t.Fatalf("Snapshot = %v, %v", r.trail, r.err)
	}
	if err := r.trail.Close(); err != nil {
		t.Error(err)
	}
	if err := <-emitted; err != nil {
		t.Fatal(err)
	}
	wantOneChain(t, readSnapshot(t, path), records)
}

// TestTrailSnapshot_NothingWritten checks a trail that does not exist.
func TestTrailSnapshot_NothingWritten(t *testing.T) {
	dir := t.TempDir()
	for _, path := range []string{filepath.Join(dir, "audit.ndjson"), filepath.Join(dir, "none", "audit.ndjson")} {
		if trail, err := trailhook.Snapshot(path); err != nil || trail != nil {
			t.Errorf("Snapshot(%s) = %v, %v; want no trail", path, trail, err)
		}
	}
}

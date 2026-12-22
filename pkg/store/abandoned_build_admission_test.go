// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/index/pebbleindex"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
)

// TestPebbleStateMachine_AbandonedCleanupRechecksEachCommit records two
// abandoned builds and seals the barrier right after the first one's
// deletion commits: the second deletion is refused, the second build stays
// recorded and its entry stays in storage for a later cleanup.
func TestPebbleStateMachine_AbandonedCleanupRechecksEachCommit(t *testing.T) {
	s, fs := openIndexedSealable(t)
	names := []string{"build_a", "build_b"}
	for _, n := range names {
		start, end := pebbleindex.KeyRange(n)
		if err := beginIndexBuild(s.db, n, start, end); err != nil {
			t.Fatalf("begin build %s: %v", n, err)
		}
		if err := s.db.Set(append(start, "v:k"...), nil, pebble.Sync); err != nil {
			t.Fatalf("entry of %s: %v", n, err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.abandonedBuilds = []abandonedBuild{{name: names[0]}, {name: names[1]}}
	adm, err := s.seals.Admit()
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	defer adm.Done()
	abandonedBuildClearedHook = func(string) { fs.sealed.Store(true) }
	defer func() { abandonedBuildClearedHook = nil }()
	err = s.clearAbandonedBuilds(adm)
	abandonedBuildClearedHook = nil
	if err == nil {
		t.Fatal("cleanup after a seal began during its first deletion succeeded; want the second deletion refused")
	}
	if len(s.abandonedBuilds) != 1 || s.abandonedBuilds[0].name != names[1] {
		t.Fatalf("abandoned builds after the refused cleanup = %+v; want only %s", s.abandonedBuilds, names[1])
	}
	start, _ := pebbleindex.KeyRange(names[1])
	if _, closer, err := s.db.Get(append(start, "v:k"...)); err != nil {
		t.Errorf("entry of %s after the refused cleanup: %v; want it kept", names[1], err)
	} else {
		_ = closer.Close()
	}
}

// TestPebbleStateMachine_RecoverBuildsTakesAdmission closes the store's
// gate right before Open scans for abandoned build markers: the scan reads
// the raw database, so it must be refused rather than read past the
// closed gate, even when it would find no marker.
func TestPebbleStateMachine_RecoverBuildsTakesAdmission(t *testing.T) {
	var gate quiesce.Gate
	fs := &sealableBarrierFS{FS: vfs.NewMem(), gate: &gate}
	s := NewPebbleStateMachine(&pebble.Options{FS: fs})
	recoverBuildsHook = gate.Close
	defer func() { recoverBuildsHook = nil }()
	_, err := s.Open(context.Background(), "sm", nil)
	recoverBuildsHook = nil
	if err == nil {
		_ = s.Close(context.Background())
		t.Fatal("Open with the gate closed before the marker scan succeeded; want the scan refused")
	}
	var oe *OpenError
	if !errors.As(err, &oe) {
		t.Fatalf("Open = %v; want an *OpenError", err)
	}
}

// TestPebbleStateMachine_ClosedWithAbandonedBuildRefusesReads closes a
// store that still records an abandoned build (kept for the recovery on
// reopen): a lookup, a hash and a snapshot each return a *NotOpenError
// promptly rather than retrying the settle for ever.
func TestPebbleStateMachine_ClosedWithAbandonedBuildRefusesReads(t *testing.T) {
	s, _ := openIndexedSealable(t)
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s.mu.Lock()
	s.abandonedBuilds = append(s.abandonedBuilds, abandonedBuild{name: "build_a"})
	s.mu.Unlock()
	reads := map[string]func() error{
		"BytesLookup":     func() error { _, err := s.BytesLookup([]byte("member/1")); return err },
		"GetHash":         func() error { _, err := s.GetHash(); return err },
		"PrepareSnapshot": func() error { _, err := s.PrepareSnapshot(); return err },
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() { done <- read() }()
			select {
			case err := <-done:
				var noe *NotOpenError
				if !errors.As(err, &noe) {
					t.Fatalf("%s on a closed store = %v; want a *NotOpenError", name, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s on a closed store with an abandoned build recorded did not return", name)
			}
		})
	}
}

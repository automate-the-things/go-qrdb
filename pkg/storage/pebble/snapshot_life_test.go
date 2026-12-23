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

package pebble

import (
	"sync"
	"testing"
)

// The owner's Close never closes the Pebble snapshot under a view's Get or
// NewIterator: every read either completes against the live snapshot or is
// refused as closed. Run with -race; without the shared lifetime lock a
// read that passed its closed check uses a closed Pebble snapshot.
func TestSnapshot_OwnerCloseSerializesWithViewReads(t *testing.T) {
	for range 20 {
		s, err := New(&Config{DataDir: t.TempDir()})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := s.Set([]byte("k"), []byte("v")); err != nil {
			t.Fatalf("Set: %v", err)
		}
		snap, err := s.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		view := snap.(*pebbleSnapshot).Admitted(nil)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for range 50 {
					_, _ = view.Get([]byte("k"))
					it := view.NewIterator(nil)
					it.SeekToFirst()
					_ = it.Close()
				}
			}()
		}
		close(start)
		if err := snap.Close(); err != nil {
			t.Errorf("owner Close: %v", err)
		}
		wg.Wait()
		if _, err := view.Get([]byte("k")); err == nil {
			t.Error("view Get after the owner closed = nil error, want closed")
		}
		_ = s.Close()
	}
}

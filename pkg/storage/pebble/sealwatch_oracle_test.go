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
	"context"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
)

// gatedSealReadsStore is sealReadsStore with the store's SealWatch on a real
// quiesce gate, the way TestPebbleStorage_ReadsRefusedFromTheMomentTheGateCloses
// gates it.
func gatedSealReadsStore(t *testing.T, sealed *atomic.Bool) (*PebbleStorage, *quiesce.Gate) {
	t.Helper()
	s := sealReadsStore(t, sealed)
	gate := &quiesce.Gate{}
	s.seals.gate = gate
	s.seals.lease = gate.Register("oracle")
	return s, gate
}

// A DeleteRange with an empty end reads the last key of the range to bound
// it. On a sealed store it must refuse alike whether or not the range holds
// keys, for the store and for a batch, both when the barrier reports sealed
// and while the gate is closed.
func TestPebbleStorage_SealedDeleteRangeRevealsNothing(t *testing.T) {
	ranges := map[string][]byte{
		"an empty range":       []byte("z/"),
		"a range holding keys": []byte("k/"),
	}
	seals := map[string]func(*atomic.Bool, *quiesce.Gate){
		"barrier sealed": func(sealed *atomic.Bool, _ *quiesce.Gate) { sealed.Store(true) },
		"gate closed":    func(_ *atomic.Bool, gate *quiesce.Gate) { gate.Close() },
	}
	for how, seal := range seals {
		var sealed atomic.Bool
		s, gate := gatedSealReadsStore(t, &sealed)
		seal(&sealed, gate)
		for what, start := range ranges {
			wantSealed(t, how+": DeleteRange over "+what, s.DeleteRange(start, nil))
			b := s.Batch()
			wantSealed(t, how+": batch DeleteRange over "+what, b.DeleteRange(start, nil))
			_ = b.Close()
		}
		sealed.Store(false)
		gate.Reopen()
		if v, err := s.Get([]byte("k/1")); err != nil || string(v) != "marker" {
			t.Errorf("%s: after the unseal k/1 = %q, %v; a refused DeleteRange deleted it", how, v, err)
		}
	}
}

// A CAS that waits on casMu while the gate closes must not answer from the
// store: it returns the barrier's *SealedError whether expected matches the
// stored value or not.
func TestPebbleStorage_CompareAndSwapBlockedWhileTheGateClosesRevealsNothing(t *testing.T) {
	for _, expected := range []string{"marker", "other"} {
		s, gate := gatedSealReadsStore(t, new(atomic.Bool))

		type result struct {
			swapped bool
			err     error
		}
		out := make(chan result, 1)
		s.casMu.RLock()
		go func() {
			swapped, err := s.CompareAndSwap(context.Background(), []byte("k/1"), []byte(expected), []byte("next"))
			out <- result{swapped, err}
		}()
		// The CAS is waiting on casMu once its pending Lock refuses a new
		// reader: it is past every check made before the lock.
		for s.casMu.TryRLock() {
			s.casMu.RUnlock()
			runtime.Gosched()
		}
		gate.Close()
		s.casMu.RUnlock()

		r := <-out
		if r.swapped {
			t.Errorf("CAS(expected %q) blocked while the gate closed swapped", expected)
		}
		wantSealed(t, "CAS(expected "+expected+") blocked while the gate closed", r.err)

		gate.Reopen()
		if v, err := s.Get([]byte("k/1")); err != nil || string(v) != "marker" {
			t.Errorf("CAS(expected %q): after the reopen k/1 = %q, %v", expected, v, err)
		}
	}
}

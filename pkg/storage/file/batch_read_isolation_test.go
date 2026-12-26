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

package file

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

// TestGet_NeverObservesAHalfAppliedBatch is the MVCC read shape: each batch
// writes a data record and the revision pointer naming it, and a reader that
// sees the pointer must find the record (go-qrdb#1765: "mvcc: revision N not
// found" under concurrent user writes on the file backend).
func TestGet_NeverObservesAHalfAppliedBatch(t *testing.T) {
	e := newCASEngine(t)
	rev := []byte("rev")
	const commits = 200
	const readers = 4

	var stop atomic.Bool
	var torn atomic.Int64
	var readErr atomic.Value
	var wg sync.WaitGroup
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				ptr, err := e.Get(rev)
				if err != nil {
					readErr.Store(err)
					return
				}
				if ptr == nil {
					continue
				}
				data, err := e.Get([]byte("data/" + string(ptr)))
				if err != nil {
					readErr.Store(err)
					return
				}
				if data == nil {
					torn.Add(1)
				}
			}
		}()
	}

	for n := 1; n <= commits; n++ {
		s := strconv.Itoa(n)
		b := e.Batch()
		if err := b.Set([]byte("data/"+s), []byte("v"+s)); err != nil {
			t.Fatal(err)
		}
		if err := b.Set(rev, []byte(s)); err != nil {
			t.Fatal(err)
		}
		if err := b.Commit(); err != nil {
			t.Fatalf("commit %d: %v", n, err)
		}
	}
	stop.Store(true)
	wg.Wait()

	if err, _ := readErr.Load().(error); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if n := torn.Load(); n > 0 {
		t.Fatalf("%d reads saw a revision pointer whose data record was not yet written", n)
	}
}

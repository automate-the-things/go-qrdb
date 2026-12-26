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

package storage

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/internal/boundediter"
)

// boundedMapReader is a mapReader that claims lazy iterators.
type boundedMapReader struct{ *mapReader }

func (boundedMapReader) IteratesBounded() bool { return true }

// markedMapReader is a mapReader marked lazy the way a backend's store is.
type markedMapReader struct {
	boundediter.Marker
	*mapReader
}

// TestIteratesBounded_BufferedBatch: a buffered batch visits and sorts every
// pending write in its range before the first step, so it is not bounded even
// over a bounded base (#2629).
func TestIteratesBounded_BufferedBatch(t *testing.T) {
	base := boundedMapReader{newMapReader(nil)}
	if !IteratesBounded(base) {
		t.Fatal("the base reports unbounded iterators")
	}
	b := NewBufferedBatch(base, func([]BufferedOp) error { return nil })
	t.Cleanup(func() { _ = b.Close() })
	if IteratesBounded(b) {
		t.Fatal("a buffered batch reports bounded iterators")
	}
}

// TestIteratesBounded_Marker: a reader marked through boundediter is
// bounded, a BoundedReader answers for itself, and any other reader is not
// (#2629).
func TestIteratesBounded_Marker(t *testing.T) {
	if !IteratesBounded(markedMapReader{mapReader: newMapReader(nil)}) {
		t.Error("a marked reader reports unbounded iterators")
	}
	if IteratesBounded(newMapReader(nil)) {
		t.Error("an unmarked reader reports bounded iterators")
	}
	if IteratesBounded(struct {
		BoundedReader
		Reader
	}{unbounded{}, newMapReader(nil)}) {
		t.Error("a BoundedReader that reports false is bounded")
	}
}

// unbounded is a BoundedReader that reports false.
type unbounded struct{}

func (unbounded) IteratesBounded() bool { return false }

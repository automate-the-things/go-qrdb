// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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

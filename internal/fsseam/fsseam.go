// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

// Package fsseam holds the process-wide file-system replacements the
// power-loss harness (pkg/util/fsync/powerloss) installs: the observer told
// about every fsync.Dir, fsync.Rename and fsync.File boundary, and, in the
// subpackages, the file systems Pebble and the raft WAL open on when their
// caller names none. The package is internal so no code outside this module
// can install one; production never does, and every slot is empty there.
package fsseam

import (
	"os"
	"sync/atomic"
)

// Slot is one replaceable value. The zero Slot is empty. It is atomic so a
// read on another goroutine never races an install.
type Slot[T any] struct {
	p atomic.Pointer[T]
}

// Set installs v (a nil interface empties the slot) and returns a function
// that restores what the slot held before.
func (s *Slot[T]) Set(v T) (restore func()) {
	var p *T
	if any(v) != nil {
		p = &v
	}
	prev := s.p.Swap(p)
	return func() { s.p.Store(prev) }
}

// Get returns the installed value and true, or the zero T and false when the
// slot is empty.
func (s *Slot[T]) Get() (T, bool) {
	if p := s.p.Load(); p != nil {
		return *p, true
	}
	var zero T
	return zero, false
}

// SyncObserver is told about each sync boundary fsync.Dir, fsync.Rename and
// fsync.File cross, once the sync has succeeded.
type SyncObserver interface {
	// DirSynced reports that dir was fsynced: the entries in it as they
	// stand now are durable.
	DirSynced(dir string)
	// FileSynced reports that f was fsynced: the bytes it holds now are
	// durable. f is the caller's handle, still open.
	FileSynced(f *os.File)
}

// Observer is the installed SyncObserver, empty in production.
var Observer Slot[SyncObserver]

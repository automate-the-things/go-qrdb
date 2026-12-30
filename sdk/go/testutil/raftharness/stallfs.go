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

package raftharness

import (
	"io/fs"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
)

// StallFS is a waldb.FS over the real filesystem whose file Syncs park while
// a stall is armed: the shape of a WAL fsync stall on a contended disk. Every
// other operation passes through. Open a WAL over it with waldb.WithFS and
// hand the WAL to the host with quicraft.WithLogDB.
type StallFS struct {
	waldb.FS
	stall atomic.Pointer[Stall]
	syncs atomic.Uint64
}

var _ waldb.FS = (*StallFS)(nil)

// NewStallFS returns a StallFS over waldb.DefaultFS with no stall armed.
func NewStallFS() *StallFS {
	return &StallFS{FS: waldb.DefaultFS()}
}

// Stall is one armed fsync stall. Every Sync that starts while it is armed
// parks until Release, or until the bound given to Arm elapses.
type Stall struct {
	fs        *StallFS
	release   chan struct{}
	entered   chan struct{}
	enterOnce sync.Once
	doneOnce  sync.Once
}

// Arm arms a stall that releases itself after bound, so a failing test can
// never park the WAL for longer. Arming while a stall is armed replaces it;
// the earlier stall's parked Syncs stay parked until it is released.
func (f *StallFS) Arm(bound time.Duration) *Stall {
	s := &Stall{fs: f, release: make(chan struct{}), entered: make(chan struct{})}
	f.stall.Store(s)
	// A bound that fires after Release finds the stall released: a no-op.
	time.AfterFunc(bound, s.Release)
	return s
}

// Syncs reports how many file Syncs have completed.
func (f *StallFS) Syncs() uint64 { return f.syncs.Load() }

// OpenFile opens name through the wrapped FS with a stallable Sync.
func (f *StallFS) OpenFile(name string, flag int, perm fs.FileMode) (waldb.File, error) {
	file, err := f.FS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &stallFile{File: file, fs: f}, nil
}

// Open opens name read-only through the wrapped FS with a stallable Sync.
func (f *StallFS) Open(name string) (waldb.File, error) {
	file, err := f.FS.Open(name)
	if err != nil {
		return nil, err
	}
	return &stallFile{File: file, fs: f}, nil
}

// Entered is closed once the first Sync parks on this stall: the WAL write is
// in flight and its fsync has not returned.
func (s *Stall) Entered() <-chan struct{} { return s.entered }

// Release disarms the stall and lets every parked Sync complete. It is safe to
// call more than once.
func (s *Stall) Release() {
	s.doneOnce.Do(func() {
		s.fs.stall.CompareAndSwap(s, nil)
		close(s.release)
	})
}

func (s *Stall) park() {
	s.enterOnce.Do(func() { close(s.entered) })
	<-s.release
}

type stallFile struct {
	waldb.File
	fs *StallFS
}

// Sync parks while a stall is armed, then syncs the file.
func (f *stallFile) Sync() error {
	if s := f.fs.stall.Load(); s != nil {
		s.park()
	}
	err := f.File.Sync()
	f.fs.syncs.Add(1)
	return err
}

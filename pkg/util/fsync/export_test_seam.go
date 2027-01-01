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

package fsync

import "os"

// SetForTest replaces the directory-fsync step of Dir and Rename and returns a
// function restoring the original.
//
// It exists because the durability of a rename is not observable from its
// post-state -- the names on disk are identical whether or not the containing
// directory was synced -- so a caller in another package can only assert the
// property by failing the operation at its boundary. Every caller fixed by
// go-qrdb#268 needs exactly that: an ordinary test cannot tell a durable
// commit point from one that merely looks committed until the power drops.
//
// It is not a general seam: it is unsafe for concurrent use and is restore-only
// via the returned function. It lives in a non-test file because the packages
// that must assert the property are not this one.
//
// A replacement must NOT call Dir or Rename: both route through the function
// being replaced, so a replacement that calls through recurses until the stack
// overflows. A replacement that wants the real sync as well has no way to ask
// for it, deliberately -- the unseamed path is exercised by this package's own
// tests, and a caller asserting durability wants the sync FAILED, not counted.
func SetForTest(fn func(string) error) func() {
	prev := syncDirFn
	syncDirFn = fn
	return func() { syncDirFn = prev }
}

// ObserveForTest installs obs to be told about every sync boundary Dir,
// Rename and File cross, after the sync itself succeeded, and returns a
// function restoring the previous observer. A nil obs removes the observer.
//
// It exists for the power-loss harness (pkg/util/fsync/powerloss): the bytes
// and names on disk after a SIGKILL are the page cache's, not the disk's, so
// a test that wants the state a power loss leaves has to know which of them
// were synced, and when. The sync still runs; the observer only watches.
//
// Like SetForTest it is restore-only via the returned function, and it lives
// in a non-test file because the packages that use it are not this one. The
// observer is called on the syncing goroutine and must not call Dir, Rename
// or File itself.
func ObserveForTest(obs Observer) (restore func()) {
	var p *Observer
	if obs != nil {
		p = &obs
	}
	prev := observer.Swap(p)
	return func() { observer.Store(prev) }
}

// SetRemoveForTest replaces the single-entry removal RemoveAll uses
// (os.Remove), and the one RemoveAllIn uses, with fn, called with the
// entry's path, and returns a function that restores both.
func SetRemoveForTest(fn func(string) error) (restore func()) {
	prev, prevIn := removeFn, removeInFn
	removeFn = fn
	removeInFn = func(_ *os.Root, _, path string) error { return fn(path) }
	return func() { removeFn, removeInFn = prev, prevIn }
}

// SetRemoveInForTest replaces the single-entry removal RemoveAllIn uses
// with fn, called with the entry's path, and returns a function restoring
// the original. Tests in other packages use it to fail (or race) one
// removal of a descriptor-relative tree removal.
func SetRemoveInForTest(fn func(string) error) (restore func()) {
	prev := removeInFn
	removeInFn = func(_ *os.Root, _, path string) error { return fn(path) }
	return func() { removeInFn = prev }
}

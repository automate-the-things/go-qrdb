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

// Package migratefault lets the tests of pkg/server's packages fail a
// tenant encryption migration's store swap, so a test that runs the
// migration over a real standalone home (pkg/server/lifecycle) can drive the
// failure past the journal's commit and the recovery that follows it. It is
// internal to pkg/server: no caller outside the module can set it, and with
// nothing set every swap runs as built.
package migratefault

import "sync/atomic"

var swap atomic.Pointer[func(dir string) error]

// SetSwapStoreDir makes every tenant migration's store swap call fn in place
// of the real swap until the returned restore runs. A nil fn restores the
// real swap.
func SetSwapStoreDir(fn func(dir string) error) (restore func()) {
	if fn == nil {
		prev := swap.Swap(nil)
		return func() { swap.Store(prev) }
	}
	prev := swap.Swap(&fn)
	return func() { swap.Store(prev) }
}

// SwapStoreDir returns the swap SetSwapStoreDir installed, or nil when none
// is set.
func SwapStoreDir() func(dir string) error {
	if fn := swap.Load(); fn != nil {
		return *fn
	}
	return nil
}

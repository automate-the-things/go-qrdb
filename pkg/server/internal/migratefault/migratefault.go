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

// Package migratefault lets the tests of pkg/server's packages fail a
// tenant encryption migration's store swap, or the journal read that
// releases a failed migration's home hold, so a test that runs the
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

var journalRead atomic.Pointer[func(tenantID string) error]

// SetJournalReadFault makes the check that releases a failed migration's
// retained home hold call fn before each read of a tenant's migration
// journal, until the returned restore runs: a non-nil error from fn fails
// that read, and nil lets it run as built. A nil fn restores the real read.
func SetJournalReadFault(fn func(tenantID string) error) (restore func()) {
	if fn == nil {
		prev := journalRead.Swap(nil)
		return func() { journalRead.Store(prev) }
	}
	prev := journalRead.Swap(&fn)
	return func() { journalRead.Store(prev) }
}

// JournalReadFault returns the fault SetJournalReadFault installed, or nil
// when none is set.
func JournalReadFault() func(tenantID string) error {
	if fn := journalRead.Load(); fn != nil {
		return *fn
	}
	return nil
}

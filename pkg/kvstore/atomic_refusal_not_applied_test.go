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

package kvstore

import (
	"errors"
	"testing"
)

// A capability refusal is refused before anything can commit, so it PROVES
// nothing was written: the canonical marker matches ErrNotApplied, exactly as
// GuardedBatchUnsupportedError already did. A caller branching on
// ErrNotApplied therefore stops reconciling a write that cannot appear,
// whichever form the refusal took.
func TestErrAtomicWriteUnsupported_IsNotApplied(t *testing.T) {
	if !errors.Is(ErrAtomicWriteUnsupported, ErrNotApplied) {
		t.Fatal("ErrAtomicWriteUnsupported does not match ErrNotApplied")
	}
	if !errors.Is(ErrAtomicWriteUnsupported, ErrAtomicWriteUnsupported) {
		t.Fatal("the marker must still match itself")
	}
	if errors.Is(ErrNotApplied, ErrAtomicWriteUnsupported) {
		t.Fatal("the relation is one way: not every not-applied write is a missing capability")
	}
	if got, want := ErrAtomicWriteUnsupported.Error(), "kvstore: store does not support atomic conditional writes"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

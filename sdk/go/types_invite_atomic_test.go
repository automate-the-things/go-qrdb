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

package sdk_test

import (
	"errors"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// TestSDK_InviteAtomicRefusalIsTheCanonicalMarker: the invitation store's
// refusal of a non-atomic backend is the one atomic-refusal marker, not a
// package-local copy — sdk.ErrInviteAtomicWriteUnsupported IS
// sdk.ErrKVAtomicWriteUnsupported, and it proves nothing was written.
func TestSDK_InviteAtomicRefusalIsTheCanonicalMarker(t *testing.T) {
	if sdk.ErrInviteAtomicWriteUnsupported != sdk.ErrKVAtomicWriteUnsupported {
		t.Fatalf("ErrInviteAtomicWriteUnsupported (%v) is not ErrKVAtomicWriteUnsupported", sdk.ErrInviteAtomicWriteUnsupported)
	}

	_, err := sdk.NewInviteStore(nonAtomicKVStore{sdk.NewMemoryKVStore()})
	if !errors.Is(err, sdk.ErrKVAtomicWriteUnsupported) {
		t.Fatalf("NewInviteStore(non-atomic) err = %v, want ErrKVAtomicWriteUnsupported", err)
	}
	if !errors.Is(err, sdk.ErrInviteAtomicWriteUnsupported) {
		t.Fatalf("NewInviteStore(non-atomic) err = %v, want ErrInviteAtomicWriteUnsupported", err)
	}
	if !errors.Is(err, sdk.ErrKVNotApplied) {
		t.Fatalf("NewInviteStore(non-atomic) err = %v, want it to match ErrKVNotApplied", err)
	}
}

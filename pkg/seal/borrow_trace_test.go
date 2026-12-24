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

package seal

import (
	"bytes"
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// The recovery strategy's root-key read must not reenter the buffer it borrows.
//
// UnsealRootKey returns the root key as a caller-owned []byte (the
// SealingStrategy contract), so it copies out of the protected buffer. Close
// destroys that buffer, and a Destroy of the buffer from inside its own borrow
// deadlocks (go-qrdb#145) — driven here under the armed guard so a Close moved
// into the read fails rather than wedging every recovery.
func TestRecoveryStrategyUnsealRootKey_TakesNoNestedBorrow(t *testing.T) {
	defer secure.GuardBorrows(t.Fatalf)()

	rootKey := bytes.Repeat([]byte{0x5a}, 32)
	buf, err := secure.NewBufferFromBytes(bytes.Clone(rootKey))
	if err != nil {
		t.Fatalf("NewBufferFromBytes: %v", err)
	}
	strategy, err := newRecoveryStrategyFromBuffer(context.Background(), buf, nil)
	if err != nil {
		t.Fatalf("newRecoveryStrategyFromBuffer: %v", err)
	}

	got, err := strategy.UnsealRootKey(context.Background(), nil, Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKey: %v", err)
	}
	if !bytes.Equal(got, rootKey) {
		t.Error("UnsealRootKey returned different material than was sealed")
	}

	if err := strategy.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// After Close the protected copy is gone, and the read must REFUSE rather
	// than return zeros — the empty-borrow refusal secure.CopyOut adds.
	if _, err := strategy.UnsealRootKey(context.Background(), nil, Credentials{}); err == nil {
		t.Error("UnsealRootKey on a closed strategy returned no error")
	}
}

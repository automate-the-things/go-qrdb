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
	"context"
	"errors"
	"testing"
)

// --------------------------------------------------------------------------
// strategy_shamir.go: UnsealRootKey — 0%
// --------------------------------------------------------------------------

func TestShamirStrategy_UnsealRootKey_AlwaysErrors(t *testing.T) {
	strategy, err := NewShamirStrategy(2, 3)
	if err != nil {
		t.Fatal(err)
	}
	_, err = strategy.UnsealRootKey(context.Background(), &SealedRootKey{}, Credentials{})
	if !errors.Is(err, ErrShamirUnsealRequiresQuorum) {
		t.Errorf("UnsealRootKey: got %v, want ErrShamirUnsealRequiresQuorum", err)
	}
}

func TestShamirStrategy_Close(t *testing.T) {
	strategy, err := NewShamirStrategy(2, 3)
	if err != nil {
		t.Fatal(err)
	}
	if err := strategy.Close(); err != nil {
		t.Fatalf("ShamirStrategy.Close: %v", err)
	}
}

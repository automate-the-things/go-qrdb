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
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// testLogger returns a discard logger shared across all test files.
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// testSoftwareStrategy creates a SoftwareStrategy with a test passphrase.
// Shared across multiple test files.
func testSoftwareStrategy(t *testing.T) *SoftwareStrategy {
	t.Helper()
	s, err := NewSoftwareStrategy(t.Context(), []byte(testMasterPassword))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	return s
}

// testMasterPassword is the passphrase testSoftwareStrategy is BOUND to. A
// bound strategy ignores the credentials Initialize is handed, so this, and
// not those, is the passphrase a blob it seals is wrapped under.
const testMasterPassword = "test-master-password"

// newRecoveryStrategyForTest builds a recovery strategy from a copy of an
// ordinary key slice, leaving the caller's slice untouched.
func newRecoveryStrategyForTest(key []byte, delegate SealingStrategy) (*recoveryStrategy, error) {
	buf, err := secure.NewBufferFromBytes(bytes.Clone(key))
	if err != nil {
		return nil, err
	}
	return newRecoveryStrategyFromBuffer(context.Background(), buf, delegate)
}

func TestItoa(t *testing.T) {
	for in, want := range map[int]string{0: "0", 42: "42", -7: "-7"} {
		if got := itoa(in); got != want {
			t.Errorf("itoa(%d) = %q, want %q", in, got, want)
		}
	}
}

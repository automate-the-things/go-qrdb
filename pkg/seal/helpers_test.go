// Copyright (c) 2026 Jeremy Hahn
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

// Copyright 2026 Jeremy Hahn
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

package main

import (
	"os"
	"path/filepath"
	"testing"
)

// testPINFile writes pin to a fresh 0600 file in t.TempDir and returns
// its path: the PIN source the cmd/qrdb tests use in place of argv.
func testPINFile(t testing.TB, pin string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pin")
	if err := os.WriteFile(path, []byte(pin+"\n"), 0o600); err != nil {
		t.Fatalf("write PIN file: %v", err)
	}
	restrictTestPINFile(t, path)
	return path
}

// testPINInput is a pinInput for flag whose source is a fresh PIN file
// holding pin, for tests that build a flags struct directly.
func testPINInput(t testing.TB, flag, pin string) pinInput {
	t.Helper()
	return pinInput{flag: flag, label: PINName(flag), file: testPINFile(t, pin)}
}

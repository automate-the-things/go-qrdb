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

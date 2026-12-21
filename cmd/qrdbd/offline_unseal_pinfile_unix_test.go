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

//go:build unix

package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestBootRestorePINFile_RefusesWhatQrdbRefuses: offline bootstrap reads
// --restore-so-pin-file and --restore-user-pin-file through pinfile.Read,
// so a group-readable, symlinked or empty PIN file is refused and a 0600
// one read.
func TestBootRestorePINFile_RefusesWhatQrdbRefuses(t *testing.T) {
	dir := t.TempDir()
	private := filepath.Join(dir, "private")
	if err := os.WriteFile(private, []byte("1234\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	shared := filepath.Join(dir, "shared")
	if err := os.WriteFile(shared, []byte("1234\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(shared, 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(private, link); err != nil {
		t.Fatal(err)
	}
	got, err := readRestorePIN(private)
	if err != nil || string(got) != "1234" {
		t.Fatalf("private PIN file: %q %v", got, err)
	}
	if _, err := readRestorePIN(shared); err == nil || !strings.Contains(err.Error(), "chmod 600") {
		t.Fatalf("mode 0644 PIN file: want refusal, got %v", err)
	}
	if _, err := readRestorePIN(link); err == nil {
		t.Fatal("symlinked PIN file: want refusal, got nil")
	}
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readRestorePIN(empty); !errors.Is(err, errEmptyRestorePIN) {
		t.Fatalf("empty PIN file: want errEmptyRestorePIN, got %v", err)
	}
}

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

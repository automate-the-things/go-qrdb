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
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestWriteFileAtomic_FailedWriteKeepsOldFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "acme.bundle")
	if err := os.WriteFile(path, []byte("old bundle"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := atomicWriteFile
	atomicWriteFile = func(f *os.File, data []byte) error {
		_, _ = f.Write(data[:1])
		return errors.New("disk full")
	}
	t.Cleanup(func() { atomicWriteFile = old })
	if err := writeFileAtomic(path, []byte("new bundle")); err == nil {
		t.Fatal("writeFileAtomic succeeded on a failed write")
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "old bundle" {
		t.Fatalf("file = %q, %v; want the old bundle", got, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("directory holds %d entries (%v), want only the old file", len(entries), err)
	}
}

func TestWriteFileAtomic_WritesWithMode0600(t *testing.T) {
	path := filepath.Join(t.TempDir(), "acme.bundle")
	if err := writeFileAtomic(path, []byte("bundle")); err != nil {
		t.Fatalf("writeFileAtomic: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v, want 0600", info.Mode().Perm())
	}
	if got, _ := os.ReadFile(path); string(got) != "bundle" {
		t.Fatalf("content = %q", got)
	}
}

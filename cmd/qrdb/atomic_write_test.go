// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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

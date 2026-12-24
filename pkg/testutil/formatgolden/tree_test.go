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

package formatgolden

import (
	"archive/tar"
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestPackEntries_OrderIndependent proves a multi-object fixture depends only
// on names and bytes, so a store that lists its objects in another order
// still matches its fixture.
func TestPackEntries_OrderIndependent(t *testing.T) {
	a := []Entry{{Name: "b/2", Data: []byte("two")}, {Name: "a", Data: []byte("one")}, {Name: "c", Data: nil}}
	b := []Entry{a[2], a[0], a[1]}
	pa, err := PackEntries(a)
	if err != nil {
		t.Fatalf("PackEntries: %v", err)
	}
	pb, err := PackEntries(b)
	if err != nil {
		t.Fatalf("PackEntries: %v", err)
	}
	if !bytes.Equal(pa, pb) {
		t.Fatal("PackEntries output depends on entry order")
	}
	got, err := UnpackEntries(pa)
	if err != nil {
		t.Fatalf("UnpackEntries: %v", err)
	}
	want := []string{"a", "b/2", "c"}
	if len(got) != len(want) {
		t.Fatalf("got %d entries, want %d", len(got), len(want))
	}
	for i, name := range want {
		if got[i].Name != name {
			t.Fatalf("entry %d = %q, want %q", i, got[i].Name, name)
		}
	}
	if string(got[1].Data) != "two" || len(got[2].Data) != 0 {
		t.Fatalf("entry bytes not preserved: %q %q", got[1].Data, got[2].Data)
	}
}

// TestPackDir_RoundTrip packs a directory, skips the named file, and unpacks
// the archive into another directory that then packs to the same bytes.
func TestPackDir_RoundTrip(t *testing.T) {
	src := t.TempDir()
	if err := os.MkdirAll(filepath.Join(src, "ab", "cd"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "ab", "cd", "rec"), []byte("record"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, ".marker"), []byte("4/plaintext"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, ".lock"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	skipLock := func(name string) bool { return name == ".lock" }
	packed, err := PackDir(src, skipLock)
	if err != nil {
		t.Fatalf("PackDir: %v", err)
	}
	entries, err := UnpackEntries(packed)
	if err != nil {
		t.Fatalf("UnpackEntries: %v", err)
	}
	if len(entries) != 2 || entries[0].Name != ".marker" || entries[1].Name != "ab/cd/rec" {
		t.Fatalf("entries = %+v, want .marker and ab/cd/rec", entries)
	}
	dst := t.TempDir()
	if err := UnpackDir(packed, dst); err != nil {
		t.Fatalf("UnpackDir: %v", err)
	}
	again, err := PackDir(dst, nil)
	if err != nil {
		t.Fatalf("PackDir: %v", err)
	}
	if !bytes.Equal(packed, again) {
		t.Fatal("unpacked directory does not pack to the same archive")
	}
}

// TestUnpackDir_RefusesEscape proves an entry naming a path outside the
// target directory is refused, not written.
func TestUnpackDir_RefusesEscape(t *testing.T) {
	parent := t.TempDir()
	dst := filepath.Join(parent, "dst")
	if err := os.Mkdir(dst, 0o700); err != nil {
		t.Fatal(err)
	}
	packed, err := PackEntries([]Entry{{Name: "../escaped", Data: []byte("x")}})
	if err != nil {
		t.Fatalf("PackEntries: %v", err)
	}
	if err := UnpackDir(packed, dst); err == nil {
		t.Fatal("UnpackDir wrote an entry outside its directory")
	}
	if _, err := os.Stat(filepath.Join(parent, "escaped")); !os.IsNotExist(err) {
		t.Fatalf("escaped file exists or stat failed: %v", err)
	}
}

// TestTree_Errors checks each tree helper reports a bad input instead of
// writing or returning a partial result.
func TestTree_Errors(t *testing.T) {
	// USTAR cannot hold a 300-byte name without a separator to split on.
	if _, err := PackEntries([]Entry{{Name: strings.Repeat("n", 300)}}); err == nil {
		t.Fatal("PackEntries accepted a name USTAR cannot hold")
	}
	if _, err := UnpackEntries([]byte("not a tar archive, just some bytes")); err == nil {
		t.Fatal("UnpackEntries accepted a corrupt archive")
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeDir, Name: "d/", Mode: 0o700}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := UnpackEntries(buf.Bytes()); err == nil || !strings.Contains(err.Error(), "entry d/: not a regular file") {
		t.Fatalf("UnpackEntries of a directory entry: %v", err)
	}
	// A header that declares more bytes than the archive holds.
	full, err := PackEntries([]Entry{{Name: "a", Data: bytes.Repeat([]byte("x"), 1024)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := UnpackEntries(full[:512+100]); err == nil {
		t.Fatal("UnpackEntries accepted a truncated entry")
	}

	if _, err := PackDir(filepath.Join(t.TempDir(), "absent"), nil); err == nil {
		t.Fatal("PackDir of a missing directory succeeded")
	}
	if err := UnpackDir(buf.Bytes(), t.TempDir()); err == nil {
		t.Fatal("UnpackDir accepted a directory entry")
	}
	good, err := PackEntries([]Entry{{Name: "x", Data: []byte("x")}})
	if err != nil {
		t.Fatal(err)
	}
	if err := UnpackDir(good, filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Fatal("UnpackDir into a missing directory succeeded")
	}
	// An entry where the target already holds a directory cannot be written.
	dst := t.TempDir()
	if err := os.Mkdir(filepath.Join(dst, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := UnpackDir(good, dst); err == nil || !strings.Contains(err.Error(), "entry x") {
		t.Fatalf("UnpackDir over a directory: %v", err)
	}
	// An entry whose parent is a file cannot get its directory.
	nested, err := PackEntries([]Entry{{Name: "x/y", Data: []byte("y")}})
	if err != nil {
		t.Fatal(err)
	}
	dst = t.TempDir()
	if err := os.WriteFile(filepath.Join(dst, "x"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := UnpackDir(nested, dst); err == nil || !strings.Contains(err.Error(), "entry x/y") {
		t.Fatalf("UnpackDir under a file: %v", err)
	}
}

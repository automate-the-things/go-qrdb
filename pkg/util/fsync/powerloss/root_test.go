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

//go:build linux

package powerloss

import (
	"os"
	"path/filepath"
	"testing"
)

// TestResetImageRefusesMissingDir: resetImage opens the image directory as an
// os.Root, so a directory that does not exist is an error, not created.
func TestResetImageRefusesMissingDir(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	if err := resetImage(missing); err == nil {
		t.Fatal("resetImage accepted a missing image directory")
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("resetImage created %s: %v", missing, err)
	}
}

// TestResetImageEmptiesTheImage: the manifest, its temporary and the old blobs
// go, and an empty blob directory is made.
func TestResetImageEmptiesTheImage(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{manifestName, manifestName + ".tmp"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, blobDir, "old"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := resetImage(dir); err != nil {
		t.Fatalf("resetImage: %v", err)
	}
	des, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(des) != 1 || des[0].Name() != blobDir || !des[0].IsDir() {
		t.Fatalf("image dir holds %v, want only an empty %s", des, blobDir)
	}
	blobs, err := os.ReadDir(filepath.Join(dir, blobDir))
	if err != nil || len(blobs) != 0 {
		t.Fatalf("blob dir = %v, %v; want empty", blobs, err)
	}
}

// TestUnobservedMissingRootHoldsNothing: a root removed under the recorder has
// nothing unobserved in it.
func TestUnobservedMissingRootHoldsNothing(t *testing.T) {
	r := &Recorder{root: filepath.Join(t.TempDir(), "missing")}
	out, err := r.unobserved()
	if err != nil || out != nil {
		t.Fatalf("unobserved() = %v, %v; want nil, nil", out, err)
	}
}

// TestUnobservedRootNotADirectory: a root that is a file is an error, not an
// empty walk.
func TestUnobservedRootNotADirectory(t *testing.T) {
	p := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := &Recorder{root: p}
	if _, err := r.unobserved(); err == nil {
		t.Fatal("unobserved accepted a root that is a file")
	}
}

// TestOpenWalked: a path under the walked directory opens through the root;
// a path that has no relative form against it is refused.
func TestOpenWalked(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "sub", "f")
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	rt, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rt.Close() }()

	f, err := openWalked(rt, dir, p)
	if err != nil {
		t.Fatalf("openWalked(%s): %v", p, err)
	}
	_ = f.Close()

	// A relative dir against an absolute path has no relative form.
	if _, err := openWalked(rt, "relative", p); err == nil {
		t.Fatal("openWalked accepted a path with no relative form")
	}
	// A path that leaves the root is refused by the root.
	if _, err := openWalked(rt, dir, filepath.Join(filepath.Dir(dir), "outside")); err == nil {
		t.Fatal("openWalked opened a path outside the root")
	}
}

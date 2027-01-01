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

// Package testfs is the file access of tests that work on computed paths. Its
// functions are those of os, except that the caller names the directory they
// work in: each takes a root and names relative to it, and goes through an
// os.Root on that directory. A name that leads out of the root, by ".." or by a
// symlink anywhere in it, is refused. The root must exist, an empty one names no
// directory and is an error, and it is the one path that is followed as given: tests pass their t.TempDir() or a directory they
// made in it.
package testfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// in calls do with an os.Root on root.
func in(root string, do func(dir *os.Root) error) error {
	dir, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	return named(do(dir), root)
}

// named puts root before the names in err, which are relative to it.
func named(err error, root string) error {
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		pathErr.Path = filepath.Join(root, pathErr.Path)
	}
	var linkErr *os.LinkError
	if errors.As(err, &linkErr) {
		linkErr.Old, linkErr.New = filepath.Join(root, linkErr.Old), filepath.Join(root, linkErr.New)
	}
	return err
}

// ReadFile is os.ReadFile of name in root.
func ReadFile(root, name string) (data []byte, err error) {
	err = in(root, func(dir *os.Root) (err error) {
		data, err = dir.ReadFile(name)
		return err
	})
	return data, err
}

// WriteFile is os.WriteFile of name in root.
func WriteFile(root, name string, data []byte, perm os.FileMode) error {
	return in(root, func(dir *os.Root) error { return dir.WriteFile(name, data, perm) })
}

// Lstat is os.Lstat of name in root.
func Lstat(root, name string) (info os.FileInfo, err error) {
	err = in(root, func(dir *os.Root) (err error) {
		info, err = dir.Lstat(name)
		return err
	})
	return info, err
}

// Remove is os.Remove of name in root.
func Remove(root, name string) error {
	return in(root, func(dir *os.Root) error { return dir.Remove(name) })
}

// Mkdir is os.Mkdir of name in root.
func Mkdir(root, name string, perm os.FileMode) error {
	return in(root, func(dir *os.Root) error { return dir.Mkdir(name, perm) })
}

// MkdirAll is os.MkdirAll of name in root. It does not create root.
func MkdirAll(root, name string, perm os.FileMode) error {
	return in(root, func(dir *os.Root) error { return dir.MkdirAll(name, perm) })
}

// Rename is os.Rename of oldName to newName, both in root.
func Rename(root, oldName, newName string) error {
	return in(root, func(dir *os.Root) error { return dir.Rename(oldName, newName) })
}

// HoldMode sets the permission bits of the directory name in root to mode until
// release is called or the test ends, then puts back the mode it had, with its
// setuid, setgid and sticky bits. The name "." is root itself. It holds the directory, not its name, so the directory
// may be moved or removed meanwhile.
func HoldMode(t testing.TB, root, name string, mode os.FileMode) (release func()) {
	t.Helper()
	path := filepath.Join(root, name)
	var held *os.File
	err := in(root, func(dir *os.Root) (err error) {
		held, err = dir.Open(name)
		return err
	})
	if err != nil {
		t.Fatalf("hold the mode of %s: %v", path, err)
	}
	before, err := held.Stat()
	if err == nil {
		err = held.Chmod(mode)
	}
	if err != nil {
		_ = held.Close()
		t.Fatalf("hold the mode of %s: %v", path, err)
	}
	released := false
	release = func() {
		t.Helper()
		if released {
			return
		}
		released = true
		if err := errors.Join(held.Chmod(before.Mode()), held.Close()); err != nil {
			t.Errorf("put back the mode of %s: %v", path, err)
		}
	}
	t.Cleanup(release)
	return release
}

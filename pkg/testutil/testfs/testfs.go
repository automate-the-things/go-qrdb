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
// functions take the arguments of their os namesakes and go through an
// os.Root on a directory above the path, so the entry they reach is one below
// that directory.
package testfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// in calls do with a root on path's directory and path's name in it.
func in(path string, do func(root *os.Root, name string) error) error {
	path = filepath.Clean(path)
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return named(do(root, filepath.Base(path)), path)
}

// named puts path in err, which names it relative to the root.
func named(err error, path string) error {
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		pathErr.Path = path
	}
	return err
}

// ReadFile is os.ReadFile.
func ReadFile(path string) (data []byte, err error) {
	err = in(path, func(root *os.Root, name string) (err error) {
		data, err = root.ReadFile(name)
		return err
	})
	return data, err
}

// WriteFile is os.WriteFile.
func WriteFile(path string, data []byte, perm os.FileMode) error {
	return in(path, func(root *os.Root, name string) error { return root.WriteFile(name, data, perm) })
}

// Lstat is os.Lstat.
func Lstat(path string) (info os.FileInfo, err error) {
	err = in(path, func(root *os.Root, name string) (err error) {
		info, err = root.Lstat(name)
		return err
	})
	return info, err
}

// Remove is os.Remove.
func Remove(path string) error {
	return in(path, func(root *os.Root, name string) error { return root.Remove(name) })
}

// Mkdir is os.Mkdir.
func Mkdir(path string, perm os.FileMode) error {
	return in(path, func(root *os.Root, name string) error { return root.Mkdir(name, perm) })
}

// MkdirAll is os.MkdirAll. Its root is the nearest directory above path that
// exists.
func MkdirAll(path string, perm os.FileMode) error {
	path = filepath.Clean(path)
	dir := filepath.Dir(path)
	root, err := os.OpenRoot(dir)
	for errors.Is(err, fs.ErrNotExist) && dir != filepath.Dir(dir) {
		dir = filepath.Dir(dir)
		root, err = os.OpenRoot(dir)
	}
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	name, err := filepath.Rel(dir, path)
	if err != nil {
		return err
	}
	return named(root.MkdirAll(name, perm), path)
}

// Rename is os.Rename. Its root is the nearest directory above both paths.
func Rename(oldPath, newPath string) error {
	oldPath, newPath = filepath.Clean(oldPath), filepath.Clean(newPath)
	dir := filepath.Dir(oldPath)
	newName, err := filepath.Rel(dir, newPath)
	for err == nil && !filepath.IsLocal(newName) && dir != filepath.Dir(dir) {
		dir = filepath.Dir(dir)
		newName, err = filepath.Rel(dir, newPath)
	}
	if err != nil {
		return err
	}
	oldName, err := filepath.Rel(dir, oldPath)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return root.Rename(oldName, newName)
}

// HoldMode sets dir's permission bits to mode until release is called or the
// test ends, then puts back the bits dir had. It holds the directory itself,
// so dir may be moved or removed meanwhile.
func HoldMode(t testing.TB, dir string, mode os.FileMode) (release func()) {
	t.Helper()
	held, err := os.Open(filepath.Clean(dir))
	if err != nil {
		t.Fatalf("hold the mode of %s: %v", dir, err)
	}
	before, err := held.Stat()
	if err == nil {
		err = held.Chmod(mode)
	}
	if err != nil {
		_ = held.Close()
		t.Fatalf("hold the mode of %s: %v", dir, err)
	}
	released := false
	release = func() {
		t.Helper()
		if released {
			return
		}
		released = true
		if err := errors.Join(held.Chmod(before.Mode().Perm()), held.Close()); err != nil {
			t.Errorf("put back the mode of %s: %v", dir, err)
		}
	}
	t.Cleanup(release)
	return release
}

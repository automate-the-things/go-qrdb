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

package testfs

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func perm(t *testing.T, path string) os.FileMode {
	t.Helper()
	info, err := os.Lstat(path)
	require.NoError(t, err)
	return info.Mode().Perm()
}

func TestFiles(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join("a", "b")
	file := filepath.Join(dir, "f")

	require.ErrorIs(t, Mkdir(root, dir, 0o700), fs.ErrNotExist)
	require.NoError(t, MkdirAll(root, dir, 0o700))
	require.NoError(t, MkdirAll(root, dir, 0o700), "a directory that exists")
	require.ErrorIs(t, Mkdir(root, dir, 0o700), fs.ErrExist)
	require.Equal(t, os.FileMode(0o700), perm(t, filepath.Join(root, dir)))

	require.NoError(t, WriteFile(root, file, []byte("x"), 0o700))
	require.Equal(t, os.FileMode(0o700), perm(t, filepath.Join(root, file)), "the owner may run it")
	data, err := ReadFile(root, file)
	require.NoError(t, err)
	require.Equal(t, "x", string(data))
	require.Error(t, MkdirAll(root, filepath.Join(file, "below"), 0o700), "a file is no directory")

	require.NoError(t, Rename(root, file, "c"))
	_, err = Lstat(root, file)
	require.ErrorIs(t, err, fs.ErrNotExist)
	info, err := Lstat(root, "c")
	require.NoError(t, err)
	require.Equal(t, "c", info.Name())
	require.NoError(t, Rename(root, "c", file), "into a directory below")

	require.Error(t, Remove(root, dir), "a directory with an entry")
	require.NoError(t, Remove(root, file))
	require.NoError(t, Remove(root, dir))
}

// An error names the whole path, as the os functions' errors do.
func TestErrorsNameThePath(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "absent")
	_, readErr := ReadFile(root, "absent")
	for _, err := range []error{readErr, Remove(root, "absent")} {
		var pathErr *fs.PathError
		require.True(t, errors.As(err, &pathErr))
		require.Equal(t, path, pathErr.Path)
		require.ErrorIs(t, err, fs.ErrNotExist)
	}

	err := Rename(root, "absent", "new")
	var linkErr *os.LinkError
	require.True(t, errors.As(err, &linkErr))
	require.Equal(t, path, linkErr.Old)
	require.Equal(t, filepath.Join(root, "new"), linkErr.New)
	require.ErrorIs(t, err, fs.ErrNotExist)
}

// The root is not created, and a name that is not below it is refused.
func TestNamesStayBelowTheRoot(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "root")
	require.ErrorIs(t, MkdirAll(root, "a", 0o700), fs.ErrNotExist)
	require.NoError(t, os.Mkdir(root, 0o700))

	require.NoError(t, WriteFile(root, "f", []byte("x"), 0o600))
	above := filepath.Join(parent, "above")
	for _, name := range []string{filepath.Join("..", "above"), above} {
		require.Error(t, WriteFile(root, name, []byte("x"), 0o600))
		require.Error(t, MkdirAll(root, name, 0o700))
		require.Error(t, Rename(root, "f", name))
		_, err := os.Lstat(above)
		require.ErrorIs(t, err, fs.ErrNotExist)
	}
	data, err := ReadFile(root, "f")
	require.NoError(t, err)
	require.Equal(t, "x", string(data))
}

// The root is opened as given: an empty one, and one that leads through a
// file, name no directory, and the working directory stays as it was.
func TestRootIsOpenedAsGiven(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "f"), []byte("kept"), 0o600))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "d"), 0o700))
	before := tree(t, dir)
	for _, root := range []string{"", "f/.."} {
		_, readErr := ReadFile(root, "f")
		_, lstatErr := Lstat(root, "f")
		for name, err := range map[string]error{
			"read":      readErr,
			"lstat":     lstatErr,
			"write":     WriteFile(root, "f", []byte("changed"), 0o600),
			"mkdir":     Mkdir(root, "new", 0o700),
			"mkdir all": MkdirAll(root, "new/below", 0o700),
			"rename":    Rename(root, "f", "moved"),
			"remove":    Remove(root, "d"),
			"hold mode": holdModeError(t, root, "d", 0o500),
		} {
			require.Error(t, err, "%s with the root %q", name, root)
		}
		require.Equal(t, before, tree(t, dir), "the root %q", root)
	}
}

// fatalTB records what Fatalf is told and ends the call with a panic, as
// testing.T ends the test.
type fatalTB struct {
	testing.TB
	message string
}

func (f *fatalTB) Fatalf(format string, args ...any) {
	f.message = fmt.Sprintf(format, args...)
	panic(f.message)
}

func TestHoldMode_AbsentDirectoryFailsTheTest(t *testing.T) {
	root := t.TempDir()
	tb := &fatalTB{TB: t}
	require.Panics(t, func() { HoldMode(tb, root, "absent", 0o500) })
	require.Contains(t, tb.message, filepath.Join(root, "absent"))
}

func TestHoldMode(t *testing.T) {
	root := t.TempDir()
	dir, moved := filepath.Join(root, "dir"), filepath.Join(root, "moved")
	require.NoError(t, os.Mkdir(dir, 0o700))
	release := HoldMode(t, root, "dir", 0o500)
	require.Equal(t, os.FileMode(0o500), perm(t, dir))
	require.NoError(t, os.Rename(dir, moved))
	release()
	require.Equal(t, os.FileMode(0o700), perm(t, moved))

	t.Run("the root, to the end of the test", func(t *testing.T) { HoldMode(t, moved, ".", 0o500) })
	require.Equal(t, os.FileMode(0o700), perm(t, moved))
	t.Run("removed meanwhile", func(t *testing.T) {
		HoldMode(t, root, "moved", 0o500)
		require.NoError(t, os.Remove(moved))
	})
}

// The mode put back is the whole mode, with a bit beyond the permissions.
func TestHoldMode_PutsBackASpecialBit(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "dir")
	require.NoError(t, os.Mkdir(dir, 0o700))
	require.NoError(t, os.Chmod(dir, 0o700|os.ModeSticky))
	mode := func() os.FileMode {
		info, err := os.Lstat(dir)
		require.NoError(t, err)
		return info.Mode()
	}
	want := os.ModeDir | os.ModeSticky | 0o700
	require.Equal(t, want, mode())

	release := HoldMode(t, root, "dir", 0o500)
	require.Equal(t, os.FileMode(0o500), mode().Perm())
	release()
	require.Equal(t, want, mode(), "after release")

	t.Run("to the end of the test", func(t *testing.T) { HoldMode(t, root, "dir", 0o500) })
	require.Equal(t, want, mode(), "after the end of the test")
}

// A link in the middle of a name that leads out of the root is refused, and
// what it leads to stays as it was.
func TestLinkOutOfTheRootIsRefused(t *testing.T) {
	calls := map[string]func(t *testing.T, root string) error{
		"write over a file": func(_ *testing.T, root string) error {
			return WriteFile(root, "link/file", []byte("changed"), 0o600)
		},
		"write a new file": func(_ *testing.T, root string) error {
			return WriteFile(root, "link/new", []byte("x"), 0o600)
		},
		"write below a directory": func(_ *testing.T, root string) error {
			return WriteFile(root, "link/dir/new", []byte("x"), 0o600)
		},
		"read": func(_ *testing.T, root string) error {
			_, err := ReadFile(root, "link/file")
			return err
		},
		"lstat": func(_ *testing.T, root string) error {
			_, err := Lstat(root, "link/file")
			return err
		},
		"remove a file":      func(_ *testing.T, root string) error { return Remove(root, "link/file") },
		"remove a directory": func(_ *testing.T, root string) error { return Remove(root, "link/dir") },
		"mkdir":              func(_ *testing.T, root string) error { return Mkdir(root, "link/new", 0o700) },
		"mkdir all":          func(_ *testing.T, root string) error { return MkdirAll(root, "link/new/below", 0o700) },
		"rename from":        func(_ *testing.T, root string) error { return Rename(root, "link/file", "taken") },
		"rename to":          func(_ *testing.T, root string) error { return Rename(root, "own", "link/new") },
		"rename over":        func(_ *testing.T, root string) error { return Rename(root, "own", "link/file") },
		"rename within":      func(_ *testing.T, root string) error { return Rename(root, "link/file", "link/new") },
		"hold the mode of the link": func(t *testing.T, root string) error {
			return holdModeError(t, root, "link", 0o500)
		},
		"hold the mode of a directory below": func(t *testing.T, root string) error {
			return holdModeError(t, root, "link/dir", 0o500)
		},
	}
	for name, call := range calls {
		for _, target := range []string{"absolute", "relative"} {
			t.Run(name+"/"+target, func(t *testing.T) {
				parent := t.TempDir()
				root, outside := filepath.Join(parent, "root"), filepath.Join(parent, "outside")
				require.NoError(t, os.Mkdir(root, 0o700))
				require.NoError(t, os.MkdirAll(filepath.Join(outside, "dir"), 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(outside, "file"), []byte("kept"), 0o600))
				require.NoError(t, os.WriteFile(filepath.Join(root, "own"), []byte("own"), 0o600))
				link := outside
				if target == "relative" {
					link = filepath.Join("..", "outside")
				}
				require.NoError(t, os.Symlink(link, filepath.Join(root, "link")))
				before := tree(t, parent)

				err := call(t, root)
				require.Equal(t, before, tree(t, parent))
				require.Error(t, err)
			})
		}
	}
}

// holdModeError holds the mode of name for the length of the call and returns
// what HoldMode ends the test with. It fails t if the directory took the mode.
func holdModeError(t *testing.T, root, name string, mode os.FileMode) error {
	t.Helper()
	tb := &fatalTB{TB: t}
	func() {
		defer func() { _ = recover() }()
		release := HoldMode(tb, root, name, mode)
		defer release()
		require.NotEqual(t, mode, perm(t, filepath.Join(root, name)+string(filepath.Separator)+"."), "the mode went through the link")
	}()
	if tb.message == "" {
		return nil
	}
	return errors.New(tb.message)
}

// tree is the mode and content of every entry below dir.
func tree(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries := map[string]string{}
	require.NoError(t, fs.WalkDir(os.DirFS(dir), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		path := filepath.Join(dir, name)
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		entries[name] = info.Mode().String()
		if entry.Type().IsRegular() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			entries[name] += " " + string(data)
		}
		return nil
	}))
	return entries
}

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
	base := t.TempDir()
	dir := filepath.Join(base, "a", "b")
	file := filepath.Join(dir, "f")

	require.ErrorIs(t, Mkdir(dir, 0o700), fs.ErrNotExist)
	require.NoError(t, MkdirAll(dir, 0o700))
	require.NoError(t, MkdirAll(dir, 0o700), "a directory that exists")
	require.ErrorIs(t, Mkdir(dir, 0o700), fs.ErrExist)
	require.Equal(t, os.FileMode(0o700), perm(t, dir))

	require.NoError(t, WriteFile(file, []byte("x"), 0o700))
	require.Equal(t, os.FileMode(0o700), perm(t, file), "the owner may run it")
	data, err := ReadFile(file)
	require.NoError(t, err)
	require.Equal(t, "x", string(data))
	require.Error(t, MkdirAll(filepath.Join(file, "below"), 0o700), "a file is no directory")

	moved := filepath.Join(base, "c")
	require.NoError(t, Rename(file, moved))
	_, err = Lstat(file)
	require.ErrorIs(t, err, fs.ErrNotExist)
	info, err := Lstat(moved)
	require.NoError(t, err)
	require.Equal(t, "c", info.Name())
	require.NoError(t, Rename(moved, file), "into a directory below")
	require.ErrorIs(t, Rename(moved, file), fs.ErrNotExist)

	require.Error(t, Remove(dir), "a directory with an entry")
	require.NoError(t, Remove(file))
	require.NoError(t, Remove(dir))
}

// An error names the whole path, as the os functions' errors do.
func TestErrorsNameThePath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "absent")
	_, readErr := ReadFile(path)
	for _, err := range []error{readErr, Remove(path)} {
		var pathErr *fs.PathError
		require.True(t, errors.As(err, &pathErr))
		require.Equal(t, path, pathErr.Path)
		require.ErrorIs(t, err, fs.ErrNotExist)
	}
	_, err := Lstat(filepath.Join(path, "below"))
	require.ErrorIs(t, err, fs.ErrNotExist)
}

func TestHoldMode(t *testing.T) {
	base := t.TempDir()
	dir, moved := filepath.Join(base, "dir"), filepath.Join(base, "moved")
	require.NoError(t, os.Mkdir(dir, 0o700))
	release := HoldMode(t, dir, 0o500)
	require.Equal(t, os.FileMode(0o500), perm(t, dir))
	require.NoError(t, os.Rename(dir, moved))
	release()
	require.Equal(t, os.FileMode(0o700), perm(t, moved))

	t.Run("to the end of the test", func(t *testing.T) { HoldMode(t, moved, 0o500) })
	require.Equal(t, os.FileMode(0o700), perm(t, moved))
	t.Run("removed meanwhile", func(t *testing.T) {
		HoldMode(t, moved, 0o500)
		require.NoError(t, os.Remove(moved))
	})
}

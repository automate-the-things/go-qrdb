package database

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lockedDir returns a path inside a directory this process may not search,
// so every stat of it fails with a permission error, never "not exist".
func lockedDir(t *testing.T) string {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	parent := filepath.Join(t.TempDir(), "locked")
	require.NoError(t, os.Mkdir(parent, 0o700))
	require.NoError(t, os.Chmod(parent, 0))
	t.Cleanup(func() { _ = os.Chmod(parent, 0o700) })
	return filepath.Join(parent, "store")
}

func TestAdoptedStoreRoot(t *testing.T) {
	root, err := adoptedStoreRoot("  ", "i-1")
	require.NoError(t, err)
	assert.Empty(t, root, "no data directory adopts nothing")

	missing := filepath.Join(t.TempDir(), "new", "..", "new")
	root, err = adoptedStoreRoot(missing, "i-1")
	require.NoError(t, err)
	assert.Equal(t, filepath.Clean(missing), root, "a data directory not made yet is the store root itself")

	existing := t.TempDir()
	root, err = adoptedStoreRoot(existing, "i-1")
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(existing, adoptedStoreEntryPrefix+"-i-1"), root,
		"an existing data directory holds the store as one entry named for the incarnation")
	root, err = adoptedStoreRoot(existing, "")
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(existing, adoptedStoreEntryPrefix), root)

	require.NoError(t, os.Mkdir(filepath.Join(existing, adoptedStoreEntryPrefix+"-i-2"), 0o700))
	_, err = adoptedStoreRoot(existing, "i-2")
	require.Error(t, err, "an entry already there is never adopted over")
	assert.Contains(t, err.Error(), "already holds "+adoptedStoreEntryPrefix+"-i-2")

	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0o600))
	_, err = adoptedStoreRoot(file, "i-1")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is not a directory")

	_, err = adoptedStoreRoot(lockedDir(t), "i-1")
	require.ErrorIs(t, err, fs.ErrPermission, "a data directory that cannot be inspected is refused")
}

func TestAdoptedStoreRoot_UninspectableEntryRefuses(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	// The data directory stats, but its entries cannot be looked up.
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o600))
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	_, err := adoptedStoreRoot(dir, "i-1")
	require.ErrorIs(t, err, fs.ErrPermission)
}

func TestClearDBDir(t *testing.T) {
	require.NoError(t, clearDBDir(filepath.Join(t.TempDir(), "absent")), "an absent directory is already clear")

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "meta"), []byte("x"), 0o600))
	mkdirs(t, filepath.Join(dir, "data", "sub"))
	require.NoError(t, clearDBDir(dir))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err, "the directory itself stays")
	assert.Empty(t, entries, "every entry is removed")

	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0o600))
	require.Error(t, clearDBDir(file), "a file is not a database directory to clear")

	locked := lockedDir(t)
	require.ErrorIs(t, clearDBDir(locked), fs.ErrPermission)
}

func TestClearDBDir_UnremovableEntryFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	dir := t.TempDir()
	sub := filepath.Join(dir, "data")
	mkdirs(t, sub)
	require.NoError(t, os.WriteFile(filepath.Join(sub, "f"), nil, 0o600))
	require.NoError(t, os.Chmod(sub, 0o500))
	t.Cleanup(func() { _ = os.Chmod(sub, 0o700) })
	require.ErrorIs(t, clearDBDir(dir), fs.ErrPermission, "an entry that cannot be removed fails the clear")
	_, err := os.Stat(filepath.Join(sub, "f"))
	assert.NoError(t, err)
}

func TestRemoveDurably(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "store")
	mkdirs(t, filepath.Join(target, "a"))
	require.NoError(t, removeStoreRoot(target))
	_, err := os.Stat(target)
	assert.True(t, errors.Is(err, fs.ErrNotExist))

	require.NoError(t, removeDurably(filepath.Join(dir, "gone", "deeper")),
		"a path under a parent that does not exist is already removed")

	if os.Geteuid() != 0 {
		ro := filepath.Join(dir, "ro")
		mkdirs(t, filepath.Join(ro, "child"))
		require.NoError(t, os.Chmod(ro, 0o500))
		t.Cleanup(func() { _ = os.Chmod(ro, 0o700) })
		require.ErrorIs(t, removeDurably(filepath.Join(ro, "child")), fs.ErrPermission)
	}
}

func TestCheckStoreStagingPaths_Refusals(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pebble")
	mkdirs(t, dir)
	require.NoError(t, CheckStoreStagingPaths([]string{dir}))

	require.NoError(t, os.WriteFile(dir+backupSuffix, nil, 0o600))
	err := CheckStoreStagingPaths([]string{dir})
	var collision *MigrationStagingCollisionError
	require.ErrorAs(t, err, &collision)
	assert.Equal(t, dir+backupSuffix, collision.Path)
	assert.True(t, strings.Contains(err.Error(), "staging path "+dir+backupSuffix+" already exists"), err.Error())

	locked := lockedDir(t)
	err = CheckStoreStagingPaths([]string{locked})
	var dirErr *MigrateStoreDirError
	require.ErrorAs(t, err, &dirErr, "a staging path that cannot be inspected refuses")
	assert.Equal(t, locked, dirErr.Dir)
	assert.ErrorIs(t, err, fs.ErrPermission)
	assert.Contains(t, err.Error(), "store "+locked+": ")
}

func TestExistingStoreDirs_InspectErrorNamesThePath(t *testing.T) {
	present := t.TempDir()
	got, err := existingStoreDirs(present, filepath.Join(present, "absent"))
	require.NoError(t, err)
	assert.Equal(t, []string{present}, got)

	locked := lockedDir(t)
	_, err = existingStoreDirs(present, locked)
	var inspect *StoreInspectError
	require.ErrorAs(t, err, &inspect)
	assert.Equal(t, locked, inspect.Path)
	assert.ErrorIs(t, err, fs.ErrPermission)
	assert.Contains(t, err.Error(), "inspect store directory")
}

func TestManager_FenceCreatesRefusesACreate(t *testing.T) {
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	release := m.FenceCreates()
	_, err := m.Create(DatabaseConfig{Name: "fenced", Backend: BackendMemory})
	var fenced *CreatesFencedError
	require.ErrorAs(t, err, &fenced)
	assert.Equal(t, "fenced", fenced.Name)
	assert.Contains(t, err.Error(), `"fenced"`)
	release()
	_, err = m.Create(DatabaseConfig{Name: "fenced", Backend: BackendMemory})
	require.NoError(t, err, "the create succeeds once the fence is released")
}

func TestManager_ObjstoreWithoutOpenerRefusesTheCreate(t *testing.T) {
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	_, err := m.Create(DatabaseConfig{Name: "blobs", Backend: BackendObjstore})
	var required *ObjstoreOpenerRequiredError
	require.ErrorAs(t, err, &required)
	assert.Equal(t, "blobs", required.Name)
	assert.Contains(t, err.Error(), `"blobs"`)
	assert.Contains(t, err.Error(), `"objstore"`)
}

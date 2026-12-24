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

package objstore

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// TestOwnerMarkerHeldBy drives the release-recovery probe on real local
// roots: it reports whether the marker names the WithOwner owner and never
// claims, so an unowned namespace stays open to any owner afterwards.
func TestOwnerMarkerHeldBy(t *testing.T) {
	t.Run("empty provider is refused", func(t *testing.T) {
		held, err := OwnerMarkerHeldBy("", map[string]string{"path": t.TempDir()}, WithOwner("db-a"))
		assert.ErrorIs(t, err, storage.ErrInvalidPath)
		assert.False(t, held)
	})
	t.Run("no owner is false without opening", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "never-created")
		held, err := OwnerMarkerHeldBy("local", map[string]string{"path": missing})
		require.NoError(t, err)
		assert.False(t, held)
		assert.NoDirExists(t, missing, "an ownerless probe opens nothing")
	})
	t.Run("absent marker is false and claims nothing", func(t *testing.T) {
		dir := t.TempDir()
		held, err := OwnerMarkerHeldBy("local", map[string]string{"path": dir}, WithOwner("db-a"))
		require.NoError(t, err)
		assert.False(t, held)
		e, err := New("local", map[string]string{"path": dir}, WithOwner("db-b"))
		require.NoError(t, err, "the probe left no db-a marker behind")
		require.NoError(t, e.Close())
	})
	t.Run("marker names the owner", func(t *testing.T) {
		dir := t.TempDir()
		e, err := New("local", map[string]string{"path": dir}, WithOwner("db-a"))
		require.NoError(t, err)
		require.NoError(t, e.Set([]byte("k"), []byte("v")))
		require.NoError(t, e.Close())

		held, err := OwnerMarkerHeldBy("local", map[string]string{"path": dir}, WithOwner("db-a"))
		require.NoError(t, err)
		assert.True(t, held)

		held, err = OwnerMarkerHeldBy("local", map[string]string{"path": dir}, WithOwner("db-b"))
		require.NoError(t, err)
		assert.False(t, held, "another owner's marker is false")

		reopened, err := New("local", map[string]string{"path": dir}, WithOwner("db-a"))
		require.NoError(t, err, "the probes left db-a's claim as it was")
		got, err := reopened.Get([]byte("k"))
		require.NoError(t, err)
		assert.Equal(t, []byte("v"), got)
		require.NoError(t, reopened.Close())
	})
	t.Run("missing root setting is refused", func(t *testing.T) {
		held, err := OwnerMarkerHeldBy("local", map[string]string{}, WithOwner("db-a"))
		require.Error(t, err)
		assert.False(t, held)
	})
	t.Run("unknown provider is refused", func(t *testing.T) {
		held, err := OwnerMarkerHeldBy("no-such-provider", map[string]string{"path": t.TempDir()}, WithOwner("db-a"))
		require.Error(t, err)
		assert.False(t, held)
	})
}

// TestOwnerMarkerNames_ReadFault: a marker whose body cannot be read is an
// error, never a "not held" answer a release recovery would act on.
func TestOwnerMarkerNames_ReadFault(t *testing.T) {
	e, fs := newFaultEngine(t)
	require.NoError(t, e.claimOwner("db-a", nil))
	fs.readFails[ownerMarkerName] = true
	held, err := ownerMarkerNames(fs, "db-a")
	assert.ErrorIs(t, err, errProvider)
	assert.False(t, held)
}

// TestCloseStore closes a store OpenStore returned on a real local root.
func TestCloseStore(t *testing.T) {
	store, err := OpenStore("local", map[string]string{"path": t.TempDir()})
	require.NoError(t, err)
	require.NoError(t, store.Put("object", strings.NewReader("v")))
	assert.NoError(t, CloseStore(store))
}

func TestOwnerErrors_Messages(t *testing.T) {
	missing := &MissingRootSettingError{Provider: "s3", Setting: "bucket"}
	assert.Equal(t, `objstore: provider "s3" needs a non-empty "bucket" setting`, missing.Error())

	superseded := &ReclaimSupersededError{Provider: "local"}
	assert.Equal(t, "objstore: local reclamation superseded: the namespace's owner marker no longer names this owner", superseded.Error())
}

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

package node

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// localBlockObjstoreDatabase is an objstore database with its own block on a
// local-provider root, so the drop's release runs against real objects.
func localBlockObjstoreDatabase(name, root string) database.DatabaseConfig {
	return database.DatabaseConfig{Name: name, Backend: database.BackendObjstore,
		Objstore: &database.DatabaseObjstoreConfig{Provider: "local", Settings: map[string]string{"path": root}}}
}

// objstoredbNodeOptions are the objstoredb seams an embedder passes to a
// standalone SDK node; withCheck adds the owner-marker check.
func objstoredbNodeOptions(withCheck bool) []NodeOption {
	opts := []NodeOption{WithObjectStorage(objstoredb.Open),
		WithObjectStorageValidator(objstoredb.ValidateSettings),
		WithObjectStorageNamespace(objstoredb.Namespace)}
	if withCheck {
		opts = append(opts, WithObjectStorageMarkerCheck(objstoredb.OwnerMarkerHeld))
	}
	return opts
}

// TestStandaloneNode_ObjstoreDatabaseDroppedAndRecreated: with the
// owner-marker check wired, a standalone SDK node's drop releases the
// database's namespace whole, so the same name is created again on it.
func TestStandaloneNode_ObjstoreDatabaseDroppedAndRecreated(t *testing.T) {
	root := filepath.Join(t.TempDir(), "objects")
	mgr := standaloneObjstoreManager(t, false, objstoredbNodeOptions(true)...)

	_, err := mgr.Create(localBlockObjstoreDatabase("blobs", root))
	require.NoError(t, err)
	require.NoError(t, mgr.Drop(context.Background(), "blobs"))
	_, err = os.Stat(filepath.Join(root, "blobs", "qrdb-objstore-owner"))
	require.ErrorIs(t, err, fs.ErrNotExist, "the drop released the owner marker")

	_, err = mgr.Create(localBlockObjstoreDatabase("blobs", root))
	require.NoError(t, err, "the dropped namespace was released, so the name is created again")
	_, err = mgr.Get("blobs")
	require.NoError(t, err, "the re-created database is served")
}

// TestStandaloneNode_WithoutMarkerCheckKeepsTheDroppedNamespace pins why the
// option exists: without it the release cannot be shown safe, the dropped
// namespace stays owned and the same name cannot be created on it again.
func TestStandaloneNode_WithoutMarkerCheckKeepsTheDroppedNamespace(t *testing.T) {
	root := filepath.Join(t.TempDir(), "objects")
	mgr := standaloneObjstoreManager(t, false, objstoredbNodeOptions(false)...)

	_, err := mgr.Create(localBlockObjstoreDatabase("blobs", root))
	require.NoError(t, err)
	_ = mgr.Drop(context.Background(), "blobs")

	_, err = mgr.Create(localBlockObjstoreDatabase("blobs", root))
	var owned *objstore.NamespaceOwnedError
	require.ErrorAs(t, err, &owned, "the unreleased namespace refuses the re-create")
}

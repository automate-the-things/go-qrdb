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

//go:build !integration

package node

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Row #1862 slice 3: a database created with backend objstore opens through
// the node's objstore opener (provider local, under the node data directory)
// instead of being refused. Each database is barrier-enabled with its own
// data directory, the one path that serves KV from the database's own store
// (docs/plans/1862.md Q3 a), so a value read back after a restart was read
// from the objstore store.

const (
	objstoreDBName       = "objledger"
	objstoreDBSecret     = "objstore-db-pass-123456"
	objstoreNodePass     = "objstore-node-passphrase"
	objstoreInstanceFile = "QRDB-OBJSTORE-INSTANCE"
)

// createObjstoreDatabase creates the barrier-enabled objstore database in
// dataDir and writes k=v through it.
func createObjstoreDatabase(ctx context.Context, t *testing.T, n *Node, dataDir string) {
	t.Helper()
	_, err := n.Client().Database().CreateDatabase(ctx, transport.CreateDatabaseRequest{
		Name: objstoreDBName, Backend: string(database.BackendObjstore), DataDir: dataDir,
		Barrier: &transport.DatabaseBarrierConfig{Enabled: true, Mode: "passphrase", Secret: objstoreDBSecret},
	})
	require.NoError(t, err, "create a backend objstore database")
	scoped, err := n.Client().DatabaseScoped(objstoreDBName)
	require.NoError(t, err)
	require.NoError(t, scoped.KV().Put(ctx, "k", []byte("v")))
}

// objstoreInstance returns the store instance marker the objstore opener
// wrote in the database's store directory; its presence proves the store was
// opened by the objstore opener and not by another engine. dataDir already
// existed when the database was created, so the create adopted it and made
// the store a directory of its own inside it (pkg/database adoptRoot): the
// catalog names that directory.
func objstoreInstance(t *testing.T, n *Node, dataDir string) string {
	t.Helper()
	storeDir := objstoreDatabaseInfo(t, n).DataDir
	require.Equal(t, filepath.Clean(dataDir), filepath.Dir(storeDir), "the store directory is inside the adopted data directory")
	raw, err := os.ReadFile(filepath.Join(storeDir, objstoreInstanceFile))
	require.NoError(t, err, "the objstore opener's instance marker in the database directory")
	require.NotEmpty(t, raw)
	return string(raw)
}

// readObjstoreDatabase unseals the database's own barrier (its key is its
// owner's, never restored by a node restart) and reads k back.
func readObjstoreDatabase(ctx context.Context, t *testing.T, n *Node) {
	t.Helper()
	require.NoError(t, n.Client().Database().UnsealDatabase(ctx, objstoreDBName, objstoreDBSecret))
	scoped, err := n.Client().DatabaseScoped(objstoreDBName)
	require.NoError(t, err)
	got, err := scoped.KV().Get(ctx, "k")
	require.NoError(t, err, "the objstore database did not survive the restart")
	require.Equal(t, "v", string(got))
}

func objstoreDatabaseInfo(t *testing.T, n *Node) database.DatabaseInfo {
	t.Helper()
	for _, info := range n.dbManager.List() {
		if info.Name == objstoreDBName {
			return info
		}
	}
	t.Fatalf("database %q not in the catalog", objstoreDBName)
	return database.DatabaseInfo{}
}

func TestStandaloneNode_ObjstoreDatabaseSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	cfg := sealedStandaloneConfig(t, t.TempDir())
	dbDir := t.TempDir()

	n, err := NewStandaloneNode(ctx, cfg, nil, WithSealPassphrase([]byte(objstoreNodePass)))
	require.NoError(t, err)
	createObjstoreDatabase(ctx, t, n, dbDir)
	require.Equal(t, database.BackendObjstore, objstoreDatabaseInfo(t, n).Backend)
	instance := objstoreInstance(t, n, dbDir)
	require.NoError(t, n.Close())

	n, err = NewStandaloneNode(ctx, cfg, nil, WithSealPassphrase([]byte(objstoreNodePass)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	readObjstoreDatabase(ctx, t, n)
	require.Equal(t, instance, objstoreInstance(t, n, dbDir), "the restart opened another store instance")
}

func TestClusteredNode_ObjstoreDatabaseSurvivesRestartOnItsOwner(t *testing.T) {
	ctx := context.Background()
	cfg := newRaftIsolationConfig(t)
	// The embedded client carries no identity; this test is not about RBAC.
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	dbDir := t.TempDir()

	n, err := NewClusteredNode(ctx, cfg, raftMembers(), nil, WithNoSyncWrites())
	require.NoError(t, err)
	createObjstoreDatabase(ctx, t, n, dbDir)
	info := objstoreDatabaseInfo(t, n)
	require.Equal(t, database.BackendObjstore, info.Backend)
	require.Equal(t, cfg.Raft.RaftAddress, info.OwnerNode, "a raft-mode node records itself as the objstore database's owner")
	instance := objstoreInstance(t, n, dbDir)
	require.NoError(t, n.Close())

	n, err = NewClusteredNode(ctx, cfg, raftMembers(), nil, WithNoSyncWrites())
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	readObjstoreDatabase(ctx, t, n)
	require.Equal(t, cfg.Raft.RaftAddress, objstoreDatabaseInfo(t, n).OwnerNode)
	require.Equal(t, instance, objstoreInstance(t, n, dbDir), "the restart opened another store instance")
}

// TestStandaloneNode_ObjstoreDatabaseServedAfterSealedBootUnseal proves the
// Risks note of docs/plans/1862.md: the opener fails closed while the node
// barrier is sealed, and a node booted sealed serves its objstore database
// once it is unsealed.
func TestStandaloneNode_ObjstoreDatabaseServedAfterSealedBootUnseal(t *testing.T) {
	ctx := context.Background()
	cfg := sealedStandaloneConfig(t, t.TempDir())
	dbDir := t.TempDir()

	n, err := NewStandaloneNode(ctx, cfg, nil, WithSealPassphrase([]byte(objstoreNodePass)))
	require.NoError(t, err)
	createObjstoreDatabase(ctx, t, n, dbDir)
	instance := objstoreInstance(t, n, dbDir)
	require.NoError(t, n.Close())

	n, err = NewStandaloneNode(ctx, cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.True(t, n.IsSealed(), "a boot with no passphrase comes up sealed")
	require.Nil(t, n.Client(), "a sealed node serves nothing")

	require.NoError(t, n.Unseal(ctx, seal.MustCredentials(ctx, []byte(objstoreNodePass))))
	readObjstoreDatabase(ctx, t, n)
	require.Equal(t, instance, objstoreInstance(t, n, dbDir), "the unseal opened another store instance")
}

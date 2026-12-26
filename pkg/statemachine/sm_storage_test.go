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

package statemachine

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	filestore "github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	memstore "github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestNewStorageFactory_SelectsBackend pins the raft.sm_storage seam: the
// storage factory composes the selected storage backend in the anchored
// per-replica directory.
func TestNewStorageFactory_SelectsBackend(t *testing.T) {
	root := t.TempDir()

	if _, ok := mustOpenStorage(t, newStorageFactory(StorageConfig{Root: root, Kind: "memory"}), 1, 1).(*memstore.MemoryStorage); !ok {
		t.Fatal("sm_storage memory must compose the memory backend")
	}

	stg := mustOpenStorage(t, newStorageFactory(StorageConfig{Root: root, Kind: "file"}), 2, 3)
	if _, ok := stg.(*filestore.Engine); !ok {
		t.Fatalf("sm_storage file must compose the file backend, got %T", stg)
	}
	if err := stg.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	_ = stg.Close()
	// The file engine's on-disk layout names each record by a hash of its
	// key, not by the key itself (go-qrdb#592), so what pins "rooted at the
	// anchored per-replica path" is the engine's own format marker rather
	// than a path derived from the key "k".
	replicaDir := filepath.Join(root, "sm", "shard-2-replica-3")
	if _, err := os.Stat(filepath.Join(replicaDir, ".qrdb-file-format")); err != nil {
		t.Fatalf("file SM storage not rooted at the anchored per-replica path: %v", err)
	}
	reopened, err := filestore.New(replicaDir)
	if err != nil {
		t.Fatalf("reopen at the anchored per-replica path: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	got, err := reopened.Get([]byte("k"))
	if err != nil || string(got) != "v" {
		t.Fatalf("Get(k) at the anchored per-replica path = (%q, %v), want (v, nil)", got, err)
	}
}

// TestDiskAdapter_RestartResumesOverFileStorage extends the P1 restart
// contract to the file backend selected via raft.sm_storage: a restarted
// replica over the SAME file-backed path resumes from the persisted
// applied index with its data intact.
func TestDiskAdapter_RestartResumesOverFileStorage(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	open := func() (*DiskAdapter, func()) {
		st, err := filestore.New(dir)
		if err != nil {
			t.Fatalf("open file storage: %v", err)
		}
		return newDiskAdapter(st), func() { _ = st.Close() }
	}

	a, closeStore := open()
	idx, err := a.Open(ctx, "", nil)
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	if idx != 0 {
		t.Fatalf("fresh store Open = %d, want 0", idx)
	}
	entries := []sm.Entry{
		kvPutEntry(1, "a", "1"),
		kvPutEntry(2, "b", "2"),
	}
	if err := a.Update(ctx, entries, make([]sm.Result, len(entries))); err != nil {
		t.Fatalf("Update: %v", err)
	}
	closeStore()

	a2, closeStore2 := open()
	defer closeStore2()
	idx, err = a2.Open(ctx, "", nil)
	if err != nil {
		t.Fatalf("restart Open: %v", err)
	}
	if idx != 2 {
		t.Fatalf("restart Open = %d, want 2 (the persisted applied index)", idx)
	}
	val, err := a2.BytesLookup([]byte("b"))
	if err != nil {
		t.Fatalf("BytesLookup after restart: %v", err)
	}
	if string(val) != "2" {
		t.Fatalf("value after restart = %q, want %q", val, "2")
	}
}

// TestNewStorageFactory_RestartReusesFilePath proves the seam end to end at
// the factory level: two consecutive invocations for the same (shard,
// replica) under sm_storage file open the SAME durable directory, so a
// restarted replica sees its data.
func TestNewStorageFactory_RestartReusesFilePath(t *testing.T) {
	sc := StorageConfig{Root: t.TempDir(), Kind: "file"}

	s1 := mustOpenStorage(t, newStorageFactory(sc), 7, 1)
	if err := s1.Set([]byte("survivor"), []byte("yes")); err != nil {
		t.Fatal(err)
	}
	_ = s1.Close()

	s2 := mustOpenStorage(t, newStorageFactory(sc), 7, 1)
	defer func() { _ = s2.Close() }()
	got, err := s2.Get([]byte("survivor"))
	if err != nil || string(got) != "yes" {
		t.Fatalf("restarted factory storage Get = %q, %v; want \"yes\"", got, err)
	}
}

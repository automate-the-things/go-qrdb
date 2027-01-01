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

package backupschedule_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/internal/backupschedule"
	"github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
)

const systemShard = uint64(1)

// The tests are in the package itself and cannot import pkg/server/lifecycle,
// which builds the scheduler. This external half of the test binary can, and
// hands them the store a node keeps its system records in.
func init() {
	backupschedule.OpenSystemStore = openSystemStore
}

// openSystemStore starts a one-member Raft host whose system shard runs the
// state machine smType, and returns the guarded store of a node over it.
func openSystemStore(t *testing.T, smType string) kvstore.KVStore {
	t.Helper()
	create := map[string]func(shardID, replicaID uint64) interface{}{
		"pebble": func(_, _ uint64) interface{} { return store.NewPebbleStateMachine(&pebble.Options{}) },
		"mvcc":   func(_, _ uint64) interface{} { return store.NewMVCCStateMachine(&pebble.Options{}) },
	}[smType]
	if create == nil {
		t.Fatalf("unknown state machine %q", smType)
	}

	const address = "127.0.0.1:63996" // no transport, so nothing listens on it
	root := t.TempDir()
	host, err := quicraft.NewHost(quicraftconfig.HostConfig{
		WALDir:        filepath.Join(root, "wal"),
		NodeHostDir:   filepath.Join(root, "nodehost"),
		RaftAddress:   address,
		ListenAddress: address,
		DeploymentID:  1,
	}, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() {
		if err := host.Close(); err != nil {
			t.Errorf("close the Raft host: %v", err)
		}
	})
	if err := host.StartShard(map[uint64]string{1: address}, false, create, quicraftconfig.Config{
		ShardID: systemShard, ReplicaID: 1,
	}); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitReadable(t, host)

	backend := raft.New(host)
	kv, err := lifecycle.NewGuardedKVStoreAdapter(
		service.NewKVService(backend, systemShard),
		service.NewIndexService(backend, systemShard),
		service.NewTransactionService(backend, systemShard),
	)
	if err != nil {
		t.Fatalf("NewGuardedKVStoreAdapter: %v", err)
	}
	return kv
}

// waitReadable waits until the system shard answers a linearizable read.
func waitReadable(t *testing.T, host *quicraft.Host) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for {
		attempt, done := context.WithTimeout(ctx, time.Second)
		_, err := host.SyncGetShardMembership(attempt, systemShard)
		done()
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the system shard does not serve: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

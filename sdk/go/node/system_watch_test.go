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

//go:build !integration

package node

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// What the system shard of a clustered node applies reaches the node's own
// watchers on both boot paths, also when a registry state machine runs it.
func TestNewClusteredNode_RegistryStateMachineFeedsTheNodesWatchers(t *testing.T) {
	for name, sealed := range map[string]bool{"sealed boot": true, "no seal": false} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cfg := newRaftIsolationConfig(t)
			cfg.Seal.Enabled = sealed
			cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
			cfg.Raft.SMType = "fast"
			n, err := NewClusteredNode(ctx, cfg, raftMembers(), nil, WithNoSyncWrites())
			require.NoError(t, err)
			t.Cleanup(func() { _ = n.Close() })
			awaitWritable(ctx, t, n)

			svc := n.svcNode.Load()
			require.NotNil(t, svc)
			w, err := svc.Watch.WatchPrefix(ctx, "watched/")
			require.NoError(t, err)
			require.NoError(t, svc.KV.Put(ctx, "watched/key", []byte("v")))
			select {
			case got := <-w.Events():
				require.Len(t, got.Events, 1)
				require.Equal(t, "watched/key", string(got.Events[0].Kv.Key))
				require.Equal(t, "v", string(got.Events[0].Kv.Value))
			case <-time.After(10 * time.Second):
				t.Fatal("the node's watchers got nothing for an applied put")
			}
		})
	}
}

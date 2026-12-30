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

//go:build !integration

package node

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
)

// A credential store over a node client's KVStore constructs: the SDK
// store reports its guarded batch, so the atomic-batch refusal in
// credentials.NewKVStore does not fire, on a standalone node and on a raft
// node alike.
func TestNodeClientKVStore_BacksACredentialStore(t *testing.T) {
	t.Run("standalone", func(t *testing.T) {
		n, err := NewStandaloneNode(context.Background(), sealedStandaloneConfig(t, t.TempDir()), nil,
			WithSealPassphrase([]byte(nodeSealPass)))
		require.NoError(t, err)
		t.Cleanup(func() { _ = n.Close() })

		_, err = credentials.NewKVStore(n.Client().KVStore())
		require.NoError(t, err)
	})
	t.Run("raft", func(t *testing.T) {
		n, err := NewClusteredNode(context.Background(), newRaftIsolationConfig(t), raftMembers(), nil,
			WithTenantIsolation(),
			WithDefaultTenantEntitlements(raftEntitlements()),
			WithNoSyncWrites(),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = n.Close() })

		_, err = credentials.NewKVStore(n.Client().KVStore())
		require.NoError(t, err)
	})
}

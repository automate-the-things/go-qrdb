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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
)

// A credential store over a node client's KVStore constructs: the SDK
// store reports its guarded batch, so the atomic-batch refusal in
// credentials.NewKVStore does not fire (#1796), in either mode (ruling 1350).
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

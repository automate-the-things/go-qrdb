//go:build qrdb_embedded && !integration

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

package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestInitEmbeddedBarrier_CredentialKeyWrappingNamesTheReplica: the embedded
// server's credential service keeps its wrapping of the data key under the
// replica ID the server gives it, and under 0 on a standalone node.
func TestInitEmbeddedBarrier_CredentialKeyWrappingNamesTheReplica(t *testing.T) {
	ctx := context.Background()
	for _, replicaID := range []uint64{0, 5} {
		b, _, cred, _, _, err := initEmbeddedBarrier(t.TempDir(), nil, &mockAuditLogger{}, replicaID)
		require.NoError(t, err)
		t.Cleanup(func() { _ = b.Close() })
		require.NoError(t, cred.BindStore(ctx, seal.NewMemoryBackend()))
		require.NoError(t, cred.StoreCredential(ctx, "db", []byte("v")))
		st, err := cred.CredentialKeyStatus(ctx)
		require.NoError(t, err)
		require.Len(t, st, 1)
		assert.Equal(t, replicaID, st[0].ReplicaID)
	}
}

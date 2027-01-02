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

package lifecycle_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// keyDatabase creates the system tenant's database name, its barrier under a
// key reference.
func (k *keyedNode) keyDatabase(t *testing.T, name string) {
	t.Helper()
	creator, ok := k.node.Database.(interface {
		CreateWithCredentials(context.Context, database.DatabaseConfig, seal.Credentials) (*database.DatabaseInfo, error)
	})
	require.True(t, ok)
	_, err := creator.CreateWithCredentials(context.Background(), database.DatabaseConfig{
		Name: name, Backend: database.BackendFile, DataDir: t.TempDir(),
		Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: string(keyedStrategy), KeyRef: keyedRef},
	}, seal.Credentials{})
	require.NoError(t, err)
}

// databaseOpen reports whether name's barrier is unsealed.
func (k *keyedNode) databaseOpen(name string) bool {
	st, err := k.node.Database.DatabaseBarrierStatus(context.Background(), name)
	return err == nil && !st.Sealed
}

func (k *keyedNode) databaseOpensUnattended(t *testing.T, name string) {
	t.Helper()
	require.Eventually(t, func() bool { return k.databaseOpen(name) }, 30*time.Second, 20*time.Millisecond,
		"database %s was not unsealed with no call from anyone", name)
}

// A restarted node opens a database whose key its provider releases, and asks
// again on its polls while the provider does not answer. The one its owner
// sealed stays sealed until the owner's unseal.
func TestDatabaseUnsealer_AcrossNodeRestarts(t *testing.T) {
	ctx := context.Background()
	k := newKeyedNode(t)
	k.keyDatabase(t, "ledger")
	k.keyDatabase(t, "vault")
	require.NoError(t, k.node.Database.SealDatabase(ctx, "vault"))

	k.provider.TakeDown()
	k.restart(t)
	require.Eventually(t, func() bool {
		st, err := k.node.Database.DatabaseBarrierStatus(ctx, "ledger")
		return err == nil && st.Sealed && st.KeyProvider != nil && st.KeyProvider.Outcome == string(seal.BarrierKeyUnavailable)
	}, 30*time.Second, 20*time.Millisecond, "the node did not ask the provider at its start")

	k.provider.Allow()
	k.databaseOpensUnattended(t, "ledger")
	require.Never(t, func() bool { return k.databaseOpen("vault") }, 2*barrierinit.DefaultPollInterval, 50*time.Millisecond,
		"a database its owner sealed was opened by a restart")

	require.NoError(t, k.node.Database.UnsealDatabase(ctx, "vault", seal.Credentials{}))
	k.restart(t)
	k.databaseOpensUnattended(t, "vault")
}

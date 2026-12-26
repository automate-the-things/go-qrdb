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
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// requireSettled asserts that the pending journal failCommitApply left is
// gone, that replaying at reopen changes nothing, and that "k" holds want.
func requireSettled(t *testing.T, e *Engine, fs *faultStore, want string) {
	t.Helper()
	_, err := fs.Storage.Get(journalName)
	require.True(t, notFound(err), "the pending journal must be resolved and cleared, got %v", err)
	require.NoError(t, e.recoverJournal())
	got, err := e.Get([]byte("k"))
	require.NoError(t, err)
	assert.Equal(t, want, string(got))
}

// A standalone guarded batch over the object-store engine settles a commit a
// failed batch left pending before it reads its guards: the guards are judged
// against the state the batch's own commit lands on, never the pre-batch one.
func TestStandaloneBackend_GuardedBatch_SettlesPendingCommitBeforeGuards(t *testing.T) {
	ctx := context.Background()
	cases := map[string]struct {
		guard   kvstore.Guard
		write   kvstore.KV
		applied bool
		wantK   string
	}{
		"guard on the pre-batch value is refused": {
			guard: kvstore.Guard{Key: "k", Value: []byte("old")},
			write: kvstore.KV{Key: "k", Value: []byte("new")},
			wantK: "batch",
		},
		"guard on the committed value applies": {
			guard:   kvstore.Guard{Key: "k", Value: []byte("batch")},
			write:   kvstore.KV{Key: "k", Value: []byte("new")},
			applied: true,
			wantK:   "new",
		},
		"guard on another key applies and keeps the replayed commit": {
			guard:   kvstore.Guard{Key: "other"},
			write:   kvstore.KV{Key: "other", Value: []byte("v")},
			applied: true,
			wantK:   "batch",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			e, fs := failCommitApply(t)
			b := database.NewStandaloneBackend(e)
			require.True(t, b.HasGuardedBatch())

			applied, err := b.PutAllIfAllUnchanged(ctx, []kvstore.Guard{tc.guard}, []kvstore.KV{tc.write})
			require.NoError(t, err)
			assert.Equal(t, tc.applied, applied)
			requireSettled(t, e, fs, tc.wantK)
		})
	}
}

// The single-key guarded verbs settle the pending commit before they read.
func TestStandaloneBackend_GuardedVerbs_SettlePendingCommit(t *testing.T) {
	ctx := context.Background()
	cases := map[string]func(b *database.StandaloneBackend) (bool, error){
		"compare and swap": func(b *database.StandaloneBackend) (bool, error) {
			return b.CompareAndSwap(ctx, []byte("k"), []byte("old"), []byte("x"))
		},
		"put if absent": func(b *database.StandaloneBackend) (bool, error) {
			return b.PutIfAbsent(ctx, []byte("k"), []byte("x"))
		},
		"compare and delete": func(b *database.StandaloneBackend) (bool, error) {
			return b.CompareAndDelete(ctx, []byte("k"), []byte("old"))
		},
	}
	for name, verb := range cases {
		t.Run(name, func(t *testing.T) {
			e, fs := failCommitApply(t)
			ok, err := verb(database.NewStandaloneBackend(e))
			require.NoError(t, err)
			assert.False(t, ok)
			requireSettled(t, e, fs, "batch")
		})
	}
}

// A pending commit that cannot be settled refuses the guarded batch with an
// error and leaves the store as it was.
func TestStandaloneBackend_GuardedBatch_UnresolvablePendingRefuses(t *testing.T) {
	ctx := context.Background()
	e, fs := failCommitApply(t)
	e.store = &putFailStore{faultStore: fs, armed: true}
	b := database.NewStandaloneBackend(e)

	applied, err := b.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "k", Value: []byte("old")}},
		[]kvstore.KV{{Key: "k", Value: []byte("new")}})
	require.ErrorIs(t, err, errProvider)
	assert.False(t, applied)

	got, err := e.Get([]byte("k"))
	require.NoError(t, err)
	assert.Equal(t, "old", string(got))
	_, err = fs.Storage.Get(journalName)
	require.NoError(t, err, "an unresolved journal must stay for the next attempt")
}

func TestEngine_SettlePending(t *testing.T) {
	t.Run("nothing pending", func(t *testing.T) {
		e, _ := newFaultEngine(t)
		require.NoError(t, e.SettlePending())
	})
	t.Run("pending commit applied", func(t *testing.T) {
		e, fs := failCommitApply(t)
		require.NoError(t, e.SettlePending())
		requireSettled(t, e, fs, "batch")
	})
	t.Run("closed engine", func(t *testing.T) {
		e, _ := newFaultEngine(t)
		e.closed.Store(true)
		var closed *storage.ClosedError
		require.ErrorAs(t, e.SettlePending(), &closed)
	})
}

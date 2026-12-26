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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// watchLimitedStandaloneNode starts a standalone node whose watch section is
// w, with no network listener and no authorization (not an authorization
// test; see testhelpers_test.go's sealedStandaloneConfig comment).
func watchLimitedStandaloneNode(t *testing.T, ctx context.Context, w qrdbconfig.WatchConfig) *Node {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Watch.BufferSize = w.BufferSize
	cfg.Watch.MaxWatchers = w.MaxWatchers

	n, err := NewStandaloneNode(ctx, cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	return n
}

func TestStandaloneNode_MaxWatchersRefusesTheWatchPastTheCap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	n := watchLimitedStandaloneNode(t, ctx, qrdbconfig.WatchConfig{MaxWatchers: 2})

	for _, prefix := range []string{"a/", "b/"} {
		_, err := n.Client().Watch().WatchPrefix(ctx, prefix, transport.WatchOptions{})
		require.NoError(t, err, "watch %q is under max_watchers 2", prefix)
	}
	_, err := n.Client().Watch().WatchPrefix(ctx, "c/", transport.WatchOptions{})
	var le *transport.WatcherLimitError
	require.True(t, errors.As(err, &le), "third watch: err = %v (%T), want *transport.WatcherLimitError", err, err)
	require.Contains(t, le.Reason, (&watch.WatcherLimitError{Max: 2}).Error())
}

func TestStandaloneNode_ZeroMaxWatchersIsUnlimited(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	n := watchLimitedStandaloneNode(t, ctx, qrdbconfig.WatchConfig{BufferSize: 8})

	for i := 0; i < 16; i++ {
		_, err := n.Client().Watch().WatchPrefix(ctx, "u/", transport.WatchOptions{})
		require.NoError(t, err, "watch %d: max_watchers 0 must not cap", i)
	}
}

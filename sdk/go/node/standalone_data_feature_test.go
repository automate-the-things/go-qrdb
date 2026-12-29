//go:build qrdb_ts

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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// An embedded standalone node records time-series data on its first
// time-series write, before the write is acknowledged, and only that
// feature; a restart on the same build starts.
func TestStandalone_RecordsDataFeatureOnFirstWrite(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	cfg := unsealedStandaloneConfig(dataDir, string(database.BackendPebble))
	n, err := NewStandaloneNode(ctx, cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	started, err := featuregate.ReadLedger(dataDir)
	require.NoError(t, err)

	require.NoError(t, n.Services().TimeSeries.Write(ctx, "cpu", 1, time.Unix(1_700_000_000, 0), nil))
	written, err := featuregate.ReadLedger(dataDir)
	require.NoError(t, err)
	assert.ElementsMatch(t, append(started, featuregate.TimeSeriesData), written)

	require.NoError(t, n.Close())
	again, err := NewStandaloneNode(ctx, cfg, nil)
	require.NoError(t, err, "a restart on the same build starts")
	require.NoError(t, again.Close())
}

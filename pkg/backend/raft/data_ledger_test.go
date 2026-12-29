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

package raft

import (
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// A single-node adapter -- no gate, no transport -- records a data feature
// in the data directory's ledger the first time it is asked to write it,
// and a data directory nobody wrote to records no data feature. A binary
// built without the feature refuses the write and records nothing.
func TestHostAdapter_SingleNodeRecordsDataFeatureOnFirstWrite(t *testing.T) {
	dir := t.TempDir()
	a := NewWithInner(nil, &mockQuicraftHost{})
	WithLedgerDir(dir)(a)

	recorded, err := featuregate.ReadLedger(dir)
	require.NoError(t, err)
	assert.Empty(t, recorded, "a fresh directory records no data feature")

	f := featuregate.TimeSeriesData
	err = a.RecordDataFeature(1, f)
	recorded, rerr := featuregate.ReadLedger(dir)
	require.NoError(t, rerr)
	if !slices.Contains(featuregate.Supported(), f) {
		var unsupported *featuregate.UnsupportedFeatureError
		require.True(t, errors.As(err, &unsupported), "a binary without %s refuses its write: %v", f, err)
		assert.Empty(t, recorded)
		return
	}
	require.NoError(t, err)
	assert.Equal(t, []feature.Feature{f}, recorded, "the feature is recorded before the write proceeds")

	require.NoError(t, a.RecordDataFeature(1, f), "a second write records nothing new")
	recorded, err = featuregate.ReadLedger(dir)
	require.NoError(t, err)
	assert.Equal(t, []feature.Feature{f}, recorded)
}

// Without a ledger directory the adapter records nothing and refuses
// nothing.
func TestHostAdapter_RecordDataFeatureWithoutALedger(t *testing.T) {
	a := NewWithInner(nil, &mockQuicraftHost{})
	assert.NoError(t, a.RecordDataFeature(1, featuregate.TimeSeriesData))
}

// A gated adapter leaves recording to the gate: a data feature the gate
// has not activated is refused and nothing is written to the ledger.
func TestHostAdapter_GatedRefusesInactiveDataFeature(t *testing.T) {
	dir := t.TempDir()
	gate := gateOver(t, groups{1: {ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1"}}})
	a := NewWithInner(nil, &mockQuicraftHost{})
	WithFeatureGate(gate)(a)
	WithLedgerDir(dir)(a)

	err := a.RecordDataFeature(1, featuregate.TimeSeriesData)
	var inactive *feature.NotActiveError
	require.True(t, errors.As(err, &inactive), "got %v", err)
	recorded, err := featuregate.ReadLedger(dir)
	require.NoError(t, err)
	assert.Empty(t, recorded)
}

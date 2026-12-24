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

// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// TestNewStandaloneNode_CommitsEverySupportedFeatureToTheLedger: an embedded
// standalone node uses every feature of its build from its first start, so
// it commits each one but the data features, which their first write
// records, to the data directory's activation ledger, as a
// standalone qrdbd does (rolling-upgrades Q6 (a), ruling 1888). A restart
// on the same build starts and leaves the ledger as it was.
func TestNewStandaloneNode_CommitsEverySupportedFeatureToTheLedger(t *testing.T) {
	dataDir := t.TempDir()
	cfg := unsealedStandaloneConfig(dataDir, string(database.BackendPebble))

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.NoError(t, n.Close())

	got, err := featuregate.ReadLedger(dataDir)
	require.NoError(t, err)
	assert.NotEmpty(t, got)
	assert.ElementsMatch(t, featuregate.StartupFeatures(), got)

	n, err = NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err, "a restart on the same build starts")
	require.NoError(t, n.Close())
	again, err := featuregate.ReadLedger(dataDir)
	require.NoError(t, err)
	assert.ElementsMatch(t, got, again)
}

// TestStandalone_NoDataFeatureBeforeWrite: an embedded standalone node's
// start records no data feature -- each is recorded by its first write --
// so a data directory nothing wrote data to stays readable by a binary
// built without that feature.
func TestStandalone_NoDataFeatureBeforeWrite(t *testing.T) {
	dataDir := t.TempDir()
	n, err := NewStandaloneNode(context.Background(), unsealedStandaloneConfig(dataDir, string(database.BackendPebble)), nil)
	require.NoError(t, err)
	require.NoError(t, n.Close())

	got, err := featuregate.ReadLedger(dataDir)
	require.NoError(t, err)
	for _, f := range got {
		assert.False(t, featuregate.IsDataFeature(f), "start-up recorded data feature %s before any write", f)
	}
}

// TestNewStandaloneNode_OlderBinaryRefusesTheDataDir: a data directory whose
// ledger commits a feature this binary lacks, as a newer standalone build
// leaves it, is refused with *featuregate.UnsupportedFeatureError naming the
// feature, before the run mode is claimed or the store is opened, and the
// ledger is left as it was.
func TestNewStandaloneNode_OlderBinaryRefusesTheDataDir(t *testing.T) {
	const newer feature.Feature = "feature-of-a-newer-release"
	dataDir := t.TempDir()
	require.NoError(t, featuregate.RecordCommitted(dataDir, newer))

	n, err := NewStandaloneNode(context.Background(), unsealedStandaloneConfig(dataDir, string(database.BackendPebble)), nil)
	if n != nil {
		_ = n.Close()
	}
	var unsupported *featuregate.UnsupportedFeatureError
	require.ErrorAs(t, err, &unsupported)
	assert.Equal(t, newer, unsupported.Feature)

	got, err := featuregate.ReadLedger(dataDir)
	require.NoError(t, err)
	assert.Equal(t, []feature.Feature{newer}, got, "a refused start records nothing")
	for _, name := range []string{".qrdb-run-mode", "pebble"} {
		_, statErr := os.Stat(filepath.Join(dataDir, name))
		assert.True(t, errors.Is(statErr, os.ErrNotExist), "%s after the refusal: stat err = %v, want not exist", name, statErr)
	}
}

// TestNewStandaloneNode_UnreadableLedgerRefuses: a ledger that cannot be
// parsed refuses the start with *featuregate.LedgerError; it is never read
// as empty.
func TestNewStandaloneNode_UnreadableLedgerRefuses(t *testing.T) {
	dataDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, featuregate.LedgerFile), []byte("{not json"), 0o600))

	n, err := NewStandaloneNode(context.Background(), unsealedStandaloneConfig(dataDir, string(database.BackendPebble)), nil)
	if n != nil {
		_ = n.Close()
	}
	var ledgerErr *featuregate.LedgerError
	require.ErrorAs(t, err, &ledgerErr)
}

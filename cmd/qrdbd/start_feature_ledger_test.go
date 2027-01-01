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
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// ledgerDirNames returns the sorted names of the entries in dir.
func ledgerDirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

// TestStandaloneStart_RefusesUnsupportedLedgerFeature proves runStart reads
// the data directory's feature ledger before the run-mode claim, the first
// write under it, in every run mode: a ledger naming a feature this binary
// lacks is refused with *featuregate.UnsupportedFeatureError naming it, a
// ledger that cannot be decoded is refused with *featuregate.LedgerError
// rather than read as empty, and neither refusal writes under the directory.
func TestStandaloneStart_RefusesUnsupportedLedgerFeature(t *testing.T) {
	const newer feature.Feature = "feature-of-a-newer-release"
	for _, mode := range []string{"standalone", "raft"} {
		t.Run(mode+"/unsupported feature", func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, featuregate.RecordCommitted(dir, newer))
			before := ledgerDirNames(t, dir)

			err := runStart(&startFlags{Config: qrdbconfig.Config{Mode: mode, Discovery: qrdbconfig.DiscoveryConfig{Method: "static"}, Raft: qrdbconfig.RaftConfig{DataDir: dir, SMType: "memory"}, Server: qrdbconfig.ServerConfig{Host: testBindHost}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}})
			var unsupported *featuregate.UnsupportedFeatureError
			require.ErrorAs(t, err, &unsupported)
			assert.Equal(t, newer, unsupported.Feature)
			assert.Equal(t, before, ledgerDirNames(t, dir), "the refused start wrote under the data directory")
		})
		t.Run(mode+"/unreadable ledger", func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, featuregate.LedgerFile), []byte("{not json"), 0o600))
			before := ledgerDirNames(t, dir)

			err := runStart(&startFlags{Config: qrdbconfig.Config{Mode: mode, Discovery: qrdbconfig.DiscoveryConfig{Method: "static"}, Raft: qrdbconfig.RaftConfig{DataDir: dir, SMType: "memory"}, Server: qrdbconfig.ServerConfig{Host: testBindHost}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}})
			var ledgerErr *featuregate.LedgerError
			require.ErrorAs(t, err, &ledgerErr)
			assert.Equal(t, before, ledgerDirNames(t, dir), "the refused start wrote under the data directory")
		})
	}
}

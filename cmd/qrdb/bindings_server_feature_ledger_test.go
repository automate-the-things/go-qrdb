//go:build qrdb_embedded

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

package main

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// ledgerDirNames returns the sorted names of the entries in dir.
func ledgerDirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

// TestStandaloneStart_RefusesUnsupportedLedgerFeature proves StartEmbedded
// reads the data directory's feature ledger before the run-mode claim, the
// first write under it, in either run mode: a ledger naming a feature this
// binary lacks is refused with *featuregate.UnsupportedFeatureError naming
// it, a ledger that cannot be decoded is refused with
// *featuregate.LedgerError rather than read as empty, and neither refusal
// writes under the directory.
func TestStandaloneStart_RefusesUnsupportedLedgerFeature(t *testing.T) {
	const newer feature.Feature = "feature-of-a-newer-release"
	for _, raft := range []bool{false, true} {
		t.Run(map[bool]string{false: "standalone", true: "raft"}[raft], func(t *testing.T) {
			t.Run("unsupported feature", func(t *testing.T) {
				esb := newAuditEmbedded(t)
				dataDir := t.TempDir()
				if err := featuregate.RecordCommitted(dataDir, newer); err != nil {
					t.Fatal(err)
				}
				before := ledgerDirNames(t, dataDir)
				err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", RaftEnabled: raft, DataDir: dataDir, Audit: &EmbeddedAuditConfig{Enabled: true}})
				var unsupported *featuregate.UnsupportedFeatureError
				if !errors.As(err, &unsupported) {
					_ = esb.StopEmbedded()
					t.Fatalf("StartEmbedded = %v (%T), want *featuregate.UnsupportedFeatureError", err, err)
				}
				if unsupported.Feature != newer {
					t.Fatalf("refused feature = %q, want %q", unsupported.Feature, newer)
				}
				if after := ledgerDirNames(t, dataDir); !slices.Equal(before, after) {
					t.Fatalf("the refused start wrote under the data directory: before %v, after %v", before, after)
				}
			})
			t.Run("unreadable ledger", func(t *testing.T) {
				esb := newAuditEmbedded(t)
				dataDir := t.TempDir()
				if err := os.WriteFile(filepath.Join(dataDir, featuregate.LedgerFile), []byte("{not json"), 0o600); err != nil {
					t.Fatal(err)
				}
				before := ledgerDirNames(t, dataDir)
				err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", RaftEnabled: raft, DataDir: dataDir})
				var ledgerErr *featuregate.LedgerError
				if !errors.As(err, &ledgerErr) {
					_ = esb.StopEmbedded()
					t.Fatalf("StartEmbedded = %v (%T), want *featuregate.LedgerError", err, err)
				}
				if after := ledgerDirNames(t, dataDir); !slices.Equal(before, after) {
					t.Fatalf("the refused start wrote under the data directory: before %v, after %v", before, after)
				}
			})
		})
	}
}

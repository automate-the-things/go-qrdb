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

package standalone

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// TestStandaloneStart_RefusesUnsupportedLedgerFeature proves NewServer reads
// the data directory's feature ledger before anything writes under it: a
// ledger naming a feature this binary lacks is refused with
// *featuregate.UnsupportedFeatureError naming it, a ledger that cannot be
// decoded is refused with *featuregate.LedgerError rather than read as
// empty, and neither refusal writes under the directory.
func TestStandaloneStart_RefusesUnsupportedLedgerFeature(t *testing.T) {
	const newer feature.Feature = "feature-of-a-newer-release"
	ctx := context.Background()

	t.Run("unsupported feature", func(t *testing.T) {
		dataDir := t.TempDir()
		if err := featuregate.RecordCommitted(dataDir, newer); err != nil {
			t.Fatal(err)
		}
		before := dirNames(t, dataDir)
		srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendPebble, DataDir: dataDir, AuditTrail: audit.DefaultTrailFile})
		if srv != nil {
			_ = srv.Shutdown(ctx)
		}
		var unsupported *featuregate.UnsupportedFeatureError
		if !errors.As(err, &unsupported) {
			t.Fatalf("NewServer = %v (%T), want *featuregate.UnsupportedFeatureError", err, err)
		}
		if unsupported.Feature != newer {
			t.Fatalf("refused feature = %q, want %q", unsupported.Feature, newer)
		}
		if after := dirNames(t, dataDir); !slices.Equal(before, after) {
			t.Fatalf("the refused start wrote under the data directory: before %v, after %v", before, after)
		}
	})

	t.Run("unreadable ledger", func(t *testing.T) {
		dataDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dataDir, featuregate.LedgerFile), []byte("{not json"), 0o600); err != nil {
			t.Fatal(err)
		}
		before := dirNames(t, dataDir)
		srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendPebble, DataDir: dataDir})
		if srv != nil {
			_ = srv.Shutdown(ctx)
		}
		var ledgerErr *featuregate.LedgerError
		if !errors.As(err, &ledgerErr) {
			t.Fatalf("NewServer = %v (%T), want *featuregate.LedgerError", err, err)
		}
		if after := dirNames(t, dataDir); !slices.Equal(before, after) {
			t.Fatalf("the refused start wrote under the data directory: before %v, after %v", before, after)
		}
	})
}

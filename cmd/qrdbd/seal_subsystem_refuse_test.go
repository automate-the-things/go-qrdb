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
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

func TestRefuseCommittedJournalWithoutStagingRoot_Allows(t *testing.T) {
	ctx := context.Background()
	const rootKeyPath = "system/root-key"
	const stagingPath = "system/root-key.staging"
	committed := func() *seal.MigrationJournal {
		return &seal.MigrationJournal{Phase: seal.PhaseCommitting, StagingRootKeyPath: stagingPath}
	}
	cases := map[string]struct {
		j     *seal.MigrationJournal
		setup func(t *testing.T, backend seal.StorageBackend)
	}{
		"nil journal":         {j: nil},
		"uncommitted journal": {j: &seal.MigrationJournal{StagingRootKeyPath: stagingPath}},
		"in-place commit":     {j: &seal.MigrationJournal{Phase: seal.PhaseCommitting}},
		"canonical root keyed": {j: committed(), setup: func(t *testing.T, backend seal.StorageBackend) {
			t.Helper()
			blob := []byte(`{"strategy":"` + string(seal.StrategyPassphrase) + `"}`)
			if err := backend.Put(ctx, rootKeyPath, blob); err != nil {
				t.Fatalf("Put root key: %v", err)
			}
		}},
		"staging root present": {j: committed(), setup: func(t *testing.T, backend seal.StorageBackend) {
			t.Helper()
			if err := backend.Put(ctx, stagingPath, []byte("sealed staging root")); err != nil {
				t.Fatalf("Put staging root: %v", err)
			}
		}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			backend := seal.NewMemoryBackend()
			if tc.setup != nil {
				tc.setup(t, backend)
			}
			if err := refuseCommittedJournalWithoutStagingRoot(ctx, backend, rootKeyPath, tc.j); err != nil {
				t.Fatalf("refuseCommittedJournalWithoutStagingRoot = %v, want nil", err)
			}
		})
	}
}

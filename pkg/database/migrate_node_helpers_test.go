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

package database

import (
	"context"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// The helpers below are shared by the platform-neutral migration tests and
// the Unix-only ones (FIFO and permission cases), so they carry no build
// constraint.

// copyingJournal is a rolled-back attempt's journal recording dir's staging
// copy under identityTestID.
func copyingJournal(dir string) *seal.MigrationJournal {
	return &seal.MigrationJournal{
		Phase:          seal.PhaseCopying,
		TargetStrategy: seal.StrategyPassphrase,
		StagingOwned:   true,
		StoreDirs:      []string{dir},
		Stores:         map[string]bool{dir: false},
		Staging:        map[string]string{dir: identityTestID},
	}
}

// withCopyIdentity records in j the identity of dir's staging copy as it
// now stands, as Run does before it writes into the copy, and returns j.
func withCopyIdentity(t *testing.T, j *seal.MigrationJournal, dir string) *seal.MigrationJournal {
	t.Helper()
	if err := recordStoreIdentity(j, dir); err != nil {
		t.Fatalf("record the copy identity of %s: %v", dir, err)
	}
	return j
}

// keptJournal returns the journal recovery left, failing when there is none.
func keptJournal(t *testing.T, backend seal.StorageBackend) *seal.MigrationJournal {
	t.Helper()
	jj, err := seal.LoadMigrationJournalFrom(context.Background(), backend, "root-key")
	if err != nil || jj == nil {
		t.Fatalf("journal = %v, %v; want it kept", jj, err)
	}
	return jj
}

// claimOwnedRoot claims the staging directory root (identityTestID's under
// its store directory) as this migration's, with no copy in it.
func claimOwnedRoot(t *testing.T, root string) {
	t.Helper()
	dir := strings.TrimSuffix(root, keyedSuffix+"-"+identityTestID)
	if err := claimStagingRoot(dir, identityTestID); err != nil {
		t.Fatalf("claim %s: %v", root, err)
	}
}

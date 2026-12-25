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

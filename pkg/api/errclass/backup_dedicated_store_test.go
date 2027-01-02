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

package errclass

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestClassify_BackupDedicatedStore: a standalone backup or restore refused
// for a database on a dedicated local store is a failed precondition, bare and
// as the backup service returns it, never the internal error an unclassified
// error gets.
func TestClassify_BackupDedicatedStore(t *testing.T) {
	refusal := &service.BackupDedicatedStoreError{Unit: "system", Database: "ledger"}
	for _, err := range []error{refusal, &service.BackupCreateError{Err: refusal}, &service.BackupRestoreError{Err: refusal}} {
		if got := Classify(err); got != FailedPrecondition {
			t.Errorf("Classify(%v) = %v, want FailedPrecondition", err, got)
		}
	}
}

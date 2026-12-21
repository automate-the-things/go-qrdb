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

package errclass

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestClassify_BackupDedicatedStore: a standalone backup refused for a
// database on a dedicated local store is a failed precondition, bare and as
// the backup service returns it (wrapped in *BackupCreateError), never the
// internal error an unclassified error gets.
func TestClassify_BackupDedicatedStore(t *testing.T) {
	refusal := &service.BackupDedicatedStoreError{Unit: "system", Database: "ledger"}
	for _, err := range []error{refusal, &service.BackupCreateError{Err: refusal}} {
		if got := Classify(err); got != FailedPrecondition {
			t.Errorf("Classify(%v) = %v, want FailedPrecondition", err, got)
		}
	}
}

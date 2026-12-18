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

package store

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A database-only selection carries the database's records and its
// compaction floor but not the revision counter. A quiet compacted
// database's floor sits above its last retained record, so the import must
// take the counter past the floor: the first write after the restore lands
// above it, never at or below a revision the floor already compacted.
func TestMVCCStateMachine_ImportStoredRecordsCountsTheFloorTowardTheCounter(t *testing.T) {
	ctx := context.Background()
	const floor = 20
	dst := newTestMVCCStateMachine(t)
	recs := []StoredRecord{
		{Key: mvcc.EncodeDataKey([]byte("db1/a"), 4), Value: mvcc.EncodeValue([]byte("x"))},
		{Key: mvcc.CompactionFloorKey([]byte("db1/")), Value: mvcc.EncodeRevision(floor)},
	}
	if err := dst.ImportStoredRecords(ctx, recs); err != nil {
		t.Fatalf("ImportStoredRecords: %v", err)
	}
	applyMVCCEntries(t, dst, []sm.Entry{mvccPutEntry(1, []byte("db1/b"), []byte("y"), 0)})
	rev, err := dst.Lookup(ctx, service.MVCCRevisionQuery{})
	if err != nil {
		t.Fatalf("Lookup revision: %v", err)
	}
	if r := rev.(int64); r <= floor {
		t.Fatalf("revision of the first write after the import = %d, want above the restored floor %d", r, floor)
	}
}

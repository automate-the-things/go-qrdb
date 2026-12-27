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

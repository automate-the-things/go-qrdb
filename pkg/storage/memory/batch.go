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

package memory

import (
	"github.com/tidwall/btree"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// newBatch creates a batch that buffers writes, serves reads through them, and
// applies the whole set to the btree under a single write lock on Commit.
func newBatch(parent *MemoryStorage) storage.Batch {
	return storage.NewBufferedBatch(parent, parent.applyBufferedOps)
}

// applyBufferedOps applies a batch's operations to the btree atomically with
// respect to other readers and writers.
func (s *MemoryStorage) applyBufferedOps(ops []storage.BufferedOp) error {
	if s.closed.Load() {
		return &storage.ClosedError{}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// A batch's writes fall into a few key families told apart by their
	// leading byte -- an MVCC store's data, metadata and revision-index
	// records, say -- each written in near-sorted runs. One path hint per
	// family lets the tree resume each search where that family's last one
	// ended instead of from the root.
	var hints [256]btree.PathHint
	for _, op := range ops {
		if op.Range {
			s.deleteRangeLocked(op.Key, op.RangeEnd)
			continue
		}
		hint := &hints[op.Key[0]]
		if op.Deleted {
			s.tree.DeleteHint(entry{key: op.Key}, hint)
			continue
		}
		s.tree.SetHint(entry{key: op.Key, value: op.Value}, hint)
	}
	return nil
}

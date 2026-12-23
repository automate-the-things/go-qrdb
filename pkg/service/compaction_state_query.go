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

package service

// CompactionStateQuery reads one scope's scheduled-compaction state from the
// MVCC state machine's reserved compaction table. The answer is a
// *compaction.State, nil when the scope has no record.
type CompactionStateQuery struct {
	// Scope is the record's scope (compaction.RecordKey).
	Scope string
}

// CompactionStatesQuery reads every scope's scheduled-compaction state from
// the MVCC state machine's reserved compaction table. The answer is a
// map[string]*compaction.State keyed by scope.
type CompactionStatesQuery struct{}

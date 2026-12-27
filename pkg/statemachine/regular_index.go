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

package statemachine

import (
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// handleIndexCreate decodes an IndexCreate command and delegates to the
// configured IndexManager. Returns the Raft revision on success.
func (r *RegularStateMachine) handleIndexCreate(payload []byte, revision uint64) (sm.Result, error) {
	return applyIndexCreate(r.indexManager, payload, revision)
}

// handleIndexDrop decodes an IndexDrop command and delegates to the
// configured IndexManager. Returns the Raft revision on success.
func (r *RegularStateMachine) handleIndexDrop(payload []byte, revision uint64) (sm.Result, error) {
	return applyIndexDrop(r.indexManager, payload, revision)
}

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

import (
	"context"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// mockRaftNode implements interfaces.RaftNode for testing.
//
// It carries no build constraint: it needs nothing raft-only, and untagged
// test files use it as well as raft-tagged ones.
//
// It returns a real sm.Result rather than the nil it used to return. A real
// state machine always answers with one, and the caller now READS that answer
// to find an encoded refusal (go-qrdb#129), so a double that returns nil no
// longer stands in for the thing it doubles: it exercises only the
// unreadable-result path and never the success path it was written for.
type mockRaftNode struct {
	syncProposeFn func(ctx context.Context, shardID uint64, data []byte) error

	// result overrides what SyncPropose returns on success. Zero value means
	// an ordinary empty sm.Result, i.e. applied with nothing to report.
	result interface{}
	// resultSet distinguishes "no override" from an override to a nil or
	// otherwise zero-valued result, which is exactly what the fail-closed
	// path has to be tested with.
	resultSet bool
}

func (m *mockRaftNode) SyncPropose(ctx context.Context, shardID uint64, data []byte) (interface{}, error) {
	if m.syncProposeFn != nil {
		if err := m.syncProposeFn(ctx, shardID, data); err != nil {
			return nil, err
		}
	}
	if m.resultSet {
		return m.result, nil
	}
	return sm.Result{}, nil
}

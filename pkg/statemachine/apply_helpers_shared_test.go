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

// Apply helpers shared by tests under different build constraints: the
// !integration subsystem tests and the unconstrained
// compaction_unsupported_test.go. A helper's constraint must be a superset of
// every caller's, so they live here, unconstrained, rather than in either
// caller's file.

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

func newRegularWithMVCC(ms MVCCStore) *RegularStateMachine {
	return NewRegularStateMachine(WithRegularMVCCStore(ms))
}

func regularApplyCmd(t *testing.T, rsm *RegularStateMachine, cmd []byte) (sm.Result, error) {
	t.Helper()
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := rsm.Update(context.Background(), entries, results)
	return results[0], err
}

//go:build raft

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

// VectorStandardAdapter wraps VectorConsensusFSM to make the adapter pattern
// explicit. VectorConsensusFSM already implements sm.StateMachine.
type VectorStandardAdapter struct {
	sm.StateMachine // embeds the VectorConsensusFSM
}

// NewVectorStandardAdapter creates a standard adapter around a VectorConsensusFSM.
func NewVectorStandardAdapter(inner sm.StateMachine) *VectorStandardAdapter {
	return &VectorStandardAdapter{StateMachine: inner}
}

// Compile-time assertion that VectorStandardAdapter implements sm.StateMachine.
var _ sm.StateMachine = (*VectorStandardAdapter)(nil)

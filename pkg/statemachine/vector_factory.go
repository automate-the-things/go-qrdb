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

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	vectorStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// NewVectorRegularCreateFunc returns an sm.CreateFunc that creates
// VectorConsensusFSM instances wrapped in a VectorStandardAdapter.
func NewVectorRegularCreateFunc(
	storageFactory func(shardID, replicaID uint64) vectorStorage.Storage,
	log *logger.Logger,
) sm.CreateFunc {
	return sm.NewCreateFunc(func(shardID, replicaID uint64) sm.StateMachine {
		storage := storageFactory(shardID, replicaID)
		fsm := NewVectorConsensusFSMWithStorage(shardID, replicaID, storage, log)
		return NewVectorStandardAdapter(fsm)
	})
}

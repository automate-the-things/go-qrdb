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

// ---------------------------------------------------------------------------
// Time-series write handlers (called after Raft consensus via Update)
// ---------------------------------------------------------------------------

// handleTSWrite decodes a Time-Series Write command and delegates to the
// configured TimeSeriesStore. Returns the Raft revision on success.
func (r *RegularStateMachine) handleTSWrite(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSWrite(r.tsStore, payload, revision)
}

// handleTSWriteBatch decodes a Time-Series WriteBatch command and delegates
// to the configured TimeSeriesStore. Returns the Raft revision on success.
func (r *RegularStateMachine) handleTSWriteBatch(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSWriteBatch(r.tsStore, payload, revision)
}

// handleTSWritePoint decodes a Time-Series WritePoint command and delegates
// to the configured TimeSeriesStore. Returns the Raft revision on success.
func (r *RegularStateMachine) handleTSWritePoint(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSWritePoint(r.tsStore, payload, revision)
}

// handleTSDeleteSeries decodes a Time-Series DeleteSeries command and
// delegates to the configured TimeSeriesStore. Returns the Raft revision
// on success.
func (r *RegularStateMachine) handleTSDeleteSeries(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSDeleteSeries(r.tsStore, payload, revision)
}

// handleTSSetRetention decodes a Time-Series SetRetention command and
// delegates to the configured TimeSeriesStore. Returns the Raft revision
// on success.
func (r *RegularStateMachine) handleTSSetRetention(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSSetRetention(r.tsStore, payload, revision)
}

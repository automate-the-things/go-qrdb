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
//
// Payload format: [metricLen:2 LE][metric][timestamp:8 LE][value:8 LE float64][tagCount:2 LE][tags...].
func (f *FastStateMachine) handleTSWrite(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSWrite(f.tsStore, payload, revision)
}

// handleTSWriteBatch decodes a Time-Series WriteBatch command and delegates
// to the configured TimeSeriesStore. Returns the Raft revision on success.
//
// Payload format: [pointCount:2 LE][points...].
func (f *FastStateMachine) handleTSWriteBatch(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSWriteBatch(f.tsStore, payload, revision)
}

// handleTSWritePoint decodes a Time-Series WritePoint command and delegates
// to the configured TimeSeriesStore. The wire format is identical to
// TSWrite; only the op code differs so the state machine can apply
// validation before persisting.
//
// Payload format: [metricLen:2 LE][metric][timestamp:8 LE][value:8 LE float64][tagCount:2 LE][tags...].
func (f *FastStateMachine) handleTSWritePoint(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSWritePoint(f.tsStore, payload, revision)
}

// handleTSDeleteSeries decodes a Time-Series DeleteSeries command and
// delegates to the configured TimeSeriesStore. Returns the Raft revision
// on success.
//
// Payload format: [metricLen:2 LE][metric][startNs:8 LE][endNs:8 LE][tagCount:2 LE][tags...].
func (f *FastStateMachine) handleTSDeleteSeries(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSDeleteSeries(f.tsStore, payload, revision)
}

// handleTSSetRetention decodes a Time-Series SetRetention command and
// delegates to the configured TimeSeriesStore. Returns the Raft revision
// on success.
//
// Payload format: [metricLen:2 LE][metric][durationNs:8 LE][resolutionNs:8 LE][aggregation:1].
func (f *FastStateMachine) handleTSSetRetention(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSSetRetention(f.tsStore, payload, revision)
}

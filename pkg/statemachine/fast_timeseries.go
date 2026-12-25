// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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

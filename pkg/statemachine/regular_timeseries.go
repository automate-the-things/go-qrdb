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

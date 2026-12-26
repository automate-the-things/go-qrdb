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

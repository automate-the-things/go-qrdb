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
// Lease write handlers (called after Raft consensus via Update)
// ---------------------------------------------------------------------------

// handleLeaseGrant decodes a Lease Grant command and delegates to the
// configured LeaseManager. Returns the assigned lease ID as the result
// value.
//
// Payload format: [ttl:8 LE].
func (f *FastStateMachine) handleLeaseGrant(payload []byte, _ uint64) (sm.Result, error) {
	return applyLeaseGrant(f.leaseManager, payload)
}

// handleLeaseRevoke decodes a Lease Revoke command and delegates to the
// configured LeaseManager. Returns the current revision as the result
// value.
//
// Payload format: [leaseID:8 LE].
func (f *FastStateMachine) handleLeaseRevoke(payload []byte, revision uint64) (sm.Result, error) {
	return applyLeaseRevoke(f.leaseManager, payload, revision)
}

// handleLeaseKeepAlive decodes a Lease KeepAlive command and delegates
// to the configured LeaseManager. Returns the current revision as the
// result value.
//
// Payload format: [leaseID:8 LE].
func (f *FastStateMachine) handleLeaseKeepAlive(payload []byte, revision uint64) (sm.Result, error) {
	return applyLeaseKeepAlive(f.leaseManager, payload, revision)
}

// ---------------------------------------------------------------------------
// Lease read handlers (called from Lookup without Raft consensus)
// ---------------------------------------------------------------------------

// lookupLease handles lease-related read queries. It returns:
//   - (result, true) when the query was a recognized lease type
//   - (nil, false) when the query is not a lease type
func (f *FastStateMachine) lookupLease(query interface{}) (interface{}, bool, error) {
	return queryLease(f.leaseManager, query)
}

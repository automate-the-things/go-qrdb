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
// Lease write handlers (called after Raft consensus via Update)
// ---------------------------------------------------------------------------

// handleLeaseGrant decodes a Lease Grant command and delegates to the
// configured LeaseManager. Returns the assigned lease ID as the result
// value.
//
// Payload format: [ttl:8 LE].
func (r *RegularStateMachine) handleLeaseGrant(payload []byte, _ uint64) (sm.Result, error) {
	return applyLeaseGrant(r.leaseManager, payload)
}

// handleLeaseRevoke decodes a Lease Revoke command and delegates to the
// configured LeaseManager. Returns the current revision as the result
// value.
//
// Payload format: [leaseID:8 LE].
func (r *RegularStateMachine) handleLeaseRevoke(payload []byte, revision uint64) (sm.Result, error) {
	return applyLeaseRevoke(r.leaseManager, payload, revision)
}

// handleLeaseKeepAlive decodes a Lease KeepAlive command and delegates
// to the configured LeaseManager. Returns the current revision as the
// result value.
//
// Payload format: [leaseID:8 LE].
func (r *RegularStateMachine) handleLeaseKeepAlive(payload []byte, revision uint64) (sm.Result, error) {
	return applyLeaseKeepAlive(r.leaseManager, payload, revision)
}

// ---------------------------------------------------------------------------
// Lease read handlers (called from Lookup without Raft consensus)
// ---------------------------------------------------------------------------

// lookupLease handles lease-related read queries. It returns:
//   - (result, true, nil) when the query was a recognized lease type
//   - (nil, false, nil) when the query is not a lease type
func (r *RegularStateMachine) lookupLease(query interface{}) (interface{}, bool, error) {
	return queryLease(r.leaseManager, query)
}

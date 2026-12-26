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

package transport

// LeaseInfo describes a distributed TTL lease.
type LeaseInfo struct {
	ID           int64    `json:"id"`
	TTL          int64    `json:"ttl"`
	GrantedTTL   int64    `json:"granted_ttl"`
	RemainingTTL int64    `json:"remaining_ttl"`
	Keys         [][]byte `json:"keys,omitempty"`
}

// LeaseGrantResponse is returned by LeaseGrant.
type LeaseGrantResponse struct {
	Lease *LeaseInfo `json:"lease"`
}

// LeaseKeepAliveResponse is returned by LeaseKeepAlive.
type LeaseKeepAliveResponse struct {
	Lease *LeaseInfo `json:"lease"`
}

// LeaseTimeToLiveResponse is returned by LeaseTimeToLive.
type LeaseTimeToLiveResponse struct {
	Lease *LeaseInfo `json:"lease"`
}

// LeaseListResponse is returned by LeaseList.
type LeaseListResponse struct {
	Leases []*LeaseInfo `json:"leases"`
}

// FirstLeaseID returns the first non-zero LeaseID named by ops, in the
// order given (success ops before failure ops, each remote transport's own
// convention when scanning an ExecuteTransaction request), and whether one
// was found.
//
// Shared by every remote transport's ExecuteTransaction/ExecuteBatch
// NotFound mapping (go-qrdb#591's review, non-blocking: this loop was
// duplicated five times, once per transport, before being extracted
// here): checkResultError's only NotFound-classed outcome for a
// transaction or batch command is a write naming a lease the state
// machine does not hold, so once a transport has already established
// that a response IS specifically a NotFound (its own wire-level signal
// -- a gRPC/Unix status code, a QUIC/MCP reconstructed not-found, or,
// for REST, both the 404 status AND the server's message confirming it,
// since REST carries no structured error code), the lease ID named in
// the SAME request this response answers is read back out of the
// request's own ops rather than guessed from the server's message text
// (the substring classification go-qrdb#289 deleted).
func FirstLeaseID(ops []Op) (int64, bool) {
	for _, op := range ops {
		if op.LeaseID != 0 {
			return op.LeaseID, true
		}
	}
	return 0, false
}

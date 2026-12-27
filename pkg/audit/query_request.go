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

package audit

// QueryRequest is the sm.DiskStateMachine Lookup query that answers a
// replicated-chain Query: both PebbleStateMachine and MVCCEngine recognise
// it in their Lookup dispatch, mirroring lease.LeaseTimeToLiveQuery exactly,
// and answer with a *Page. TenantID is the confined tenant the caller is
// already restricted to (tenant.ConfineAuditFilter runs before this request
// is built), never a value read from Filter.
type QueryRequest struct {
	TenantID string
	Filter   Filter
}

// VerifyRequest is the sm.DiskStateMachine Lookup query that answers a
// replicated-chain hash-continuity check for one tenant: both
// PebbleStateMachine and MVCCEngine recognise it in their Lookup dispatch,
// alongside QueryRequest, and answer with a *ChainVerification. TenantID is
// the confined tenant the caller is already restricted to, exactly as for
// QueryRequest.
type VerifyRequest struct {
	TenantID string
}

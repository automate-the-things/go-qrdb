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

package service

import "strconv"

// AuditFeatureNotActiveError is returned by ReplicatedLogger.Emit when
// featuregate.AuditAppend is not yet active for the tenant's shard: a
// replica that cannot apply protocol.OpAuditAppend would diverge from its
// peers that can, so the append is refused rather than proposed, before any
// Raft round trip. This is "the opcode is refused before the gate
// activates," decided here rather than left to discover a
// *protocol.UnknownOpError from a straggling replica.
type AuditFeatureNotActiveError struct {
	TenantID string
	ShardID  uint64
}

func (e *AuditFeatureNotActiveError) Error() string {
	return "service: replicated audit is not yet active for tenant " + strconv.Quote(e.TenantID) +
		" (shard " + strconv.FormatUint(e.ShardID, 10) + "): the cluster feature gate has not activated " +
		"audit-append on every replica of this shard"
}

// DedicatedTenantAuditNotSupportedError is returned when a replicated audit
// write or query names a dedicated-isolation tenant (volume or raft): such
// a tenant runs its own separate Raft host, built lazily after its barrier
// unseals, and SystemShardAuditResolver does not yet route to it. Refusing
// explicitly is deliberate -- silently writing the tenant's events to the
// system shard's chain under its own tenant segment would be a correctness
// defect (the wrong replica set, the wrong barrier), not merely a missing
// feature, so this is refused rather than guessed.
// AuditInstanceRefusedError is returned when the state machine refuses an
// audit event proposed to the tenant's audit instance (system/audit) with a
// log refusal; Reason is the refusal's message.
type AuditInstanceRefusedError struct {
	TenantID string
	Reason   string
}

func (e *AuditInstanceRefusedError) Error() string {
	return "audit: the audit instance of tenant " + strconv.Quote(e.TenantID) + " refused the event: " + e.Reason
}

type DedicatedTenantAuditNotSupportedError struct {
	TenantID      string
	IsolationType string
}

func (e *DedicatedTenantAuditNotSupportedError) Error() string {
	return "service: replicated audit does not yet route to tenant " + strconv.Quote(e.TenantID) +
		"'s dedicated " + e.IsolationType + " host; its audit trail is not yet available"
}

// ReplicatedAuditNotEntitledError is returned by
// OptInAuditLogger.VerifyTenantChain when the tenant's replicated-audit
// entitlement is off: there is no chain to verify, so this is reported
// distinctly from "verified" rather than papering over the absence with a
// trivially-true report.
type ReplicatedAuditNotEntitledError struct {
	TenantID string
}

func (e *ReplicatedAuditNotEntitledError) Error() string {
	return "service: tenant " + strconv.Quote(e.TenantID) + " is not entitled to the replicated audit chain"
}

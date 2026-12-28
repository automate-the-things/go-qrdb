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

package sdk

import "github.com/jeremyhahn/go-qrdb/sdk/go/transport"

// ---------------------------------------------------------------------------
// Protection reports
//
// TenantProtectionReport and VolumePoolProtectionReport return a
// ProtectionReport: what encrypts the store of a tenant or a volume pool, as
// the node that answers knows it. (Aliases sdk/go/transport.)
// ---------------------------------------------------------------------------

// ProtectionReport says how a tenant's store or a volume pool is protected.
// (Aliases transport.ProtectionReport.)
type ProtectionReport = transport.ProtectionReport

// BarrierProtection is the barrier that guards the subject of a report.
// (Aliases transport.BarrierProtection.)
type BarrierProtection = transport.BarrierProtection

// RaftLogProtection says whether the Raft log a store is written to is
// encrypted. (Aliases transport.RaftLogProtection.)
type RaftLogProtection = transport.RaftLogProtection

// CredentialProtection is the store that keeps a tenant's credential values.
// (Aliases transport.CredentialProtection.)
type CredentialProtection = transport.CredentialProtection

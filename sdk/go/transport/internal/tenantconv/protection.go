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

package tenantconv

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ToProtectionReport converts the report on a tenant's store or on a volume
// pool. A part the message does not carry stays nil: the report does not state
// it.
func ToProtectionReport(p *pb.ProtectionReport) *transport.ProtectionReport {
	barrier := p.GetBarrier()
	out := &transport.ProtectionReport{
		Tenant:     p.GetTenant(),
		VolumePool: p.GetVolumePool(),
		NodeID:     p.GetNodeId(),
		Barrier: transport.BarrierProtection{
			Scope:    barrier.GetScope(),
			Strategy: barrier.GetStrategy(),
			KeyRef:   barrier.GetKeyRef(),
			Custody:  barrier.GetCustody(),
			OpenedBy: barrier.GetOpenedBy(),
		},
		Encrypted:    p.Encrypted,
		VolumeCipher: p.GetVolumeCipher(),
	}
	if log := p.GetRaftLog(); log != nil {
		out.RaftLog = &transport.RaftLogProtection{Encrypted: log.GetEncrypted()}
	}
	if creds := p.GetCredentials(); creds != nil {
		out.Credentials = &transport.CredentialProtection{
			Backend:  creds.GetBackend(),
			Provider: creds.GetProvider(),
			Custody:  creds.GetCustody(),
		}
	}
	return out
}

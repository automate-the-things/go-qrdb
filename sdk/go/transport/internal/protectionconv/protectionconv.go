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

// Package protectionconv converts the wire forms of a protection report into
// the transport-neutral type. The gRPC, Unix and QUIC transports exchange the
// same protobuf message, and the REST and MCP transports the same JSON
// document, so each conversion lives in one place. It is internal: only the
// transport implementations may import it.
package protectionconv

import (
	"encoding/json"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// FromProto converts the protobuf form. A part the message does not carry
// stays nil: the report does not state it.
func FromProto(p *pb.ProtectionReport) *transport.ProtectionReport {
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

// FromJSON decodes the JSON document the server answers with. The document
// names what it describes in a "subject" object; the SDK type names it at the
// top.
func FromJSON(data []byte) (*transport.ProtectionReport, error) {
	var doc struct {
		transport.ProtectionReport

		Subject struct {
			Tenant     string `json:"tenant"`
			VolumePool string `json:"volume_pool"`
		} `json:"subject"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	report := doc.ProtectionReport
	report.Tenant, report.VolumePool = doc.Subject.Tenant, doc.Subject.VolumePool
	return &report, nil
}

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

// Package compactionpb converts scheduled-compaction policies between the
// domain type and the protobuf message the gRPC, Unix and QUIC transports
// carry, so those transports cannot drift apart on the mapping.
package compactionpb

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
)

// FromProto converts a DatabaseCompactionConfig to a policy; nil stays nil
// (off).
func FromProto(c *pb.DatabaseCompactionConfig) *compaction.Policy {
	if c == nil {
		return nil
	}
	return &compaction.Policy{
		Mode:            compaction.Mode(c.GetMode()),
		RetainRevisions: c.GetRetainRevisions(),
		RetainPeriod:    c.GetRetainPeriod(),
	}
}

// ToProto converts a policy to its DatabaseCompactionConfig; nil stays nil
// (none).
func ToProto(p *compaction.Policy) *pb.DatabaseCompactionConfig {
	if p == nil {
		return nil
	}
	return &pb.DatabaseCompactionConfig{
		Mode:            string(p.Mode),
		RetainRevisions: p.RetainRevisions,
		RetainPeriod:    p.RetainPeriod,
	}
}

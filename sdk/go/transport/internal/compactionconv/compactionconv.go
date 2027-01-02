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

// Package compactionconv converts scheduled-compaction policies between the
// transport-neutral type and the protobuf message. The gRPC, Unix and QUIC
// transports exchange the same protobuf message, so the mapping lives here
// once. It is internal: only the transport implementations may import it.
package compactionconv

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ToProto converts a policy to its protobuf message; nil stays nil (off).
func ToProto(c *transport.DatabaseCompactionConfig) *pb.DatabaseCompactionConfig {
	if c == nil {
		return nil
	}
	return &pb.DatabaseCompactionConfig{
		Mode:            c.Mode,
		RetainRevisions: c.RetainRevisions,
		RetainPeriod:    c.RetainPeriod,
	}
}

// FromProto converts a protobuf policy; nil stays nil (none).
func FromProto(c *pb.DatabaseCompactionConfig) *transport.DatabaseCompactionConfig {
	if c == nil {
		return nil
	}
	return &transport.DatabaseCompactionConfig{
		Mode:            c.GetMode(),
		RetainRevisions: c.GetRetainRevisions(),
		RetainPeriod:    c.GetRetainPeriod(),
	}
}

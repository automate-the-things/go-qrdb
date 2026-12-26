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

// Package unix provides a gRPC server over Unix domain sockets for QRDB.
// This file adds audit query support via the AuditService gRPC service.
package unix

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// The audit service wire types are the canonical qrdb.v1 protobuf messages.
// These Unix-package aliases let callers reference them without importing
// the qrdbv1 package directly.

// AuditQueryRequest is the protobuf audit filter payload for Unix callers.
type AuditQueryRequest = pb.AuditQueryRequest

// AuditQueryResponse is the protobuf audit page response for Unix callers.
type AuditQueryResponse = pb.AuditQueryResponse

// WithAuditLogger configures the Unix socket server with a compliance-grade
// audit logger. When set, the AuditService is registered on the gRPC server
// alongside the main QRDBService.
//
// Authorization: requires "audit:query" permission.
func WithAuditLogger(l audit.AuditLogger) ServerOption {
	return func(s *Server) { s.auditLogger = l }
}

// WithReplicatedAuditLogger configures the Unix socket server with the
// cluster-wide, per-tenant-opt-in replicated audit sink
// (docs/audit/architecture.md#cluster-wide-replicated-trail), enabling
// AuditService.Query's replicated=true branch and VerifyReplicatedChain.
func WithReplicatedAuditLogger(l *service.OptInAuditLogger) ServerOption {
	return func(s *Server) { s.replicatedAudit = l }
}

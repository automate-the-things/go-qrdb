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
// This file exposes the per-tenant barrier service wire types as Unix-package
// aliases for callers that talk to the Unix endpoint without importing the
// gRPC package directly. It is the companion to audit_cmd.go and
// authfactor_cmd.go and gives the per-tenant barrier RPCs protocol parity
// over the Unix socket.
//
// The actual gRPC service registration is wired in server.go via
// WithTenantBarrierService — the TenantBarrierService gRPC service is
// registered on the Unix socket whenever a tenant.TenantServicer is
// provided, the same way the AuditService is registered when an
// audit.AuditLogger is provided.
//
// Authorization (when Phase 2 permission constants are wired into the Unix
// interceptor chain):
//   - Init / Unseal / Seal: SO (BarrierUnseal / BarrierSeal class).
//   - Status: any authenticated tenant operator (TenantRead).
package unix

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
)

// The per-tenant barrier wire types are the canonical qrdb.v1 protobuf
// messages. These Unix-package aliases let callers that talk to the Unix
// endpoint reference them without importing the qrdbv1 package directly.

// TenantBarrierInitRequest is the protobuf init payload for Unix callers.
type TenantBarrierInitRequest = pb.TenantBarrierInitRequest

// TenantBarrierInitResponse is the protobuf init response for Unix callers.
// Share material is never present; share holders claim their sealed
// envelopes via the OfficerRegister / ShareClaimBegin / ShareClaimComplete flow.
type TenantBarrierInitResponse = pb.TenantBarrierInitResponse

// TenantBarrierUnsealRequest is the protobuf single-key unseal payload.
type TenantBarrierUnsealRequest = pb.TenantBarrierUnsealRequest

// TenantBarrierSealRequest is the protobuf seal payload.
type TenantBarrierSealRequest = pb.TenantBarrierSealRequest

// TenantBarrierStatusRequest is the protobuf status query.
type TenantBarrierStatusRequest = pb.TenantBarrierStatusRequest

// TenantBarrierStatusResponse is the protobuf status response.
type TenantBarrierStatusResponse = pb.TenantBarrierStatusResponse

// ---------------------------------------------------------------------------
// Share-holder wire types
// ---------------------------------------------------------------------------

// TenantBarrierOfficerRegisterRequest is the protobuf SO registration request.
type TenantBarrierOfficerRegisterRequest = pb.TenantBarrierOfficerRegisterRequest

// TenantBarrierOfficerRegisterResponse is the protobuf SO registration response.
type TenantBarrierOfficerRegisterResponse = pb.TenantBarrierOfficerRegisterResponse

// TenantBarrierOfficerListRequest is the protobuf SO list request.
type TenantBarrierOfficerListRequest = pb.TenantBarrierOfficerListRequest

// TenantBarrierOfficerListResponse is the protobuf SO list response.
type TenantBarrierOfficerListResponse = pb.TenantBarrierOfficerListResponse

// TenantBarrierShareClaimBeginRequest is the protobuf share-claim begin request.
type TenantBarrierShareClaimBeginRequest = pb.TenantBarrierShareClaimBeginRequest

// TenantBarrierShareClaimBeginResponse is the protobuf share-claim begin response.
type TenantBarrierShareClaimBeginResponse = pb.TenantBarrierShareClaimBeginResponse

// TenantBarrierShareClaimCompleteRequest is the protobuf share-claim complete request.
type TenantBarrierShareClaimCompleteRequest = pb.TenantBarrierShareClaimCompleteRequest

// TenantBarrierShareClaimCompleteResponse is the protobuf share-claim complete
// response. It carries the holder's HPKE-sealed share envelope, delivered
// once, in the claiming holder's own authenticated session.
type TenantBarrierShareClaimCompleteResponse = pb.TenantBarrierShareClaimCompleteResponse

// TenantBarrierQuorumBeginRequest is the protobuf holder quorum challenge
// request.
type TenantBarrierQuorumBeginRequest = pb.TenantBarrierQuorumBeginRequest

// TenantBarrierQuorumSubmitRequest is the protobuf holder quorum submission.
type TenantBarrierQuorumSubmitRequest = pb.TenantBarrierQuorumSubmitRequest

// TenantBarrierRekeyStartRequest is the protobuf rekey-round request.
type TenantBarrierRekeyStartRequest = pb.TenantBarrierRekeyStartRequest

// TenantBarrierOfficerRevokeRequest is the protobuf holder revocation request.
type TenantBarrierOfficerRevokeRequest = pb.TenantBarrierOfficerRevokeRequest

// TenantBarrierRecoveryGenerateRequest is the protobuf request that splits a
// recovery key over a tenant barrier's recovery holders. The recovery holder
// verbs reuse the tenant holder messages above.
type TenantBarrierRecoveryGenerateRequest = pb.TenantBarrierRecoveryGenerateRequest

// BarrierRecoveryKeysResponse is the protobuf recovery key generation result.
type BarrierRecoveryKeysResponse = pb.BarrierRecoveryKeysResponse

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

import (
	"errors"
	"fmt"
)

// ErrEmbeddedOnly is the sentinel every remote transport returns for an
// operation in EmbeddedOnlyOperations.
var ErrEmbeddedOnly = errors.New("transport: operation is embedded-only; no remote transport serves it")

// ReasonEmbeddedOnly is the structured-refusal reason for an
// *EmbeddedOnlyError; metadata keys "operation" and "transport".
const ReasonEmbeddedOnly = "EMBEDDED_ONLY"

// The two steps of redeeming an invitation with a first passkey
// (InvitationClient). The host runs the WebAuthn ceremony and calls them
// in-process.
const (
	OpBeginRedeemInvitationWithFactor = "BeginRedeemInvitationWithFactor"
	OpRedeemInvitationWithFactor      = "RedeemInvitationWithFactor"
)

// Seal-store operation names: the SealStoreClient methods.
const (
	OpSealStorePut     = "SealStorePut"
	OpSealStoreGet     = "SealStoreGet"
	OpSealStoreDelete  = "SealStoreDelete"
	OpSealStoreList    = "SealStoreList"
	OpSealStoreReseal  = "SealStoreReseal"
	OpSealStoreStatus  = "SealStoreStatus"
	embeddedOnlyMDOp   = "operation"
	embeddedOnlyMDName = "transport"
)

// EmbeddedOnlyOperations is the one documented list of operations no remote
// transport serves: the seal-store verbs and the two steps of redeeming an
// invitation with a passkey, whose proof only the embedding host can verify.
//
// For the seal store, owner ruling 1234 (2026-11-23): "the seal store DATA is
// never reachable over the network, but seal and unseal ARE, or the system
// could not be unsealed. So: SealStoreClient data and management verbs are a
// named embedded-only exclusion that remote transports refuse; the seal and
// unseal operations stay on the transports."
//
// Every remote transport (gRPC, gRPC-Web, unix, REST, QUIC, MCP) answers each
// listed operation with RefuseEmbeddedOnly and no network I/O; the server
// guard tests consult this list so no listed name is ever registered as a
// route, RPC, method or tool. Unix counts as remote: embedded-only means
// in-process only.
var EmbeddedOnlyOperations = []string{
	OpSealStorePut,
	OpSealStoreGet,
	OpSealStoreDelete,
	OpSealStoreList,
	OpSealStoreReseal,
	OpSealStoreStatus,
	OpBeginRedeemInvitationWithFactor,
	OpRedeemInvitationWithFactor,
}

// IsEmbeddedOnly reports whether op is in EmbeddedOnlyOperations.
func IsEmbeddedOnly(op string) bool {
	for _, name := range EmbeddedOnlyOperations {
		if name == op {
			return true
		}
	}
	return false
}

// EmbeddedOnlyError is the typed refusal of an embedded-only operation on a
// remote transport. It unwraps to ErrEmbeddedOnly.
type EmbeddedOnlyError struct {
	// Operation is the refused operation, one of EmbeddedOnlyOperations.
	Operation string
	// Transport names the remote transport that refused it.
	Transport string
}

// Error names the operation and the transport.
func (e *EmbeddedOnlyError) Error() string {
	return fmt.Sprintf("transport %s: %s is embedded-only; use the embedded transport: %v",
		e.Transport, e.Operation, ErrEmbeddedOnly)
}

// Unwrap returns ErrEmbeddedOnly.
func (e *EmbeddedOnlyError) Unwrap() error { return ErrEmbeddedOnly }

// Reason returns ReasonEmbeddedOnly.
func (e *EmbeddedOnlyError) Reason() string { return ReasonEmbeddedOnly }

// Metadata returns the structured-refusal metadata RefusalError rebuilds
// the error from.
func (e *EmbeddedOnlyError) Metadata() map[string]string {
	return map[string]string{embeddedOnlyMDOp: e.Operation, embeddedOnlyMDName: e.Transport}
}

// EmbeddedOnlyFromMetadata rebuilds an *EmbeddedOnlyError from refusal
// metadata.
func EmbeddedOnlyFromMetadata(md map[string]string) error {
	return &EmbeddedOnlyError{Operation: md[embeddedOnlyMDOp], Transport: md[embeddedOnlyMDName]}
}

// RefuseEmbeddedOnly returns the typed refusal a remote transport answers an
// embedded-only operation with.
func RefuseEmbeddedOnly(transportName, op string) error {
	return &EmbeddedOnlyError{Operation: op, Transport: transportName}
}

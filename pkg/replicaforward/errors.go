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

package replicaforward

import "github.com/jeremyhahn/go-qrdb/pkg/cluster"

// NoTargetServedError reports that no replica served a forwarded request: none
// advertises the protocol, none was reachable, or both attempts were refused.
// The forwarding layer answers the caller with the original
// *placement.NotAReplicaError, which carries the replica set.
type NoTargetServedError struct {
	TenantID string
	Database string
	Protocol cluster.APIProtocol
}

// Error implements the error interface.
func (e *NoTargetServedError) Error() string {
	return "replicaforward: no replica of " + e.TenantID + "/" + e.Database + " served the request over " + string(e.Protocol)
}

// MemberLookupError reports that the member records could not be read.
type MemberLookupError struct {
	Err error
}

// Error implements the error interface.
func (e *MemberLookupError) Error() string {
	return "replicaforward: read member records: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *MemberLookupError) Unwrap() error { return e.Err }

// SendError reports that a forward failed after the request may have
// reached Target -- a connection reset mid-answer, a timeout -- so it is not
// sent again: it may have applied. The caller gets it exactly as it would a
// direct request's transport failure.
type SendError struct {
	Protocol cluster.APIProtocol
	Target   string
	Err      error
}

// Error implements the error interface.
func (e *SendError) Error() string {
	return "replicaforward: forward over " + string(e.Protocol) + " to " + e.Target + " failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *SendError) Unwrap() error { return e.Err }

// RefusalDecodeError reports structured refusal metadata that does not
// decode: Key is missing or malformed.
type RefusalDecodeError struct {
	Key string
	Err error
}

// Error implements the error interface.
func (e *RefusalDecodeError) Error() string {
	msg := "replicaforward: refusal metadata key " + e.Key + " is missing or malformed"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying error.
func (e *RefusalDecodeError) Unwrap() error { return e.Err }

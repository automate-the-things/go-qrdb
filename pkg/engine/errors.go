// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package engine

import "github.com/jeremyhahn/go-qrdb/pkg/protocol"

// UnsupportedOperationError is returned when an engine receives an opcode
// it cannot handle.
type UnsupportedOperationError struct {
	Op byte
}

func (e *UnsupportedOperationError) Error() string {
	return "engine: unsupported operation: 0x" + hexByte(e.Op)
}

// Capability names the absent verb, declaring this an application-level
// refusal rather than a fault. See protocol.CapabilityError.
func (e *UnsupportedOperationError) Capability() string {
	return "opcode 0x" + hexByte(e.Op)
}

// KeyOrderRecordUnsupportedError refuses a text index create of the revised
// form (protocol.IndexCreateOptions.KeyOrderRecord) on an engine that
// records no index definition and stages no apply batch (KVEngine): it
// cannot give the create the catalog record and the atomic rebuild the form
// promises (go-qrdb#2677). It is a capability refusal, answered in the
// result, and the create changes nothing.
type KeyOrderRecordUnsupportedError struct {
	Name string
}

func (e *KeyOrderRecordUnsupportedError) Error() string {
	return "engine: index " + e.Name + ": the revised key-order create needs an engine that records index definitions"
}

// Capability names the absent verb. See protocol.CapabilityError.
func (e *KeyOrderRecordUnsupportedError) Capability() string {
	return "index key-order record"
}

// UnsupportedOperationError is an absent capability, not a fault: an engine
// that has no handler for an opcode must answer the proposer, not halt.
var _ protocol.CapabilityError = (*UnsupportedOperationError)(nil)

// InvalidQueryError is returned when a Lookup receives an unsupported
// query type or invalid parameters.
type InvalidQueryError struct {
	Reason string
}

func (e *InvalidQueryError) Error() string {
	return "engine: invalid query: " + e.Reason
}

// UnsupportedQueryType reports whether this refusal is the fallback a
// Lookup switch returns when the query's dynamic type has no case at all,
// as opposed to a more specific invalid-query refusal that names a resource
// (an unknown index, a missing lease). Only the fallback case is safe to
// reinterpret as "this shard's state machine has no MVCC revision index":
// every MVCC-only query type (MVCCGetQuery, MVCCRangeQuery,
// MVCCGetAtRevisionQuery, MVCCRevisionQuery, MVCCScanChangesQuery) falls
// through KVEngine's switch this way when raft.sm_type is not "mvcc".
//
// It is a method rather than an exported constant Reason string so that
// pkg/service — which pkg/engine already imports, so the reverse import is
// unavailable — can duck-type match this specific refusal via an unexported
// interface without a string comparison scattered across packages.
func (e *InvalidQueryError) UnsupportedQueryType() bool {
	return e.Reason == "unsupported query type"
}

// UniqueConstraintError is returned when a write would map a second key to a
// value already held under a unique secondary index. It is an APPLICATION
// error (a deterministic consequence of valid client input), so update
// handlers surface it to the client via the result payload rather than
// returning it from Update — which would stall consensus. See
// protocol.EncodeAppError.
type UniqueConstraintError struct {
	Index string
	Field string
}

func (e *UniqueConstraintError) Error() string {
	return "engine: unique constraint violation on index " + e.Index + " (field " + e.Field + ")"
}

// CommandDecodeError is returned when a committed command cannot be decoded
// by either the base KV wire protocol or the extended protocol — e.g. bit
// corruption or a version-skewed writer that encoded an entry this engine
// build does not understand. It is an APPLICATION error (a deterministic
// consequence of the specific committed bytes, not of engine state), so
// Update surfaces it to the client via the result payload rather than
// returning it from Update — which would stall consensus. See
// protocol.EncodeAppError.
type CommandDecodeError struct {
	KVErr  error
	ExtErr error
}

func (e *CommandDecodeError) Error() string {
	return "engine: command undecodable by base KV protocol (" + e.KVErr.Error() +
		") or extended protocol (" + e.ExtErr.Error() + ")"
}

// hexByte converts a byte to its two-character hexadecimal representation.
func hexByte(b byte) string {
	const hex = "0123456789abcdef"
	return string([]byte{hex[b>>4], hex[b&0x0f]})
}

// LessorResyncError is returned by MVCCEngine.Update when an apply failed and
// the lessor could not then be rebuilt from the committed lease table: the
// in-memory lease table may describe changes the store never committed.
type LessorResyncError struct {
	ApplyErr   error
	RestoreErr error
}

func (e *LessorResyncError) Error() string {
	return "engine: apply failed (" + e.ApplyErr.Error() + ") and the lessor could not be rebuilt from storage: " + e.RestoreErr.Error()
}

// Unwrap returns both causes.
func (e *LessorResyncError) Unwrap() []error {
	return []error{e.ApplyErr, e.RestoreErr}
}

// AuditChainResyncError is returned when a failed apply's replicated audit
// Chain could not be rebuilt from the committed audit table, mirroring
// LessorResyncError exactly for the same reason: the Chain's in-memory head
// for a batch that never committed must not outlive the failure, and a
// failure to resync it means the engine can no longer promise its next
// Append assigns a sequence no replica's committed log disagrees with.
type AuditChainResyncError struct {
	ApplyErr   error
	RestoreErr error
}

func (e *AuditChainResyncError) Error() string {
	return "engine: apply failed (" + e.ApplyErr.Error() + ") and the replicated audit chain could not be rebuilt from storage: " + e.RestoreErr.Error()
}

// Unwrap returns both causes.
func (e *AuditChainResyncError) Unwrap() []error {
	return []error{e.ApplyErr, e.RestoreErr}
}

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

package service

import (
	"encoding/base64"
	"errors"
	"strconv"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	dberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// The state machine refused a committed command by encoding the refusal into
// result.Data rather than failing the apply (which would halt lastApplied and
// stall every read and write on the group). protocol.AppErrorKind says what
// kind of refusal it is, and each kind has its own typed error below, so a
// caller — and every transport — can tell an absent subsystem from a bad TTL
// from a taken key without reading message text (go-qrdb#141, go-qrdb#557).
//
// Every one of them reports ErrNotStored: the entry committed and changed
// nothing.

// refusalErrors maps each refusal kind to its typed error. A map rather than a
// switch: the kinds are values, the dispatch is a lookup, and a kind added to
// protocol without a row here is caught by TestCheckResultError_EveryKind.
var refusalErrors = map[protocol.AppErrorKind]func(msg string) error{
	protocol.AppErrorCapability:  func(msg string) error { return &CapabilityUnsupportedError{Message: msg} },
	protocol.AppErrorInvalid:     func(msg string) error { return &CommandRejectedError{Message: msg} },
	protocol.AppErrorConflict:    func(msg string) error { return &CommandConflictError{Message: msg} },
	protocol.AppErrorUnavailable: func(msg string) error { return &SubsystemClosedError{Message: msg} },
	protocol.AppErrorFault:       func(msg string) error { return &ApplyFaultError{Message: msg} },
	protocol.AppErrorCorrupt:     func(msg string) error { return &CommandCorruptError{Message: msg} },
}

// checkResultError inspects result.Data for a state-machine-encoded application
// error (see protocol.EncodeAppError) and returns the typed error for its
// kind. The discriminated prefix is required so ordinary result payloads —
// notably the one-byte transaction success flag — are never misread as errors.
//
// A refused write guard (OpGuarded) is decoded FIRST, ahead of the generic
// kind dispatch below: its payload carries the key of the compare that
// failed, which guardRefusalError needs to tell a refused drop fence (a
// *database.DroppingError, the database is being dropped) apart from any
// other caller-supplied guard (*WriteGuardRefusedError) -- reading it as a
// generic AppErrorGuardRefused would lose which precondition failed.
func checkResultError(result sm.Result) error {
	if key, refused := protocol.DecodeGuardRefusal(result.Data); refused {
		return guardRefusalError(key)
	}
	// A write naming a lease the state machine does not hold is answered with
	// the same typed not-found error the pre-proposal lease check returns, so
	// a caller sees one error whichever side of the proposal caught it. The
	// apply refuses it before the write stages anything, so it is proven not
	// stored.
	if id, nf := protocol.DecodeLeaseNotFoundError(result.Data); nf {
		return markNotStored(&LeaseNotFoundError{LeaseID: id})
	}
	// A compaction refusal is decoded ahead of the kind dispatch like a guard
	// refusal: its payload carries the revisions the typed error reports.
	if reason, requested, bound, refused := protocol.DecodeCompactRefusal(result.Data); refused {
		if typed, known := compactRefusalErrors[reason]; known {
			return typed(requested, bound)
		}
	}
	// A capacity refusal is decoded ahead of the kind dispatch too: the apply
	// path enforces index.max_indexes and timeseries.max_metrics against the
	// replicated state (go-qrdb#1088), and the typed error carries the cap.
	if resource, maxCount, refused := protocol.DecodeLimitRefusal(result.Data); refused {
		if typed, known := limitRefusalErrors[resource]; known {
			return typed(int(maxCount))
		}
	}
	// A transaction whose reads would answer past the engine's bound is
	// refused with the bound and the bytes read, which the typed error
	// carries.
	if limit, read, refused := protocol.DecodeTxnReadRefusal(result.Data); refused {
		return &TxnReadResultTooLargeError{Limit: limit, Read: read}
	}
	if which, limit, need, refused := protocol.DecodeTxnLimitRefusal(result.Data); refused {
		return &TxnApplyLimitError{Which: which, Limit: limit, Need: need}
	}
	if protocol.IsTxnKeepRefusal(result.Data) {
		return &TxnKeepKeyNotFoundError{}
	}
	msg, kind, ok := protocol.DecodeAppErrorKind(result.Data)
	if !ok {
		return nil
	}
	return refusalErrors[kind](msg)
}

// limitRefusalErrors maps each capacity a command can be refused for to the
// typed error the service returns for it.
var limitRefusalErrors = map[protocol.LimitResource]func(maxCount int) error{
	protocol.LimitIndexes: func(maxCount int) error { return &IndexLimitError{Max: maxCount} },
	protocol.LimitMetrics: func(maxCount int) error { return &MetricLimitError{Max: maxCount} },
}

// CommandRejectedError reports a command the state machine understood and
// refused on its merits: an invalid lease TTL, a malformed time-series point.
// The request is the caller's to fix.
type CommandRejectedError struct {
	// Message is the refusal the state machine encoded into result.Data.
	Message string
}

// Error returns a human-readable description.
func (e *CommandRejectedError) Error() string { return "service: " + e.Message }

// Is reports the ErrNotStored marker: the command changed nothing.
func (e *CommandRejectedError) Is(target error) bool { return target == ErrNotStored }

// CommandConflictError reports a command that would have violated a
// uniqueness constraint: a unique-index value or a lease ID already taken.
type CommandConflictError struct {
	// Message is the refusal the state machine encoded into result.Data.
	Message string
}

// Error returns a human-readable description.
func (e *CommandConflictError) Error() string { return "service: " + e.Message }

// Is reports the ErrNotStored marker: the command changed nothing.
func (e *CommandConflictError) Is(target error) bool { return target == ErrNotStored }

// As presents the refusal as a *dberrors.QRDBError with Code ErrConflict, so
// a unique-index conflict on the service store carries the same code as on
// the embedded store (sdk.IsErrorCode(err, sdk.ErrConflict)), bare or wrapped
// in a *kvstore.NotAppliedError.
func (e *CommandConflictError) As(target any) bool {
	qe, ok := target.(**dberrors.QRDBError)
	if !ok {
		return false
	}
	*qe = &dberrors.QRDBError{Code: dberrors.ErrConflict, Op: "service.command", Err: e}
	return true
}

// SubsystemClosedError reports a command that reached a subsystem already
// closed on this replica (a closed lessor or time-series store). Retry once
// the node is serving again.
type SubsystemClosedError struct {
	// Message is the refusal the state machine encoded into result.Data.
	Message string
}

// Error returns a human-readable description.
func (e *SubsystemClosedError) Error() string { return "service: " + e.Message }

// Is reports the ErrNotStored marker: the command changed nothing.
func (e *SubsystemClosedError) Is(target error) bool { return target == ErrNotStored }

// ApplyFaultError reports a subsystem that failed while applying a command,
// for a reason the request did not cause.
type ApplyFaultError struct {
	// Message is the refusal the state machine encoded into result.Data.
	Message string
}

// Error returns a human-readable description.
func (e *ApplyFaultError) Error() string { return "service: " + e.Message }

// Is reports the ErrNotStored marker: the command changed nothing.
func (e *ApplyFaultError) Is(target error) bool { return target == ErrNotStored }

// CommandCorruptError reports a committed command the state machine could not
// decode: the log holds bytes no writer of this version produced. A retry of
// the same request is not the remedy.
type CommandCorruptError struct {
	// Message is the refusal the state machine encoded into result.Data.
	Message string
}

// Error returns a human-readable description.
func (e *CommandCorruptError) Error() string { return "service: " + e.Message }

// Is reports the ErrNotStored marker: the command changed nothing.
func (e *CommandCorruptError) Is(target error) bool { return target == ErrNotStored }

// WriteGuardError reports that a WriteGuard could not be built or applied to
// a command: a compare that cannot be encoded, a target a guard cannot
// evaluate on every state machine, or a command that is empty or already
// guarded. It is raised before anything is proposed.
type WriteGuardError struct {
	// Err is the underlying encoding or validation failure.
	Err error
}

// Error returns a human-readable description.
func (e *WriteGuardError) Error() string {
	return "service: write guard: " + e.Err.Error()
}

// Unwrap returns the underlying failure.
func (e *WriteGuardError) Unwrap() error {
	return e.Err
}

// Is reports the ErrNotStored marker: the command was never proposed.
func (e *WriteGuardError) Is(target error) bool {
	return target == ErrNotStored
}

// WriteGuardRefusedError reports that a write's guard did not hold when the
// state machine applied it, so the write changed nothing. A refused drop
// fence is reported as *database.DroppingError instead; this is every other
// guard.
type WriteGuardRefusedError struct {
	// Key is the key of the compare that did not hold.
	Key string
}

// The reasons of the write refusals a server puts on the wire, so a remote
// client rebuilds the typed error rather than a bare Aborted or
// AlreadyExists status (REST sends 409 for both).
const (
	// ReasonWriteGuardRefused is the reason of a *WriteGuardRefusedError.
	ReasonWriteGuardRefused = "WRITE_GUARD_REFUSED"
	// ReasonCommandConflict is the reason of a *CommandConflictError.
	ReasonCommandConflict = "COMMAND_CONFLICT"
)

// The metadata names of the write refusals.
const (
	// metadataKeyBase64 carries a guard key as standard base64, since a key
	// is arbitrary bytes and wire metadata values must be UTF-8.
	metadataKeyBase64 = "key_base64"
	metadataMessage   = "message"
)

// Metadata encodes the refusal for the wire.
func (e *WriteGuardRefusedError) Metadata() map[string]string {
	return map[string]string{metadataKeyBase64: base64.StdEncoding.EncodeToString([]byte(e.Key))}
}

// WriteGuardRefusedFromMetadata rebuilds the error Metadata encoded. A key
// that is not valid base64 is left empty.
func WriteGuardRefusedFromMetadata(md map[string]string) *WriteGuardRefusedError {
	key, err := base64.StdEncoding.DecodeString(md[metadataKeyBase64])
	if err != nil {
		return &WriteGuardRefusedError{}
	}
	return &WriteGuardRefusedError{Key: string(key)}
}

// Metadata encodes the refusal for the wire.
func (e *CommandConflictError) Metadata() map[string]string {
	return map[string]string{metadataMessage: e.Message}
}

// CommandConflictFromMetadata rebuilds the error Metadata encoded.
func CommandConflictFromMetadata(md map[string]string) *CommandConflictError {
	return &CommandConflictError{Message: md[metadataMessage]}
}

// Error returns a human-readable description.
func (e *WriteGuardRefusedError) Error() string {
	return "service: write guard refused on key " + strconv.Quote(e.Key)
}

// Is reports the ErrNotStored marker and kvstore.ErrNotApplied: the entry
// committed, its condition did not hold, and it applied nothing.
func (e *WriteGuardRefusedError) Is(target error) bool {
	return target == ErrNotStored || target == kvstore.ErrNotApplied
}

// CapabilityUnsupportedError reports that the state machine serving this
// request was not built to perform the operation: an opcode it has no handler
// for, or a subsystem it was constructed without.
//
// It is deliberately distinct from CommandRejectedError and
// CommandConflictError, which report outcomes refused on their merits — an
// invalid lease TTL, a unique-index violation. Those are client errors about
// the REQUEST; this one is about the NODE, and a caller wanting to fall back to
// a different verb needs to tell them apart without reading message text
// (go-qrdb#141). The entry committed and changed nothing.
type CapabilityUnsupportedError struct {
	// Message is the error string the state machine encoded into result.Data.
	Message string
}

// Error returns a human-readable description.
func (e *CapabilityUnsupportedError) Error() string {
	return "service: " + e.Message
}

// Is reports the ErrNotStored marker: the command reached consensus and stored
// nothing.
func (e *CapabilityUnsupportedError) Is(target error) bool {
	return target == ErrNotStored
}

// KeyNotFoundError is returned when a KV lookup finds no matching key.
type KeyNotFoundError struct {
	Key string
}

// Error returns a human-readable description of the missing key.
func (e *KeyNotFoundError) Error() string {
	return "service: key not found: " + e.Key
}

// KeyNotFound returns the key that was not found. A package this one imports
// (pkg/lock) recognises absence by this method, since it cannot name the type.
func (e *KeyNotFoundError) KeyNotFound() string {
	return e.Key
}

// EncodeRequestError is returned when a request cannot be encoded into a
// command, so no proposal was ever made.
//
// It exists because the alternative was a lie with consequences. Encoding used
// to be infallible; now that the encoders refuse a field longer than its length
// field can describe (go-qrdb#52), every one of those call sites had a new
// failure to report and reported it as ProposeError — "the Raft proposal
// failed" — for a proposal that had not been attempted. The transports map
// ProposeError to gRPC Internal and HTTP 500, so a caller sending an oversized
// key was told the cluster was broken: an alert fires, and a client that retries
// on 5xx retries an input that cannot ever succeed.
//
// This is a CLIENT error. The transports map it to InvalidArgument and 400.
type EncodeRequestError struct {
	Err error
}

// Error returns a human-readable description of the encoding failure.
func (e *EncodeRequestError) Error() string {
	return "service: cannot encode request: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *EncodeRequestError) Unwrap() error {
	return e.Err
}

// Is reports the ErrNotStored marker: a request that could not be encoded was
// never proposed, so nothing was stored.
func (e *EncodeRequestError) Is(target error) bool {
	return target == ErrNotStored
}

// TransactionResultError is returned when a transaction's apply result cannot
// be decoded, or does not answer every op of the branch it ran. The
// transaction was applied; only its answer is unreadable, so this is a SERVER
// error: a client cannot tell from it which branch ran or what a read saw.
type TransactionResultError struct {
	Err error
}

// Error returns a human-readable description of the decode failure.
func (e *TransactionResultError) Error() string {
	return "service: cannot decode transaction result: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *TransactionResultError) Unwrap() error {
	return e.Err
}

// TransactionResultShapeError is the Err of a TransactionResultError whose
// result decoded but answers a different number of ops than the executed
// branch holds.
type TransactionResultShapeError struct {
	Ops     int
	Answers int
}

// Error returns a human-readable description of the mismatch.
func (e *TransactionResultShapeError) Error() string {
	return "transaction result answers " + strconv.Itoa(e.Answers) + " ops, branch holds " + strconv.Itoa(e.Ops)
}

// ProposeError is returned when a Raft proposal fails.
type ProposeError struct {
	Err error
}

// Error returns a human-readable description of the proposal failure.
func (e *ProposeError) Error() string {
	return "service: propose failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *ProposeError) Unwrap() error {
	return e.Err
}

// Is reports the ErrOutcomeUnknown marker.
//
// This is the one write failure that genuinely may have landed: SyncPropose
// can commit the entry and then fail to deliver its response, so the value is
// durable and the caller was told nothing. Every other error out of a
// proposal is raised before the entry can commit and marks ErrNotStored
// instead.
func (e *ProposeError) Is(target error) bool {
	return target == ErrOutcomeUnknown
}

// translateProposeError converts a QuicRaft proposal error into the service
// layer's typed vocabulary: a not-leader refusal keeps its routing detail as
// NotLeaderError, a write refused before it was proposed keeps its own error,
// and every other failure is a ProposeError. A ProposeError says the outcome is
// unknown, which a refusal marked ErrNotStored disproves.
//
// It is the one translation every proposing service uses. Seven services each
// used to carry an identical method of their own, and the vector service,
// which carried none, reported every proposal failure through an untyped code
// no transport mapped.
func translateProposeError(err error) error {
	if nle, ok := notLeaderRefusal(err); ok {
		return nle
	}
	if errors.Is(err, ErrNotStored) && !quicraft.MaybeApplied(err) {
		return err
	}
	return &ProposeError{Err: err}
}

// notLeaderRefusal returns the service form of a go-quicraft not-leader
// refusal: a request the node turned away, proven not stored. A not-leader
// error under quicraft.MaybeAppliedError is no refusal. It reaches a proposal
// already in the log when its leader steps down, and the entry may still
// commit under the next leader, so marking it not stored, forwarding it or
// sending it again could apply it twice. It keeps its wrapper and stays an
// outcome-unknown failure.
func notLeaderRefusal(err error) (*NotLeaderError, bool) {
	var nle *quicraft.NotLeaderError
	if quicraft.MaybeApplied(err) || !errors.As(err, &nle) {
		return nil, false
	}
	return &NotLeaderError{
		ShardID:       nle.ShardID,
		LeaderID:      nle.LeaderID,
		LeaderAddress: nle.LeaderAddress,
	}, true
}

// SubsystemNotConfiguredError is returned when a request reaches a state
// machine that was built without the subsystem the request needs. It is the
// service-layer spelling of statemachine.ServiceNotConfiguredError, translated
// at this boundary for the same reason NotLeaderError is: a caller above the
// service layer should not have to reach into the state machine's error types
// to tell a missing capability apart from a genuine failure.
//
// The distinction matters because some subsystems are optional accelerators.
// A node built on the "memory" state machine has no index subsystem at all, so
// asking it for the indexes on a table is not an error condition -- the honest
// answer is that there are none, and the query planner should scan. Reported
// as an opaque read failure instead, it failed every SQL query carrying a
// WHERE clause on such a node.
type SubsystemNotConfiguredError struct {
	Subsystem string
}

// Error returns a human-readable description of the missing subsystem.
func (e *SubsystemNotConfiguredError) Error() string {
	return "service: " + e.Subsystem + " subsystem not configured on this state machine"
}

// ReadError is returned when a linearizable read fails.
type ReadError struct {
	Err error
}

// Error returns a human-readable description of the read failure.
func (e *ReadError) Error() string {
	return "service: read failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *ReadError) Unwrap() error {
	return e.Err
}

// NotLeaderError is returned when an operation requires the leader but
// the local node is not the current leader. It carries the current
// leader's identity so callers can redirect.
type NotLeaderError struct {
	ShardID       uint64
	LeaderID      uint64
	LeaderAddress string
}

// Error returns a human-readable description of the not-leader condition.
func (e *NotLeaderError) Error() string {
	if e.LeaderID == 0 {
		return "service: not leader for shard " + strconv.FormatUint(e.ShardID, 10) + ", leader unknown"
	}
	return "service: not leader for shard " + strconv.FormatUint(e.ShardID, 10) +
		", leader is replica " + strconv.FormatUint(e.LeaderID, 10) +
		" at " + e.LeaderAddress
}

// NotLeaderShard returns the shard this node does not lead. The SDK's
// transport carries the same refusal as its own type, which this package
// cannot name; LeadershipTransient recognises a not-leader of either layer by
// this method.
func (e *NotLeaderError) NotLeaderShard() uint64 {
	return e.ShardID
}

// notLeaderErr is a not-leader refusal of any layer: this package's
// *NotLeaderError or a transport's carrying of it.
type notLeaderErr interface {
	error
	NotLeaderShard() uint64
}

// Is reports the ErrNotStored marker: a node that is not the leader cannot
// commit the entry, so the proposal was refused rather than applied.
func (e *NotLeaderError) Is(target error) bool {
	return target == ErrNotStored
}

// LeaderAddress reports whether err refuses an operation because this node
// does not lead -- *NotLeaderError, or *AdminCredentialNotLeaderError from
// the ceremony leader gate -- and, if so, the leader's Raft address it
// names, "" when no leader is known. It is how a transport decides that a
// refusal is one it forwards to the leader.
func LeaderAddress(err error) (string, bool) {
	if nle, ok := errors.AsType[*NotLeaderError](err); ok {
		return nle.LeaderAddress, true
	}
	if acnle, ok := errors.AsType[*AdminCredentialNotLeaderError](err); ok {
		return acnle.LeaderAddress, true
	}
	return "", false
}

// leadershipTransient are the Raft errors of a shard electing a leader or
// moving it: a request that timed out while no leader answered, was aborted
// by the leadership change, reached a replica that is not, or not yet, the
// leader, reached a leader still inside its ReadIndex warm-up, or reached a
// leader handing its leadership to another replica. quicraft refuses a
// request during a transfer before it enters the log, so the identical
// request is safe to repeat once the transfer ends.
var leadershipTransient = []error{
	quicraft.ErrTimeout,
	quicraft.ErrAborted,
	quicraft.ErrNotLeader,
	quicraft.ErrShardNotReady,
	quicraft.ErrReadIndexNotReady,
	quicraft.ErrTransferInProgress,
	// A cluster write whose attempt ran past its own deadline while the
	// caller's context was live: a loaded host, not a final answer (#1904).
	cluster.ErrAttemptDeadline,
}

// LeadershipTransient reports whether err, from a read or write through this
// package, is its shard electing a leader or its leader moving: a state the
// next attempt, after the election, does not share. Anything else -- a
// missing key, a refused permission, a sealed or corrupt store, a cancelled
// request -- is final, and a caller that waits out an election must not retry
// it.
//
// A *NotLeaderError is transient whether or not it names a leader: unnamed,
// one is being elected; named, leadership moved under the request. A timed-out
// write may still have committed, so a caller retrying a write must make it
// idempotent first.
func LeadershipTransient(err error) bool {
	for _, transient := range leadershipTransient {
		if errors.Is(err, transient) {
			return true
		}
	}
	var nl notLeaderErr
	return errors.As(err, &nl)
}

// MembershipError is returned when a membership change operation fails.
type MembershipError struct {
	Op  string
	Err error
}

// MemberNotObserverError is returned by AdminService.PromoteMember when
// replicaID is not a committed observer of shardID: it is absent entirely,
// already a voter, or a witness. Only an observer can be promoted.
type MemberNotObserverError struct {
	ShardID   uint64
	ReplicaID uint64
}

// Error returns a human-readable description of the refusal.
func (e *MemberNotObserverError) Error() string {
	return "service: replica " + strconv.FormatUint(e.ReplicaID, 10) + " of shard " +
		strconv.FormatUint(e.ShardID, 10) + " is not a committed observer"
}

// Error returns a human-readable description of the membership failure.
func (e *MembershipError) Error() string {
	return "service: membership " + e.Op + " failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *MembershipError) Unwrap() error {
	return e.Err
}

// SnapshotRequestError is returned when a snapshot request fails.
type SnapshotRequestError struct {
	Err error
}

// Error returns a human-readable description of the snapshot request failure.
func (e *SnapshotRequestError) Error() string {
	return "service: snapshot request failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *SnapshotRequestError) Unwrap() error {
	return e.Err
}

// DrainError is returned when a drain operation fails.
type DrainError struct {
	Err error
}

// Error returns a human-readable description of the drain failure.
func (e *DrainError) Error() string {
	return "service: drain failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *DrainError) Unwrap() error {
	return e.Err
}

// ---------------------------------------------------------------------------
// Shard management errors
// ---------------------------------------------------------------------------

// UserRangeShardError is returned when an admin start names a shard ID in the
// user range. The cluster issues those IDs to databases (shard.Claimer); a
// group started on one by hand could hold an ID the claimer gives a database.
type UserRangeShardError struct {
	ShardID uint64
}

// Error returns a human-readable description of the refusal.
func (e *UserRangeShardError) Error() string {
	return "service: shard " + strconv.FormatUint(e.ShardID, 10) +
		" is in the user range, which the cluster issues to databases; start a shard below " +
		strconv.FormatUint(shard.UserMin, 10)
}

// ShardStartError is returned when starting a Raft shard fails.
type ShardStartError struct {
	ShardID uint64
	Err     error
}

// Error returns a human-readable description of the shard start failure.
func (e *ShardStartError) Error() string {
	return "service: start shard " + strconv.FormatUint(e.ShardID, 10) + " failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *ShardStartError) Unwrap() error {
	return e.Err
}

// ShardStopError is returned when stopping a Raft shard fails.
type ShardStopError struct {
	ShardID uint64
	Err     error
}

// Error returns a human-readable description of the shard stop failure.
func (e *ShardStopError) Error() string {
	return "service: stop shard " + strconv.FormatUint(e.ShardID, 10) + " failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *ShardStopError) Unwrap() error {
	return e.Err
}

// ShardStateError is returned when querying a shard's Raft state fails.
type ShardStateError struct {
	ShardID uint64
	Err     error
}

// Error returns a human-readable description of the shard state query failure.
func (e *ShardStateError) Error() string {
	return "service: get shard state " + strconv.FormatUint(e.ShardID, 10) + " failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *ShardStateError) Unwrap() error {
	return e.Err
}

// NoStateMachineFactoryError is returned when StartShard is called but no
// state machine factory has been configured on the AdminService.
type NoStateMachineFactoryError struct{}

// Error returns a human-readable description.
func (e *NoStateMachineFactoryError) Error() string {
	return "service: no state machine factory configured"
}

// ---------------------------------------------------------------------------
// MVCC errors
// ---------------------------------------------------------------------------

// RevisionCompactedError is returned when a read targets a revision that
// has been compacted and is no longer available.
type RevisionCompactedError struct {
	Requested int64
	Compacted int64
}

// Error returns a human-readable description of the compacted revision.
func (e *RevisionCompactedError) Error() string {
	return "service: revision " + strconv.FormatInt(e.Requested, 10) +
		" has been compacted (earliest available: " +
		strconv.FormatInt(e.Compacted, 10) + ")"
}

// RevisionNotFoundError is returned when the requested revision does
// not exist.
type RevisionNotFoundError struct {
	Revision int64
}

// Error returns a human-readable description of the missing revision.
func (e *RevisionNotFoundError) Error() string {
	return "service: revision not found: " + strconv.FormatInt(e.Revision, 10)
}

// ---------------------------------------------------------------------------
// Transaction errors
// ---------------------------------------------------------------------------

// TransactionConflictError is returned when a transaction's compare
// preconditions fail, indicating a concurrent modification.
type TransactionConflictError struct {
	Key string
}

// Error returns a human-readable description of the conflict.
func (e *TransactionConflictError) Error() string {
	return "service: transaction conflict on key: " + e.Key
}

// ---------------------------------------------------------------------------
// Watch errors
// ---------------------------------------------------------------------------

// WatchCanceledError is returned when a watch is canceled due to
// server-side conditions such as compaction past the watcher's revision.
type WatchCanceledError struct {
	Reason string
}

// Error returns a human-readable description of the cancellation.
func (e *WatchCanceledError) Error() string {
	return "service: watch canceled: " + e.Reason
}

// ---------------------------------------------------------------------------
// Lease errors
// ---------------------------------------------------------------------------

// LeaseNotFoundError is returned when an operation references a lease
// that does not exist.
type LeaseNotFoundError struct {
	LeaseID int64
}

// Error returns a human-readable description of the missing lease.
func (e *LeaseNotFoundError) Error() string {
	return "service: lease not found: " + strconv.FormatInt(e.LeaseID, 10)
}

// LeaseTTLNotLeaderError is returned by LeaseService.TimeToLive on a node
// whose replica holds the lease but does not lead the shard. The leader renews
// leases in memory, so only it knows a lease's remaining TTL; the request is
// answered there, as etcd's leader answers it. It unwraps to the
// *NotLeaderError naming the leader, so every transport that forwards a
// not-leader refusal forwards this one, and one that does not answers it as
// unavailable.
//
// Lease is this replica's view: the lease exists and its attached keys are
// current, both being replicated, but its RemainingTTL is not. A caller that
// needs only the lease's existence or its keys -- an ownership check -- may
// use it.
type LeaseTTLNotLeaderError struct {
	NotLeaderError
	Lease *Lease
}

// Unwrap returns the not-leader refusal naming the shard's leader.
func (e *LeaseTTLNotLeaderError) Unwrap() error { return &e.NotLeaderError }

// LeaseExists returns the lease err reports as held on this node: nil when err
// is nil, the replica's view of the lease when err is a
// *LeaseTTLNotLeaderError, and err otherwise. A caller asking TimeToLive only
// whether a lease exists, or which keys it holds, needs no answer from the
// leader.
func LeaseExists(l *Lease, err error) (*Lease, error) {
	var stale *LeaseTTLNotLeaderError
	if errors.As(err, &stale) {
		return stale.Lease, nil
	}
	return l, err
}

// LeaseExpiredError is returned when an operation targets a lease that
// has already expired.
type LeaseExpiredError struct {
	LeaseID int64
}

// Error returns a human-readable description of the expired lease.
func (e *LeaseExpiredError) Error() string {
	return "service: lease expired: " + strconv.FormatInt(e.LeaseID, 10)
}

// LeaseExistsError is returned when attempting to create a lease with
// an ID that is already in use.
type LeaseExistsError struct {
	LeaseID int64
}

// Error returns a human-readable description of the duplicate lease.
func (e *LeaseExistsError) Error() string {
	return "service: lease already exists: " + strconv.FormatInt(e.LeaseID, 10)
}

// ---------------------------------------------------------------------------
// Batch errors
// ---------------------------------------------------------------------------

// BatchError is returned when a batch operation fails.
type BatchError struct {
	Index int
	Err   error
}

// Error returns a human-readable description of the batch failure.
func (e *BatchError) Error() string {
	return "service: batch operation " + strconv.Itoa(e.Index) +
		" failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *BatchError) Unwrap() error {
	return e.Err
}

// ---------------------------------------------------------------------------
// Index errors
// ---------------------------------------------------------------------------

// IndexNotFoundError is returned when an operation references an index
// that does not exist.
type IndexNotFoundError struct {
	Name string
}

// Error returns a human-readable description of the missing index.
func (e *IndexNotFoundError) Error() string {
	return "service: index not found: " + e.Name
}

// IndexExistsError is returned when attempting to create an index with
// a name that is already in use.
type IndexExistsError struct {
	Name string
}

// Error returns a human-readable description of the duplicate index.
func (e *IndexExistsError) Error() string {
	return "service: index already exists: " + e.Name
}

// ---------------------------------------------------------------------------
// Time-series errors
// ---------------------------------------------------------------------------

// TimeSeriesError is returned when a time-series operation fails.
type TimeSeriesError struct {
	Op  string
	Err error
}

// Error returns a human-readable description of the time-series failure.
func (e *TimeSeriesError) Error() string {
	return "service: timeseries " + e.Op + " failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *TimeSeriesError) Unwrap() error {
	return e.Err
}

// ---------------------------------------------------------------------------
// Consistency errors
// ---------------------------------------------------------------------------

// ConsistencyError is returned when a read cannot satisfy the requested
// consistency level.
type ConsistencyError struct {
	Level  string
	Reason string
}

// Error returns a human-readable description of the consistency failure.
func (e *ConsistencyError) Error() string {
	return "service: consistency " + e.Level + ": " + e.Reason
}

// ---------------------------------------------------------------------------
// Entity errors
// ---------------------------------------------------------------------------

// EntityEmptyDataError is returned when a PutEntity request contains
// nil or zero-length data.
type EntityEmptyDataError struct {
	EntityType EntityType
	ID         string
}

// Error returns a human-readable description of the empty data error.
func (e *EntityEmptyDataError) Error() string {
	return "service: entity data must not be empty: " + string(e.EntityType) + "/" + e.ID
}

// Is reports the ErrNotStored marker: the request was rejected on validation,
// before anything was proposed.
func (e *EntityEmptyDataError) Is(target error) bool {
	return target == ErrNotStored
}

// EntityEmptyIDError is returned when a request contains an empty entity ID.
type EntityEmptyIDError struct {
	EntityType EntityType
}

// Error returns a human-readable description of the empty ID error.
func (e *EntityEmptyIDError) Error() string {
	return "service: entity ID must not be empty for type: " + string(e.EntityType)
}

// Is reports the ErrNotStored marker: the request was rejected on validation,
// before anything was proposed.
func (e *EntityEmptyIDError) Is(target error) bool {
	return target == ErrNotStored
}

// EntityEmptyTypeError is returned when a request contains an empty entity type.
type EntityEmptyTypeError struct{}

// Error returns a human-readable description of the empty type error.
func (e *EntityEmptyTypeError) Error() string {
	return "service: entity type must not be empty"
}

// Is reports the ErrNotStored marker: the request was rejected on validation,
// before anything was proposed.
func (e *EntityEmptyTypeError) Is(target error) bool {
	return target == ErrNotStored
}

// InvalidPageTokenError is returned when a page token cannot be parsed.
type InvalidPageTokenError struct {
	Token string
}

// Error returns a human-readable description of the invalid page token.
func (e *InvalidPageTokenError) Error() string {
	return "service: invalid page token: " + e.Token
}

// ---------------------------------------------------------------------------
// Entity batch/transaction operation errors
// ---------------------------------------------------------------------------

// InvalidEntityOpTypeError is returned when a batch or transaction entity
// operation has an unrecognized type string.
type InvalidEntityOpTypeError struct {
	OpType string
}

// Error returns a human-readable description of the invalid op type.
func (e *InvalidEntityOpTypeError) Error() string {
	return "service: invalid entity operation type: " + e.OpType
}

// BatchEntityEmptyOpsError is returned when a BatchEntityRequest contains
// no operations. This is distinct from the raw batch which allows empty ops.
type BatchEntityEmptyOpsError struct{}

// Error returns a human-readable description.
func (e *BatchEntityEmptyOpsError) Error() string {
	return "service: batch entity request must contain at least one operation"
}

// UnsupportedTransactionOpError is returned when a transaction success or
// failure branch contains an operation type other than Put or Delete.
// A transaction's selected branch is executed atomically as a single Raft
// write; the wire protocol carries only a succeeded flag back from the
// state machine, with no per-operation read-result channel, so branch
// operations are write-only by design. A read (Get, Range) — or any other
// unrecognized OpType — in a branch is a client error and is rejected
// before the transaction is encoded or proposed to Raft, rather than being
// silently coerced into a write. Callers needing a read as part of a CAS
// decision should perform it before calling Execute/ExecuteWithMode (its
// result can feed the transaction's Compare preconditions); reads mixed
// with writes in a single atomic call are supported by BatchServicer.
type UnsupportedTransactionOpError struct {
	OpType OpType
}

// Error returns a human-readable description of the unsupported op type.
func (e *UnsupportedTransactionOpError) Error() string {
	return "service: unsupported transaction operation type " + strconv.Itoa(int(e.OpType)) +
		" (transaction branches support only Put and Delete)"
}

// TransactionGetRangeEndError is returned when a get carries a range end it
// cannot read: in a transaction branch, a range end that does not sort after
// the key; outside a transaction (batch and prefix-move ops), any range end.
// The request is refused before the hard-confinement guard and before
// encoding, so nothing is proposed.
type TransactionGetRangeEndError struct {
	Key []byte
}

// Error returns a human-readable description of the ranged get.
func (e *TransactionGetRangeEndError) Error() string {
	return "service: transaction get of key " + strconv.Quote(string(e.Key)) +
		" carries a range end it cannot read (in a transaction the range end must sort after the key; a batch get reads one key)"
}

// TransactionCompareRangeEndError is returned when a transaction compare
// carries a range end that does not sort after its key, so it names no key
// range. The request is refused before anything is proposed.
type TransactionCompareRangeEndError struct {
	Key []byte
}

// Error returns a human-readable description of the inverted compare range.
func (e *TransactionCompareRangeEndError) Error() string {
	return "service: transaction compare of key " + strconv.Quote(string(e.Key)) +
		" carries a range end that does not sort after the key"
}

// ---------------------------------------------------------------------------
// Import errors
// ---------------------------------------------------------------------------

// ImportInvalidFormatError is returned when the import format parameter
// is not one of the supported values: "csv", "json", or "archive".
type ImportInvalidFormatError struct {
	Format string
}

// Error returns a human-readable description.
func (e *ImportInvalidFormatError) Error() string {
	return "service: invalid import format: " + e.Format + " (expected csv, json, yaml, ndjson, archive, or auto)"
}

// ImportMissingKeyFieldError is returned when the keyField is empty.
type ImportMissingKeyFieldError struct{}

// Error returns a human-readable description.
func (e *ImportMissingKeyFieldError) Error() string {
	return "service: import keyField is required"
}

// ImportInvalidValueModeError is returned when the valueMode parameter
// is not one of the supported values: "field" or "row".
type ImportInvalidValueModeError struct {
	Mode string
}

// Error returns a human-readable description.
func (e *ImportInvalidValueModeError) Error() string {
	return "service: invalid import valueMode: " + e.Mode + " (expected field or row)"
}

// ImportMissingValueFieldError is returned when valueMode is "field" but
// the valueField parameter is empty.
type ImportMissingValueFieldError struct{}

// Error returns a human-readable description.
func (e *ImportMissingValueFieldError) Error() string {
	return "service: import valueField is required when valueMode is 'field'"
}

// ImportParseError is returned when the input file cannot be parsed.
type ImportParseError struct {
	Err error
}

// Error returns a human-readable description.
func (e *ImportParseError) Error() string {
	return "service: import parse failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *ImportParseError) Unwrap() error {
	return e.Err
}

// ImportTransactionAbortedError is returned when a transactional import
// fails and all operations are rolled back.
type ImportTransactionAbortedError struct {
	Row     int
	Key     string
	Message string
}

// Error returns a human-readable description.
func (e *ImportTransactionAbortedError) Error() string {
	return "service: import aborted at row " + strconv.Itoa(e.Row) +
		" (key=" + e.Key + "): " + e.Message
}

// ImportArchiveError is returned when archive extraction fails.
type ImportArchiveError struct {
	Err error
}

// Error returns a human-readable description.
func (e *ImportArchiveError) Error() string {
	return "service: import archive extraction failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *ImportArchiveError) Unwrap() error {
	return e.Err
}

// ImportArchiveExpandedTooLargeError is returned when the cumulative
// decompressed bytes produced while extracting a zip/tar/tar.gz archive
// (summed across every member) exceed maxImportExpandedBytes. This guards
// against archive ("zip bomb") inputs that are small on the wire but
// expand to an unbounded amount of memory when decompressed.
type ImportArchiveExpandedTooLargeError struct {
	Max int
}

// Error returns a human-readable description.
func (e *ImportArchiveExpandedTooLargeError) Error() string {
	return "service: import archive decompressed content exceeds maximum expanded size of " + strconv.Itoa(e.Max) + " bytes"
}

// ImportTooManyEntriesError is returned when a zip/tar/tar.gz archive
// contains more entries than maxImportArchiveEntries. This guards against
// archives with a huge number of tiny or empty entries that exhaust CPU
// and memory processing per-entry bookkeeping even while individually
// staying under the expanded-bytes budget.
type ImportTooManyEntriesError struct {
	Max int
}

// Error returns a human-readable description.
func (e *ImportTooManyEntriesError) Error() string {
	return "service: import archive contains more than the maximum of " + strconv.Itoa(e.Max) + " entries"
}

// ImportTooManyRowsError is returned when a parsed import contains more
// records than maxImportRows, regardless of source format. Callers with
// larger datasets should split them across multiple Import calls.
type ImportTooManyRowsError struct {
	Max int
}

// Error returns a human-readable description.
func (e *ImportTooManyRowsError) Error() string {
	return "service: import contains more than the maximum of " + strconv.Itoa(e.Max) + " rows"
}

// ImportProposalTooLargeError is returned when a transactional import's
// total encoded batch command would exceed maxImportProposalBytes, the
// ceiling go-quicraft enforces on any single Raft log entry. Unlike
// non-transactional imports (which are split into multiple sequential
// proposals), a transactional import cannot be chunked without breaking
// its all-or-nothing guarantee, so it is rejected outright instead.
type ImportProposalTooLargeError struct {
	Max int
}

// Error returns a human-readable description.
func (e *ImportProposalTooLargeError) Error() string {
	return "service: transactional import's encoded batch command exceeds the maximum proposal size of " +
		strconv.Itoa(e.Max) + " bytes; split the import into smaller, non-transactional batches"
}

// TxnReadResultTooLargeError is returned when the reply of a transaction's
// executed branch -- its framing and every entry its reads answer -- could
// encode to more than Limit bytes (MaxReplyBytes). A transaction's reads run
// inside the replicated apply and travel back in one reply, so the bound is checked before any write of the branch is staged:
// the transaction is refused whole, nothing is applied, and the group keeps
// applying. Read is the byte count at which the bound was crossed; it is a
// lower bound on what the reads would have answered, never the full size.
type TxnReadResultTooLargeError struct {
	Limit int64
	Read  int64
}

// Error returns a human-readable description.
func (e *TxnReadResultTooLargeError) Error() string {
	return "service: transaction reply is at least " + strconv.FormatInt(e.Read, 10) +
		" bytes, past the limit of " + strconv.FormatInt(e.Limit, 10) +
		" bytes; read fewer or smaller keys per transaction"
}

// TxnApplyLimitError is returned when the executed branch of a transaction
// crossed a fixed bound of the apply path: the bytes its puts store, kept
// values included (MaxTxnStoredBytes), or the keys and value bytes its sorted
// and bounded reads and keeping puts visit (MaxTxnVisitedKeys,
// MaxTxnReadBytes). Need is where the bound was crossed, a lower bound on
// what the branch needs. The transaction is refused whole and nothing is
// written, so it matches ErrNotStored.
type TxnApplyLimitError struct {
	Which protocol.TxnLimit
	Limit int64
	Need  int64
}

// Error returns a human-readable description.
func (e *TxnApplyLimitError) Error() string {
	return "service: transaction " + e.Which.String() + ": at least " + strconv.FormatInt(e.Need, 10) +
		", past the limit of " + strconv.FormatInt(e.Limit, 10) + "; split the transaction"
}

// Is reports the refusal as proven not stored.
func (*TxnApplyLimitError) Is(target error) bool { return target == ErrNotStored }

// TransactionTooLargeError is returned, before anything is encoded or
// proposed, for a transaction whose command is larger than one log entry
// (MaxTransactionCommandBytes). It matches ErrNotStored.
type TransactionTooLargeError struct {
	Max int
}

// Error returns a human-readable description.
func (e *TransactionTooLargeError) Error() string {
	return "service: transaction command exceeds the log entry limit of " + strconv.Itoa(e.Max) +
		" bytes; split the transaction"
}

// Is reports the refusal as proven not stored.
func (*TransactionTooLargeError) Is(target error) bool { return target == ErrNotStored }

// TxnKeepKeyNotFoundError is returned when a put of a transaction's executed
// branch keeps the value or lease of its key (Op.KeepValue, Op.KeepLease) and
// the key is absent. The transaction is refused whole and nothing is written,
// so it matches ErrNotStored.
type TxnKeepKeyNotFoundError struct{}

// Error returns a human-readable description.
func (*TxnKeepKeyNotFoundError) Error() string {
	return "service: a transaction put keeps the value or lease of a key that does not exist"
}

// Is reports the refusal as proven not stored.
func (*TxnKeepKeyNotFoundError) Is(target error) bool { return target == ErrNotStored }

// ---------------------------------------------------------------------------
// Barrier errors
// ---------------------------------------------------------------------------

// ErrNodeClosed is returned by an operation that needs a node which Close has
// begun or finished tearing down — an Unseal, or an encryption migration
// refused rather than queued behind Close. The node is going away underneath
// the request, not refusing it, so every transport answers it as retryable:
// 503 on REST, Unavailable on gRPC, unix, QUIC and MCP. Match it with
// errors.Is.
var ErrNodeClosed error = &nodeClosedError{}

// nodeClosedError is the concrete type behind ErrNodeClosed.
type nodeClosedError struct{}

// Error returns a human-readable description.
func (e *nodeClosedError) Error() string { return "service: node closed" }

// ErrNilRequest is returned when a service method that takes a request
// struct is handed nil.
var ErrNilRequest = &nilRequestError{}

// nilRequestError is the concrete type behind ErrNilRequest.
type nilRequestError struct{}

// Error returns a human-readable description.
func (e *nilRequestError) Error() string { return "service: nil request" }

// ErrCeremonyNotConfigured is returned when a Security Officer operation is
// attempted but no CeremonyService has been wired into the BarrierService.
// Use NewBarrierServiceWithCeremony to enable officer registration and share
// claim operations.
var ErrCeremonyNotConfigured = &ceremonyNotConfiguredError{}

// ceremonyNotConfiguredError is the concrete type behind ErrCeremonyNotConfigured.
type ceremonyNotConfiguredError struct{}

// Error returns a human-readable description.
func (e *ceremonyNotConfiguredError) Error() string {
	return "service: ceremony service not configured; use NewBarrierServiceWithCeremony"
}

// BarrierManagerNotConfiguredError is returned when a barrier operation is
// attempted but no DatabaseBarrierManager has been configured on the
// database service.
type BarrierManagerNotConfiguredError struct{}

// Error returns a human-readable description.
func (e *BarrierManagerNotConfiguredError) Error() string {
	return "service: database barrier manager not configured"
}

// SystemBarrierInitRefusedError is returned by BarrierService.
// BarrierInitialize and BarrierService.BarrierInitializeShamir when that
// BarrierService was built with a ceremony (NewBarrierServiceWithCeremony)
// -- qrdbd's own system barrier shape, always built this way (go-qrdb#548,
// go-qrdb#560 review item 8): `qrdb init` is the only system bootstrap
// now, bringing the system barrier up itself as part of the ceremony, in
// the sealed window, before anything is unsealed -- a standalone `barrier
// init` or `barrier init-shamir` against it would run outside that window
// with no ceremony and no admin-credential issuance, for either path
// equally. A BarrierService built without a ceremony (plain
// NewBarrierService) has no such model to refuse into -- the embedded
// SDK's library-level barrier, for one -- and delegates to the real
// barrier unchanged, on both paths. Tenant and database barriers are also
// unaffected -- a different service (tenant.TenantService) a tenant admin
// still initializes with the separate `tenant barrier-init` command,
// never `barrier init` itself, which has only ever been the system
// barrier.
type SystemBarrierInitRefusedError struct{}

// Error implements error.
func (e *SystemBarrierInitRefusedError) Error() string {
	return `service: the system barrier is brought up by "qrdb init", not "barrier init"; ` +
		`re-run "qrdb init" to bootstrap a fresh node`
}

// SealDisabledError is returned by every barrier verb that would change the
// barrier of a node whose seal subsystem is disabled (seal.enabled: false).
// Such a node's barrier protection is "none": its data is stored in plaintext
// and nothing reads it through a barrier, so there is no key to initialize,
// unseal, seal, re-wrap or split, and no holder to enrol. Sealing it would
// report a sealed node while its data stays readable. Op names the refused
// verb. Encryption is not added in place: a node provisioned with
// seal.enabled: true is (docs/barrier-seal/user.md).
type SealDisabledError struct {
	Op string
}

// Error implements error.
func (e *SealDisabledError) Error() string {
	return "service: " + e.Op + ": the seal subsystem is disabled on this node (barrier protection none)"
}

// NoTenantCredentialStoreError is the refusal of a credential operation for
// a tenant that has no dedicated barrier (a prefix tenant, sharing the
// node's barrier): a tenant credential store is kept only under a tenant's
// own barrier. It is a state of the tenant, not a missing node capability,
// so it classifies FailedPrecondition (REST 409), not Unimplemented
// (go-qrdb#2081). It matches credentials.ErrNoTenantBarrier and
// ErrNotStored.
type NoTenantCredentialStoreError struct {
	TenantID string
}

// Error implements error.
func (e *NoTenantCredentialStoreError) Error() string {
	return "service: credentials: tenant " + strconv.Quote(e.TenantID) + " has no dedicated barrier to keep a credential store under"
}

// Unwrap returns credentials.ErrNoTenantBarrier.
func (e *NoTenantCredentialStoreError) Unwrap() error {
	return credentials.ErrNoTenantBarrier
}

// Is reports the ErrNotStored marker: the operation was refused before
// anything was written. credentials.ErrNoTenantBarrier still matches
// through Unwrap.
func (e *NoTenantCredentialStoreError) Is(target error) bool { return target == ErrNotStored }

// InvalidRaftTopologyError is returned when a raft-backed database's
// requested Raft cluster-mode topology is internally incoherent (e.g.
// Backend == BackendRaft paired with ClusterMode == RaftNone). See
// DatabaseService.validateRaftTopology.
type InvalidRaftTopologyError struct {
	Database string
	Mode     string
	Reason   string
}

// Error returns a human-readable description.
func (e *InvalidRaftTopologyError) Error() string {
	return "service: database " + e.Database + ": invalid raft topology " + e.Mode + ": " + e.Reason
}

// RaftDistributedUnavailableError is returned when a raft-backed database
// requests the "distributed" Raft cluster mode but this node has no
// placement subsystem configured (WithPlacementStore + WithPlacementScheduler)
// to compute and materialize multi-node replica placement. The request fails
// closed rather than silently collapsing to a single local replica; retry
// against a node in a clustered deployment with the placement subsystem
// wired, or request cluster mode "local" instead.
type RaftDistributedUnavailableError struct {
	Database string
}

// Error returns a human-readable description.
func (e *RaftDistributedUnavailableError) Error() string {
	return "service: database " + e.Database + ": distributed raft topology requires the placement subsystem " +
		"(placement store + scheduler) to be configured on this node"
}

// ReplicaFloorError is returned by ScaleForTenant when the requested target
// replication factor is less than 1. Scaling to zero voting replicas is not a
// valid operation -- use DropForTenant to remove the database entirely.
type ReplicaFloorError struct {
	Database  string
	Requested int
}

// Error returns a human-readable description.
func (e *ReplicaFloorError) Error() string {
	return "service: database " + e.Database + ": target replication factor " + strconv.Itoa(e.Requested) +
		" is below the minimum of 1; use DropForTenant to remove a database"
}

// NotDedicatedRaftDatabaseError is returned by ScaleForTenant when the named
// database has no entry in the replicated placement table: it predates the
// placement subsystem, or it was created with Raft cluster mode "local"
// (single, non-distributed replica) rather than "distributed". Only a
// dedicated-raft database created with RaftDistributed (and a placement
// subsystem wired) can have its replication factor scaled.
type NotDedicatedRaftDatabaseError struct {
	Database string
}

// Error returns a human-readable description.
func (e *NotDedicatedRaftDatabaseError) Error() string {
	return "service: database " + e.Database + ": not a distributed dedicated-raft database (no placement entry); " +
		"scaling requires raft cluster mode \"distributed\""
}

// ShardLeaderTimeoutError is returned by ScaleForTenant's scaleUp/scaleDown
// when the dedicated shard does not report a known Raft leader within the
// bounded wait applied before issuing a membership change. AddFollowerNode
// and RemoveFollowerNode are hard-rejected by go-quicraft until the shard's
// leader is known (this is common at RF=1, where the sole replica has not
// necessarily campaigned and won its own single-voter election yet) --
// waitForShardLeaderKnown polls for that election to complete instead of
// racing it, and returns this typed error if it never stabilizes in time so
// the caller fails closed rather than proceeding to a membership-change call
// that is certain to be rejected.
type ShardLeaderTimeoutError struct {
	ShardID uint64
	Timeout time.Duration
}

// Error returns a human-readable description.
func (e *ShardLeaderTimeoutError) Error() string {
	return "service: shard " + strconv.FormatUint(e.ShardID, 10) +
		": no raft leader known after " + e.Timeout.String()
}

// LeaderTransferTimeoutError is returned when a requested leadership
// transfer does not complete within its bound: by
// AdminService.TransferLeadership when ToReplicaID has not become the
// leader (it may be down, or not caught up), and by
// transferLeadershipAwayFromRemoved when a replica about to be removed is
// still the shard's leader (see that function's doc comment for the race
// this avoids). Nothing else was changed; the transfer may be retried.
type LeaderTransferTimeoutError struct {
	ShardID       uint64
	FromReplicaID uint64
	// ToReplicaID is the replica the transfer named, or 0 when the
	// transfer only had to move leadership away from FromReplicaID.
	ToReplicaID uint64
	Timeout     time.Duration
}

// Error returns a human-readable description.
func (e *LeaderTransferTimeoutError) Error() string {
	to := ""
	if e.ToReplicaID != 0 {
		to = " to replica " + strconv.FormatUint(e.ToReplicaID, 10)
	}
	return "service: shard " + strconv.FormatUint(e.ShardID, 10) +
		": leadership transfer away from replica " + strconv.FormatUint(e.FromReplicaID, 10) + to +
		" did not complete after " + e.Timeout.String()
}

// UnknownShardError is returned by AdminService.TransferLeadership when
// ShardID is not loaded on this host.
type UnknownShardError struct {
	ShardID uint64
}

// Error returns a human-readable description.
func (e *UnknownShardError) Error() string {
	return "service: shard " + strconv.FormatUint(e.ShardID, 10) + " is not loaded on this host"
}

// UnknownReplicaError is returned by AdminService.TransferLeadership when
// ReplicaID is 0 or a replica the shard has never had.
type UnknownReplicaError struct {
	ShardID   uint64
	ReplicaID uint64
}

// Error returns a human-readable description.
func (e *UnknownReplicaError) Error() string {
	return "service: shard " + strconv.FormatUint(e.ShardID, 10) +
		" has no replica " + strconv.FormatUint(e.ReplicaID, 10)
}

// LeaderTransferTargetError is returned by AdminService.TransferLeadership
// when the named replica is known to the shard but cannot lead it: it is a
// non-voting observer, a witness, or was removed. Reason says which.
type LeaderTransferTargetError struct {
	ShardID   uint64
	ReplicaID uint64
	Reason    string
}

// Error returns a human-readable description.
func (e *LeaderTransferTargetError) Error() string {
	return "service: shard " + strconv.FormatUint(e.ShardID, 10) +
		": replica " + strconv.FormatUint(e.ReplicaID, 10) + " cannot take leadership: " + e.Reason
}

// DatabaseCreateTimeoutError is returned when a database create does not
// finish within the service's create deadline (DefaultDatabaseCreateTimeout).
// A step that waits on consensus -- a proposal or a linearizable read while
// the shard has no leader -- would otherwise block for as long as the caller
// is willing to wait. Every step the create had completed is rolled back
// before this is returned, so the create is retryable. A caller whose own
// context ended first gets that context's error, not this one. Err is the
// error of the step the deadline cut short.
type DatabaseCreateTimeoutError struct {
	Name    string
	Timeout time.Duration
	Err     error
}

// Error returns a human-readable description.
func (e *DatabaseCreateTimeoutError) Error() string {
	return "service: create database " + strconv.Quote(e.Name) +
		": not finished within " + e.Timeout.String() + ": " + e.Err.Error()
}

// Unwrap returns the error of the step the deadline cut short.
func (e *DatabaseCreateTimeoutError) Unwrap() error { return e.Err }

// CompactScopeRequiredError is returned when Compact reaches a raw MVCC
// service rather than a database's namespaced view. There is no store-global
// compaction: one store serves many tenants, and compacting it whole would
// discard every tenant's history. Compaction is a database's own, reached
// through the database's view (service.Registry), which supplies the prefix.
type CompactScopeRequiredError struct{}

// Error returns a human-readable description.
func (e *CompactScopeRequiredError) Error() string {
	return "service: compaction requires a database scope; there is no store-wide compaction"
}

// CompactPrefixInvalidError is returned when a prefix compaction names a
// prefix that is not exactly one database's keyspace: neither a
// "<tenant>/<database>/" namespace (tenantid.NamespaceOf) nor the empty prefix
// of a store that is one database's own. Such a prefix could span several
// databases or part of one.
type CompactPrefixInvalidError struct {
	Prefix string
}

// Error returns a human-readable description.
func (e *CompactPrefixInvalidError) Error() string {
	return "service: compaction prefix " + strconv.Quote(e.Prefix) + " is not one database's keyspace"
}

// PrefixMoveInvalidError is returned when a MovePrefix request is not a
// well-formed prefix move: an empty or overlapping prefix, an expected key
// count below 1, or an extra op that is not a put or a single-key delete.
type PrefixMoveInvalidError struct {
	Src, Dst string
	Reason   string
}

// Error returns a human-readable description.
func (e *PrefixMoveInvalidError) Error() string {
	return "service: prefix move " + strconv.Quote(e.Src) + " -> " + strconv.Quote(e.Dst) + " refused: " + e.Reason
}

// Is reports ErrNotStored: the move was refused before anything was
// proposed.
func (e *PrefixMoveInvalidError) Is(target error) bool { return target == ErrNotStored }

// PrefixMoveUnsupportedError is returned by a wrapper whose inner servicer
// cannot move a prefix server side; it never falls back to per-key writes.
type PrefixMoveUnsupportedError struct{}

// Error returns a human-readable description.
func (e *PrefixMoveUnsupportedError) Error() string {
	return "service: this store does not support a server-side prefix move"
}

// Is reports ErrNotStored: the move was refused before anything was
// proposed.
func (e *PrefixMoveUnsupportedError) Is(target error) bool { return target == ErrNotStored }

// CompactRevisionInvalidError is returned when Compact names a revision below
// 1.
type CompactRevisionInvalidError struct {
	Revision int64
}

// Error returns a human-readable description.
func (e *CompactRevisionInvalidError) Error() string {
	return "service: compaction revision " + strconv.FormatInt(e.Revision, 10) + " is invalid (must be at least 1)"
}

// CompactRevisionFutureError is returned when Compact names a revision above
// the store's current revision.
type CompactRevisionFutureError struct {
	Requested int64
	Current   int64
}

// Error returns a human-readable description.
func (e *CompactRevisionFutureError) Error() string {
	return "service: compaction revision " + strconv.FormatInt(e.Requested, 10) +
		" is a future revision (current: " + strconv.FormatInt(e.Current, 10) + ")"
}

// compactRefusalErrors maps each compaction refusal the state machine encodes
// to its typed error. A map rather than a switch, as refusalErrors.
var compactRefusalErrors = map[protocol.CompactRefusalReason]func(requested, bound int64) error{
	protocol.CompactRefusalInvalid: func(requested, _ int64) error {
		return &CompactRevisionInvalidError{Revision: requested}
	},
	protocol.CompactRefusalFuture: func(requested, bound int64) error {
		return &CompactRevisionFutureError{Requested: requested, Current: bound}
	},
	protocol.CompactRefusalCompacted: func(requested, bound int64) error {
		return &RevisionCompactedError{Requested: requested, Compacted: bound}
	},
}

// ---------------------------------------------------------------------------
// Codec errors
// ---------------------------------------------------------------------------

// InvalidKeyError is returned, before anything is proposed, for a transaction
// compare or a transaction or batch operation that names an empty key. The
// state machines refuse the same request at apply; this answers it without a
// round through consensus. Callers see it wrapped in EncodeRequestError, which
// every transport reports as an invalid argument.
type InvalidKeyError struct {
	// Field is what named the key: "compare" or "op".
	Field string
	// Index is the compare's position, when Field is "compare".
	Index int
}

// Error returns a human-readable description of the refused key.
func (e *InvalidKeyError) Error() string {
	if e.Field == "compare" {
		return "service: compare " + strconv.Itoa(e.Index) + " names an empty key"
	}
	return "service: " + e.Field + " names an empty key"
}

// ClientCertRequiredError is returned when an operation that authenticates
// the caller by its verified mTLS client certificate - a share claim, or a
// ceremony step bound to the caller's identity - arrives without one. It is
// the single such error on every transport, and it classifies as
// Unauthenticated, so a claim without a certificate answers REST 401, gRPC,
// Unix, QUIC and MCP Unauthenticated, and the same typed error in process.
// The operation fails closed: nothing is released to a caller it cannot
// identify.
type ClientCertRequiredError struct{}

// Error returns a human-readable description.
func (e *ClientCertRequiredError) Error() string {
	return "service: a verified client certificate is required"
}

// ---------------------------------------------------------------------------
// Chunked import session errors
// ---------------------------------------------------------------------------

// ImportSessionNotFoundError is returned when ImportAppend, ImportCommit, or
// ImportAbort names a session ID with no metadata record -- never created,
// already committed or aborted (which releases the record), or expired
// (the session's lease ran out and cascaded its deletion).
type ImportSessionNotFoundError struct {
	SessionID string
}

// Error returns a human-readable description.
func (e *ImportSessionNotFoundError) Error() string {
	return "service: import session " + strconv.Quote(e.SessionID) + " not found"
}

// ImportSessionOwnerError is returned when ImportAppend, ImportCommit, or
// ImportAbort is called by a (tenant, identity) other than the one
// ImportBegin recorded for the session. A session ID grants no authority of
// its own; it is checked against the caller's authenticated identity every
// time, never trusted merely for being hard to guess.
type ImportSessionOwnerError struct {
	SessionID string
}

// Error returns a human-readable description.
func (e *ImportSessionOwnerError) Error() string {
	return "service: import session " + strconv.Quote(e.SessionID) + " belongs to a different caller"
}

// ImportSequenceError is returned when ImportAppend's seq is neither the
// next expected sequence nor an identical replay of the last one: a gap, a
// regression, or a replay whose bytes do not match what was already staged.
type ImportSequenceError struct {
	SessionID string
	Got       uint64
	Want      uint64
}

// Error returns a human-readable description.
func (e *ImportSequenceError) Error() string {
	return "service: import session " + strconv.Quote(e.SessionID) + " got sequence " +
		strconv.FormatUint(e.Got, 10) + ", want " + strconv.FormatUint(e.Want, 10) +
		" or an identical replay of it"
}

// ImportQuotaExceededError is returned when ImportAppend would push a
// session's staged bytes or chunk count over its configured quota, or when
// ImportBegin would push a tenant's concurrent session count over its own.
type ImportQuotaExceededError struct {
	// Kind names which quota was exceeded: "bytes", "chunks", or "sessions".
	Kind  string
	Limit int64
}

// Error returns a human-readable description.
func (e *ImportQuotaExceededError) Error() string {
	return "service: import session " + e.Kind + " quota of " + strconv.FormatInt(e.Limit, 10) + " exceeded"
}

// IndexLimitError is returned by CreateIndex when the shard already holds
// index.max_indexes secondary indexes and the create names none of them.
type IndexLimitError struct {
	Max int
}

// Error returns a human-readable description.
func (e *IndexLimitError) Error() string {
	return "service: index limit reached: max_indexes " + strconv.Itoa(e.Max)
}

// MetricLimitError is returned by a time-series write that would create a
// metric when the shard already holds timeseries.max_metrics metric names.
// A write to a metric that already exists is never refused by it.
type MetricLimitError struct {
	Max int
}

// Error returns a human-readable description.
func (e *MetricLimitError) Error() string {
	return "service: metric limit reached: max_metrics " + strconv.Itoa(e.Max)
}

// ImportSessionCorruptError is returned when a session's metadata record, or
// one of its staged chunks, cannot be read back the way it was written: a
// metadata record that does not decode, or a chunk sequence the metadata
// says was appended but storage does not hold. This should never happen
// through the ImportBegin/ImportAppend API -- it indicates the hidden
// records were altered outside it -- so it is reported rather than silently
// worked around.
type ImportSessionCorruptError struct {
	SessionID string
	Reason    string
}

// Error returns a human-readable description.
func (e *ImportSessionCorruptError) Error() string {
	return "service: import session " + strconv.Quote(e.SessionID) + " is corrupt: " + e.Reason
}

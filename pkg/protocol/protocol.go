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

// Package protocol defines the extended wire protocol for MVCC, transaction,
// lease, watch, batch, index, and time-series operations in QRDB.
//
// The base KV protocol (OpPut=1, OpGet=2, OpDelete=3) is defined in
// go-quicraft's pkg/sm/kv package. This package extends it with
// higher-numbered op codes for MVCC-aware operations that are specific
// to the distributed transactional KV layer.
//
// Wire format:
//
//	[op:1][payload...]
//
// Each op code defines its own payload layout. All multi-byte integers
// are encoded in little-endian byte order for consistency with the base
// protocol.
package protocol

import (
	"encoding/binary"
	"math"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
)

// ---------------------------------------------------------------------------
// Op codes (base: 1-3 in go-quicraft/pkg/sm/kv)
// ---------------------------------------------------------------------------

// FSM base KV operations (go-quicraft sm/kv).
const (
	// OpFSMPut is the base KV put operation (go-quicraft sm/kv).
	OpFSMPut byte = 0x01

	// OpFSMDelete is the base KV delete operation (go-quicraft sm/kv).
	OpFSMDelete byte = 0x02

	// OpFSMBatch is the base KV batch operation (go-quicraft sm/kv).
	OpFSMBatch byte = 0x03
)

const (
	// MVCC operations (10-19).

	// OpMVCCPut stores a key-value pair with MVCC revision tracking.
	// Payload: [keyLen:2 LE][key][leaseID:8 LE][value].
	OpMVCCPut byte = 10

	// OpMVCCPutIfAbsent stores a key-value pair with MVCC revision tracking
	// only when the key is absent.
	//
	// It carries a distinct opcode rather than a flag on OpMVCCPut so an older
	// replica rejects it as unknown instead of applying it as an unconditional
	// put — which would silently discard the condition and let a single-use
	// credential be issued twice.
	//
	// The condition is evaluated inside the state machine, against replicated
	// state at this log position, so every replica decides identically.
	OpMVCCPutIfAbsent byte = 65

	// OpMVCCDelete removes a key with MVCC revision tracking.
	// Payload: [keyLen:2 LE][key].
	OpMVCCDelete byte = 11

	// OpMVCCRange queries a range of keys in the MVCC store.
	// Payload: [startLen:2 LE][start][endLen:2 LE][end][revision:8 LE][limit:8 LE][flags:1].
	OpMVCCRange byte = 12

	// Opcode 13 was OpMVCCCompact, a compaction of the WHOLE store. It is
	// retired, not reused: one store serves many tenants, and a compaction
	// with no prefix discarded every tenant's history. A replica refuses it
	// as an unknown opcode.

	// OpMVCCCompactPrefix compacts the history of the keys beginning with a
	// prefix -- one database's namespace -- up to the specified revision.
	// Payload: [revision:8 LE][prefixLen:2 LE][prefix]. Emitted only once
	// the cluster feature gate enables featuregate.PrefixCompaction.
	OpMVCCCompactPrefix byte = 14

	// OpMVCCCompactNode compacts the history of the node keyspace -- every
	// key outside all "<tenant>/<db>/" namespaces -- up to the specified
	// revision; no key with a database namespace is touched. A platform
	// act. Payload: [revision:8 LE]. Emitted only once the cluster feature
	// gate enables featuregate.NodeCompaction.
	OpMVCCCompactNode byte = 15

	// OpCompactionState writes a scope's scheduled-compaction state -- its
	// policy, or a revision sample -- as a reserved record in the state
	// machine's own keyspace (pkg/compaction). Payload:
	// [kind:1][scopeLen:2 LE][scope][body]; see EncodeCompactionState.
	// Emitted only once the cluster feature gate enables
	// featuregate.PrefixCompaction.
	OpCompactionState byte = 16

	// Transaction operations (20-29).

	// OpTransaction executes an atomic compare-and-swap transaction.
	// Payload: [compareCount:2 LE][compares...][successCount:2 LE][successOps...][failureCount:2 LE][failureOps...].
	OpTransaction byte = 20

	// Batch operations (30-39).

	// OpBatch executes multiple operations atomically.
	// Payload: [opCount:2 LE][ops...].
	OpBatch byte = 30

	// Lease operations (40-49).

	// OpLeaseGrant creates a new lease.
	// Payload: [ttl:8 LE].
	OpLeaseGrant byte = 40

	// OpLeaseRevoke expires a lease and deletes attached keys.
	// Payload: [leaseID:8 LE].
	OpLeaseRevoke byte = 41

	// OpLeaseKeepAlive resets a lease's TTL.
	// Payload: [leaseID:8 LE].
	OpLeaseKeepAlive byte = 42

	// OpLeaseCheckpoint records the remaining TTL of a batch of leases, so a
	// replica that becomes leader or restarts counts each one's deadline from
	// what remained at the checkpoint rather than from a full TTL. A remaining
	// TTL of zero clears a lease's checkpoint. The token is opaque: the leader
	// that proposed the batch matches it against its own, and every other
	// replica ignores it. The index is the applied Raft index the leader
	// sampled the batch at; a lease renewed through the log after it rejects
	// its entry. Proposed only once every replica advertises
	// featuregate.LeaseCheckpoint.
	// Payload: [token:8 LE][index:8 LE][count:4 LE][(leaseID:8 LE, remainingTTL:8 LE)...].
	OpLeaseCheckpoint byte = 43

	// Index operations (50-59).

	// OpIndexCreate creates a new secondary index.
	// Payload: [nameLen:2 LE][name][fieldLen:2 LE][field][flags:1].
	OpIndexCreate byte = 50

	// OpIndexDrop removes a secondary index.
	// Payload: [nameLen:2 LE][name].
	OpIndexDrop byte = 51

	// Time-series operations (60-69).

	// OpTSWrite stores a single time-series data point.
	// Payload: [metricLen:2 LE][metric][timestamp:8 LE][value:8 LE float64][tagCount:2 LE][tags...].
	OpTSWrite byte = 60

	// OpTSWriteBatch stores multiple time-series data points.
	// Payload: [pointCount:2 LE][points...].
	OpTSWriteBatch byte = 61

	// OpTSWritePoint stores a single validated time-series data point.
	// Payload: [metricLen:2 LE][metric][timestamp:8 LE][value:8 LE float64][tagCount:2 LE][tags...].
	OpTSWritePoint byte = 62

	// OpTSDeleteSeries deletes time-series data matching the criteria.
	// Payload: [metricLen:2 LE][metric][startNs:8 LE][endNs:8 LE][tagCount:2 LE][tags...].
	OpTSDeleteSeries byte = 63

	// OpTSSetRetention sets the retention policy for a metric.
	// Payload: [metricLen:2 LE][metric][durationNs:8 LE][resolutionNs:8 LE][aggregation:1].
	OpTSSetRetention byte = 64

	// OpCompareAndDelete removes a key only when its stored value still
	// equals an expected value, evaluated inside the state machine.
	//
	// It is the release half of OpPutIfAbsent / kv.OpPutIfAbsent. A guarded
	// create paired with an unguarded delete is half a primitive: the delete
	// can un-decide what the create decided. Concretely, two releases of one
	// key both read holder A, the first deletes, a third party legitimately
	// takes the now-absent key, and the second delete removes THEIR value
	// (go-qrdb#41). Only an in-state-machine comparison closes that, for the
	// same reason the conditional put's guard must run there: every replica
	// must decide identically from the same log position.
	OpCompareAndDelete byte = 66

	// OpCompareAndSwap replaces a key's value only when its stored value still
	// equals an expected value, evaluated inside the state machine.
	//
	// It completes the guarded set that OpMVCCPutIfAbsent and
	// OpCompareAndDelete began. A guarded create and a guarded delete with no
	// guarded EDIT between them is two thirds of a primitive: the create and
	// the release are decided against replicated state, and the transition in
	// the middle is decided nowhere.
	//
	// Composing one from the existing pair does not work. CompareAndDelete
	// followed by PutIfAbsent leaves the key briefly ABSENT — readers see "not
	// found" for a live record — and it reopens exactly the delete-then-recreate
	// window that lets a stalled contender take the key as a fresh create
	// (go-qrdb#56).
	OpCompareAndSwap byte = 67

	// OpImportStage writes a chunked import session's metadata or one staged
	// chunk directly into the state machine's reserved keyspace -- never an
	// MVCC key, never client data -- bound to the session's lease exactly as
	// the lease table binds any other key, so revoking or expiring that lease
	// deletes it. Unlike OpMVCCPut (which every reserved-key client write
	// used before go-qrdb#576's security review), this bypasses the MVCC
	// store/KV engine's own keyspace entirely: a client Get/Range/Put of the
	// same literal key reaches a structurally different physical location
	// (pkg/mvcc's EncodeMetaKey/EncodeDataKey never produce the literal key),
	// so the staged record is unreachable from the client data plane on every
	// backend, exactly like the lease table itself.
	//
	// Payload: [kind:1][sessionIdLen:2 LE][sessionId][leaseId:8 LE][body];
	// see protocol.EncodeImportStage. Gated behind
	// featuregate.ImportStaging: a replica that does not understand this
	// opcode must never be sent it.
	OpImportStage byte = 69

	// OpTSApplyRetention deterministically deletes points for a metric
	// older than a cutoff the proposing leader computed from its own
	// clock, applying the metric's retention policy identically on every
	// replica -- a replica never consults its own clock. Added after the
	// time-series range (60-69) filled; see OpMVCCPutIfAbsent (65) and
	// OpImportStage (69) above for the same pattern. Payload:
	// [metricLen:2 LE][metric][cutoffNs:8 LE]. Gated behind
	// featuregate.TimeSeriesRetention: a replica that does not understand
	// this opcode must never be sent it.
	OpTSApplyRetention byte = 80

	// OpDeleteRange deletes keys in [start, end), or from start through the end
	// of the keyspace when end is empty. Gated behind featuregate.RangeDelete.
	OpDeleteRange byte = 81

	// OpMVCCMovePrefix moves every live key under a source prefix to the same
	// suffix under a destination prefix and applies a few extra puts and
	// single-key deletes, all at ONE revision: the sqlite-vfs staged-commit
	// publish (Q2 A of docs/decisions/sqlite-vfs-build.md, ruling 1115). The
	// source keys are resolved at apply, as OpDeleteRange's are, and the
	// whole move writes nothing when their live count differs from the
	// expected count. The compares are the publisher's read set, evaluated
	// at apply before the source is read: the first that does not hold
	// answers a guard refusal (EncodeGuardRefusal) naming its key and the
	// move writes nothing. Payload: [srcLen:2 LE][src][dstLen:2 LE][dst]
	// [expected:8 LE][opCount:4 LE]([opLen:4 LE][op])*
	// [cmpCount:4 LE]([cmpLen:4 LE][cmp])*, the ops encoded with EncodeOp as
	// for OpBatch and the compares with EncodeCompare as for OpTransaction.
	// MVCC engine only; gated behind
	// featuregate.PrefixMove: a replica that does not understand this opcode
	// must never be sent it. (82 is OpVerifiableLog, in vlog.go.)
	OpMVCCMovePrefix byte = 83

	// OpSwapErasingHistory is OpCompareAndSwap that also removes every
	// earlier revision of the key, with those revisions' change-log entries,
	// in the same apply batch: the destruction of a tenant's named key
	// (docs/tenant-dek/architecture.md). The payload is OpCompareAndSwap's.
	// It takes one exact key, the record of a named key; every replica
	// refuses any other key at apply. A state machine that keeps no revisions
	// applies it as the plain swap. Gated behind featuregate.KeyHistoryErase:
	// a replica that does not understand this opcode must never be sent it.
	OpSwapErasingHistory byte = 84
)

// Range flags (bit mask for OpMVCCRange).
const (
	// RangeFlagCountOnly returns only the count without values.
	RangeFlagCountOnly byte = 1 << 0

	// RangeFlagKeysOnly returns keys without their values.
	RangeFlagKeysOnly byte = 1 << 1
)

// Index flags (bit mask for OpIndexCreate).
const (
	// IndexFlagUnique enforces unique index values.
	IndexFlagUnique byte = 1 << 0

	// IndexFlagSparse skips indexing absent fields.
	IndexFlagSparse byte = 1 << 1

	// IndexFlagNumeric encodes field values as order-preserving numeric terms
	// (index.EncodeNumericValue): integers and floats of any magnitude and
	// sign, so that byte ordering matches numeric ordering. Range scans like
	// [1, 222) will not incorrectly include 1234.
	IndexFlagNumeric byte = 1 << 2

	// IndexFlagCaseInsensitive folds string field values before they are
	// indexed and before they are looked up, so "Alpha" and "alpha" are the
	// same term.
	//
	// The polarity is deliberate: the bit marks the POSITIVE claim, so an
	// absent bit — including in every command written before this flag
	// existed — decodes to CaseSensitive: true, which is the behaviour those
	// commands were created under. Encoding the flag the other way round
	// would silently reinterpret every replayed log entry as case-insensitive
	// (go-qrdb#34).
	IndexFlagCaseInsensitive byte = 1 << 3

	// IndexFlagCatalog marks a create proposed under the index-catalog
	// cluster feature (featuregate.IndexCatalog): the apply path records the
	// definition in the index catalog only for such a create. The catalog
	// record is replicated state (it is in replica hashes and snapshots), so
	// a replica that predates the catalog -- which writes none -- would
	// diverge from one that wrote it; the proposer sets the flag only once
	// every member of the group supports the feature.
	IndexFlagCatalog byte = 1 << 4
)

// headerSize is 1 byte for the op code.
const headerSize = 1

// FrameSize is the width, in bytes, of every length and count prefix in the
// transaction and batch encodings (EncodeOp, EncodeCompare, EncodeTransaction,
// EncodeBatch and their decoders).
//
// It is 4 rather than 2 because these are the encodings the SQL layer writes
// rows through: a 2-byte prefix caps a single value at 65535 bytes and a
// single transaction at 65535 operations, which makes an ordinary BLOB column
// or a moderately sized batch insert unrepresentable. A 4-byte prefix removes
// both ceilings, leaving go-quicraft's proto.MaxEntrySize (8 MiB per Raft log
// entry) as the only real limit — an operational bound the service layer
// already accounts for.
//
// It is exported because callers that size or chunk proposals must account for
// this framing exactly; deriving it from here keeps their arithmetic correct if
// the width ever changes again, rather than silently under-counting.
//
// Note that these encodings appear in the Raft log, so this width is not a
// free parameter: changing it makes previously written log entries
// undecodable. That is acceptable while qrdb is pre-release and no
// compatibility is promised.
const FrameSize = 4

// frameSize is the unexported spelling used throughout this package.
const frameSize = FrameSize

// ---------------------------------------------------------------------------
// MVCC encoders
// ---------------------------------------------------------------------------

// EncodeMVCCPut creates a binary MVCC Put command.
// Format: [op:1][keyLen:2 LE][key][leaseID:8 LE][value].
func EncodeMVCCPut(key, value []byte, leaseID int64) ([]byte, error) {
	if err := checkUint16Len(len(key), "key"); err != nil {
		return nil, err
	}
	// The VALUE is the unframed remainder of the payload, so nothing bounds it
	// and the sum can wrap where int is 32 bits. Checked accumulation before
	// make (go-qrdb#52).
	size, err := addSizes(headerSize, 2, len(key), 8, len(value))
	if err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	buf[0] = OpMVCCPut
	if err := putUint16Len(buf[1:3], len(key), "key"); err != nil {
		return nil, err
	}
	copy(buf[3:], key)
	binary.LittleEndian.PutUint64(buf[3+len(key):], uint64(leaseID))
	copy(buf[3+len(key)+8:], value)
	return buf, nil
}

// EncodeMVCCPutIfAbsent creates a binary MVCC conditional-put command.
// Format: [op:1][keyLen:2 LE][key][leaseID:8 LE][value] — identical to
// EncodeMVCCPut apart from the opcode, so the decoder needs no new path.
func EncodeMVCCPutIfAbsent(key, value []byte, leaseID int64) ([]byte, error) {
	if err := checkUint16Len(len(key), "key"); err != nil {
		return nil, err
	}
	// Unframed value, as EncodeMVCCPut.
	size, err := addSizes(headerSize, 2, len(key), 8, len(value))
	if err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	buf[0] = OpMVCCPutIfAbsent
	if err := putUint16Len(buf[1:3], len(key), "key"); err != nil {
		return nil, err
	}
	copy(buf[3:], key)
	binary.LittleEndian.PutUint64(buf[3+len(key):], uint64(leaseID))
	copy(buf[3+len(key)+8:], value)
	return buf, nil
}

// Result values reported by OpCompareAndDelete, mirroring kv.ResultStored /
// kv.ResultNotStored so the guarded create and the guarded release read the
// same way at a call site.
const (
	// ResultDeleted means this call removed the key.
	ResultDeleted uint64 = 1

	// ResultNotDeleted means the key was absent or held a different value.
	// The store is unchanged and this is a normal outcome, not an error.
	ResultNotDeleted uint64 = 0
)

// EncodeCompareAndDelete creates a binary conditional-delete command.
// Format: [op:1][keyLen:2 LE][key][expected] — the remainder after the key is
// the expected value, so an empty expected value is representable and is
// distinct from "no expectation" (which this opcode does not offer: an
// unconditional delete is OpFSMDelete).
//
// The key length is VALIDATED rather than cast. A narrow cast is not a
// truncation the caller notices: a 65,537-byte key writes a length of 1, the
// decoder reads a one-byte key, and the remaining bytes fold into the
// expected value — so the state machine compares and deletes a DIFFERENT,
// shorter key than the caller named. The expected value needs no equivalent
// check: it is the payload remainder and has no length field of its own.
func EncodeCompareAndDelete(key, expected []byte) ([]byte, error) {
	if err := checkUint16Len(len(key), "key"); err != nil {
		return nil, err
	}
	// `expected` is the unframed remainder, as the value is elsewhere.
	size, err := addSizes(headerSize, 2, len(key), len(expected))
	if err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	buf[0] = OpCompareAndDelete
	if err := putUint16Len(buf[1:3], len(key), "key"); err != nil {
		return nil, err
	}
	copy(buf[3:], key)
	copy(buf[3+len(key):], expected)
	return buf, nil
}

// Result values reported by OpCompareAndSwap, mirroring the Deleted pair above
// so the three guarded operations read the same way at a call site.
const (
	// ResultSwapped means this call replaced the key's value.
	ResultSwapped uint64 = 1

	// ResultNotSwapped means the key was absent or held a different value.
	// The store is unchanged and this is a normal outcome, not an error.
	ResultNotSwapped uint64 = 0
)

// EncodeCompareAndSwap creates a binary conditional-replace command.
// Format: [op:1][keyLen:2 LE][key][expectedLen:4 LE][expected][next].
//
// Two length fields rather than one, because this command carries THREE
// variable-length values and only the last can be the unframed remainder.
// EncodeCompareAndDelete gets away with one because `expected` is its tail.
//
// The expected value is framed in FOUR bytes, not two. A two-byte field would
// cap the value a caller may guard on at 65,535 bytes while the value they can
// STORE is bounded only by the Raft entry size — so a caller could write a
// record and then be unable to express a compare against it, which is the
// same class of defect as go-qrdb#52 arriving through the front door. The key
// keeps its two-byte field to match every other command's key framing.
//
// `next` is the unframed remainder, so an empty replacement value is
// representable and is distinct from a delete (which is OpCompareAndDelete).
func EncodeCompareAndSwap(key, expected, next []byte) ([]byte, error) {
	if err := checkUint16Len(len(key), "key"); err != nil {
		return nil, err
	}
	if err := CheckUint32Len(len(expected), "expected value"); err != nil {
		return nil, err
	}
	size, err := addSizes(headerSize, 2, len(key), frameSize, len(expected), len(next))
	if err != nil {
		return nil, err
	}

	buf := make([]byte, size)
	off := 0
	buf[off] = OpCompareAndSwap
	off += headerSize

	if err := putUint16Len(buf[off:], len(key), "key"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], key)
	off += len(key)

	if err := putUint32Len(buf[off:], len(expected), "expected value"); err != nil {
		return nil, err
	}
	off += frameSize
	copy(buf[off:], expected)
	off += len(expected)

	copy(buf[off:], next)
	return buf, nil
}

// EncodeSwapErasingHistory creates an OpSwapErasingHistory command: replace
// key's value with next while it still equals expected, and remove every
// earlier revision of key. An empty key is refused. The payload is
// EncodeCompareAndSwap's, so DecodeCompareAndSwap reads it.
func EncodeSwapErasingHistory(key, expected, next []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, &InvalidCommandError{Reason: "swap erasing history: empty key"}
	}
	buf, err := EncodeCompareAndSwap(key, expected, next)
	if err != nil {
		return nil, err
	}
	buf[0] = OpSwapErasingHistory
	return buf, nil
}

// DecodeCompareAndSwap parses a conditional-replace payload, which is the
// command with its op byte already stripped.
//
// Every length is bounded against the bytes that actually remain before it is
// used as a slice bound, through decodeLen, so a corrupt or hostile frame is
// refused rather than panicking the state machine that decodes it (go-qrdb#52).
func DecodeCompareAndSwap(payload []byte) (key, expected, next []byte, err error) {
	off := 0
	if len(payload) < 2 {
		return nil, nil, nil, &InvalidCommandError{Reason: "compare and swap: payload too short"}
	}
	rawKeyLen := binary.LittleEndian.Uint16(payload[off:])
	off += 2
	keyLen, err := decodeLen(uint32(rawKeyLen), len(payload)-off, "compare and swap: key exceeds payload")
	if err != nil {
		return nil, nil, nil, err
	}
	key = payload[off : off+keyLen]
	off += keyLen

	if off+frameSize > len(payload) {
		return nil, nil, nil, &InvalidCommandError{Reason: "compare and swap: missing expected length"}
	}
	rawExpLen := binary.LittleEndian.Uint32(payload[off:])
	off += frameSize
	expLen, err := decodeLen(rawExpLen, len(payload)-off, "compare and swap: expected value exceeds payload")
	if err != nil {
		return nil, nil, nil, err
	}
	expected = payload[off : off+expLen]
	off += expLen

	return key, expected, payload[off:], nil
}

// DecodeCompareAndDelete parses a conditional-delete payload, which is the
// command with its op byte already stripped.
func DecodeCompareAndDelete(payload []byte) (key, expected []byte, err error) {
	if len(payload) < 2 {
		return nil, nil, &InvalidCommandError{Reason: "compare and delete: payload too short"}
	}
	keyLen := int(binary.LittleEndian.Uint16(payload[0:2]))
	if keyLen+2 > len(payload) {
		return nil, nil, &InvalidCommandError{Reason: "compare and delete: key length exceeds payload"}
	}
	return payload[2 : 2+keyLen], payload[2+keyLen:], nil
}

// EncodeMVCCDelete creates a binary MVCC Delete command.
// Format: [op:1][keyLen:2 LE][key].
func EncodeMVCCDelete(key []byte) ([]byte, error) {
	if err := checkUint16Len(len(key), "key"); err != nil {
		return nil, err
	}
	buf := make([]byte, headerSize+2+len(key))
	buf[0] = OpMVCCDelete
	if err := putUint16Len(buf[1:3], len(key), "key"); err != nil {
		return nil, err
	}
	copy(buf[3:], key)
	return buf, nil
}

// EncodeDeleteRange creates an OpDeleteRange command over [start, end); an
// empty end runs to the end of the keyspace. It is EncodeOp's framing, with
// both bounds held to MaxClientKeyLength.
func EncodeDeleteRange(start, end []byte) ([]byte, error) {
	if err := CheckKeyLen(start); err != nil {
		return nil, err
	}
	if len(end) > 0 {
		if err := CheckKeyLen(end); err != nil {
			return nil, err
		}
	}
	return EncodeOp(OpDeleteRange, start, nil, end, 0)
}

// EncodeMVCCMovePrefix encodes an OpMVCCMovePrefix command: move every live
// key under src to dst + (key without src), expecting exactly expectedKeys
// of them, and apply ops (each EncodeOp-encoded, as for EncodeBatch) at the
// same revision, only when every compare (each EncodeCompare-encoded, as for
// EncodeTransaction) holds at apply. Both prefixes must be non-empty and within
// MaxClientKeyLength, and expectedKeys must be at least 1; a refusal is an
// *InvalidCommandError or a *KeyTooLongError. Gated behind
// featuregate.PrefixMove.
func EncodeMVCCMovePrefix(src, dst []byte, expectedKeys int64, ops, compares [][]byte) ([]byte, error) {
	if len(src) == 0 || len(dst) == 0 {
		return nil, &InvalidCommandError{Reason: "move prefix: empty prefix"}
	}
	if expectedKeys < 1 {
		return nil, &InvalidCommandError{Reason: "move prefix: expected key count below 1"}
	}
	if err := CheckKeyLen(src); err != nil {
		return nil, err
	}
	if err := CheckKeyLen(dst); err != nil {
		return nil, err
	}
	n, err := framedSlicesSize(ops)
	if err != nil {
		return nil, err
	}
	c, err := framedSlicesSize(compares)
	if err != nil {
		return nil, err
	}
	size, err := addSize(headerSize+2+len(src)+2+len(dst)+8, n)
	if err != nil {
		return nil, err
	}
	if size, err = addSize(size, c); err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	buf[0] = OpMVCCMovePrefix
	off := headerSize
	if err := putUint16Len(buf[off:], len(src), "move prefix source"); err != nil {
		return nil, err
	}
	off += 2
	off += copy(buf[off:], src)
	if err := putUint16Len(buf[off:], len(dst), "move prefix destination"); err != nil {
		return nil, err
	}
	off += 2
	off += copy(buf[off:], dst)
	binary.LittleEndian.PutUint64(buf[off:], uint64(expectedKeys)) //nolint:gosec // G115: expectedKeys >= 1, checked above
	off += 8
	w, err := encodeFramedSlices(buf[off:], ops)
	if err != nil {
		return nil, err
	}
	off += w
	if _, err := encodeFramedSlices(buf[off:], compares); err != nil {
		return nil, err
	}
	return buf, nil
}

// EncodeMVCCRange creates a binary MVCC Range command.
// Format: [op:1][startLen:2 LE][start][endLen:2 LE][end][revision:8 LE][limit:8 LE][flags:1].
func EncodeMVCCRange(start, end []byte, revision, limit int64, countOnly, keysOnly bool) ([]byte, error) {
	if err := checkUint16Len(len(start), "range start"); err != nil {
		return nil, err
	}
	if err := checkUint16Len(len(end), "range end"); err != nil {
		return nil, err
	}
	buf := make([]byte, headerSize+2+len(start)+2+len(end)+8+8+1)
	off := 0
	buf[off] = OpMVCCRange
	off++

	if err := putUint16Len(buf[off:], len(start), "range start"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], start)
	off += len(start)

	if err := putUint16Len(buf[off:], len(end), "range end"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], end)
	off += len(end)

	binary.LittleEndian.PutUint64(buf[off:], uint64(revision))
	off += 8
	binary.LittleEndian.PutUint64(buf[off:], uint64(limit))
	off += 8

	var flags byte
	if countOnly {
		flags |= RangeFlagCountOnly
	}
	if keysOnly {
		flags |= RangeFlagKeysOnly
	}
	buf[off] = flags

	return buf, nil
}

// EncodeMVCCCompactPrefix creates a binary MVCC compaction of the keys
// beginning with prefix. Format: [op:1][revision:8 LE][prefixLen:2 LE][prefix].
func EncodeMVCCCompactPrefix(prefix []byte, revision int64) ([]byte, error) {
	if err := checkUint16Len(len(prefix), "compaction prefix"); err != nil {
		return nil, err
	}
	buf := make([]byte, headerSize+8+2+len(prefix))
	buf[0] = OpMVCCCompactPrefix
	binary.LittleEndian.PutUint64(buf[1:9], uint64(revision)) //nolint:gosec // G115: two's-complement round trip, decoded back to int64
	if err := putUint16Len(buf[9:11], len(prefix), "compaction prefix"); err != nil {
		return nil, err
	}
	copy(buf[11:], prefix)
	return buf, nil
}

// ---------------------------------------------------------------------------
// Lease encoders
// ---------------------------------------------------------------------------

// EncodeLeaseGrant creates a binary Lease Grant command.
// Format: [op:1][ttl:8 LE].
func EncodeLeaseGrant(ttl int64) ([]byte, error) {
	buf := make([]byte, headerSize+8)
	buf[0] = OpLeaseGrant
	binary.LittleEndian.PutUint64(buf[1:], uint64(ttl))
	return buf, nil
}

// EncodeLeaseRevoke creates a binary Lease Revoke command.
// Format: [op:1][leaseID:8 LE].
func EncodeLeaseRevoke(leaseID int64) ([]byte, error) {
	buf := make([]byte, headerSize+8)
	buf[0] = OpLeaseRevoke
	binary.LittleEndian.PutUint64(buf[1:], uint64(leaseID))
	return buf, nil
}

// EncodeLeaseKeepAlive creates a binary Lease KeepAlive command.
// Format: [op:1][leaseID:8 LE].
func EncodeLeaseKeepAlive(leaseID int64) ([]byte, error) {
	buf := make([]byte, headerSize+8)
	buf[0] = OpLeaseKeepAlive
	binary.LittleEndian.PutUint64(buf[1:], uint64(leaseID))
	return buf, nil
}

// MaxLeaseCheckpointBatch bounds the leases one OpLeaseCheckpoint command
// carries, which bounds the command at 21 + 16*MaxLeaseCheckpointBatch bytes.
const MaxLeaseCheckpointBatch = 1000

// leaseCheckpointHeader is the size of an OpLeaseCheckpoint payload ahead of
// its entries: the token, the sampled index and the count.
const leaseCheckpointHeader = 20

// leaseCheckpointEntry is the size of one OpLeaseCheckpoint entry.
const leaseCheckpointEntry = 16

// EncodeLeaseCheckpoint creates a binary Lease Checkpoint command carrying the
// leader's round token, the applied Raft index it sampled them at and its
// checkpoints. It refuses an empty batch and one larger than
// MaxLeaseCheckpointBatch.
// Format: [op:1][token:8 LE][index:8 LE][count:4 LE][(leaseID:8 LE, remainingTTL:8 LE)...].
func EncodeLeaseCheckpoint(token, index uint64, cps []lease.Checkpoint) ([]byte, error) {
	if len(cps) == 0 || len(cps) > MaxLeaseCheckpointBatch {
		return nil, &InvalidCommandError{Reason: "lease checkpoint: batch size out of range"}
	}
	buf := make([]byte, headerSize+leaseCheckpointHeader+leaseCheckpointEntry*len(cps))
	buf[0] = OpLeaseCheckpoint
	binary.LittleEndian.PutUint64(buf[1:9], token)
	binary.LittleEndian.PutUint64(buf[9:17], index)
	binary.LittleEndian.PutUint32(buf[17:21], uint32(len(cps))) //nolint:gosec // G115: bounded by MaxLeaseCheckpointBatch above
	off := headerSize + leaseCheckpointHeader
	for _, cp := range cps {
		binary.LittleEndian.PutUint64(buf[off:], uint64(cp.ID))             //nolint:gosec // G115: two's-complement round trip, decoded back to int64
		binary.LittleEndian.PutUint64(buf[off+8:], uint64(cp.RemainingTTL)) //nolint:gosec // G115: two's-complement round trip, decoded back to int64
		off += leaseCheckpointEntry
	}
	return buf, nil
}

// ---------------------------------------------------------------------------
// Index encoders
// ---------------------------------------------------------------------------

// IndexCreateOptions carries the index properties an OpIndexCreate command
// encodes. A zero value describes the engine's default index: non-unique,
// non-sparse, string-ordered and case-SENSITIVE.
//
// A struct rather than a longer positional bool list. Four adjacent booleans at
// a call site say nothing about which is which, and the list has already grown
// twice.
type IndexCreateOptions struct {
	// Unique enforces unique index values.
	Unique bool

	// Sparse skips indexing absent fields.
	Sparse bool

	// Numeric encodes field values as order-preserving numeric terms
	// (index.EncodeNumericValue) so byte ordering matches numeric ordering.
	Numeric bool

	// CaseInsensitive folds string field values on write, backfill and lookup.
	//
	// Named for the non-default so the zero value is the default, and so the
	// wire flag and this field agree: both mark the positive claim.
	CaseInsensitive bool

	// KeyPrefix is the key scope the index covers, RELATIVE to the namespace
	// carried by the index name. The apply path maintains the index only for
	// keys under that scope, so an index declared for one collection never
	// indexes another collection's documents, another database's keys or a
	// plain key-value key (go-qrdb#410).
	//
	// Relative, because the "<tenant>/<database>/" namespace is applied to the
	// index NAME and to every KEY by the same registry wrapper: the engine
	// composes the namespace it reads back off the name with this prefix, so a
	// declaration made below the wrapper stays correct whether or not a
	// wrapper is in play. A caller that has no prefix to declare beyond its
	// namespace leaves this empty and gets a namespace-wide scope.
	//
	// An empty KeyPrefix under a name that carries no namespace either is an
	// UNSCOPED index: it indexes every JSON value in the state machine. That
	// is the pre-go-qrdb#410 behaviour and is reachable only from a
	// single-tenant, registry-less composition.
	KeyPrefix string

	// Owner records the object whose lifecycle created the index
	// (go-qrdb#426). The empty string is the explicit index API, and it is
	// also what every command written before the field existed decodes to.
	//
	// The apply path keeps it beside the index and consults it on both ends
	// of the lifecycle: a create naming an index that already exists under a
	// DIFFERENT owner is refused rather than silently adopted, and an
	// owner-checked drop (IndexDropOptions.CheckOwner) removes the index only
	// when the owner matches. See index.OwnershipError.
	Owner string

	// MaxIndexes is the shard's index cap (index.max_indexes) the proposer
	// is configured with; zero is unlimited. The apply path refuses a create
	// of a NEW index once the shard holds MaxIndexes, answering
	// EncodeLimitRefusal(LimitIndexes, ...). Checked there rather than by
	// the proposer, because two nodes proposing creates for the same shard
	// each see the count before the other's create applies (go-qrdb#1088).
	MaxIndexes uint32

	// Rescope makes a same-owner re-create whose composed key scope differs
	// rebuild the index at the new scope. Without it the existing index is
	// kept, as every command written before the flag meant. The proposer
	// sets it once featuregate.IndexRescope is enabled for the group.
	Rescope bool

	// Catalog records the definition in the index catalog when the create
	// applies (IndexFlagCatalog). The proposer sets it only under the
	// index-catalog cluster feature, so every replica of a group writes the
	// same catalog records; a create without it writes none, and an engine
	// opened over storage that outlived it restores no such index until it
	// is created again under the feature.
	Catalog bool

	// KeyOrder builds a text index at index.TextEncodingVersion, its entries
	// in value order (index.EncodeTextValue). Without it a text index is
	// built at encoding 0, the raw value, as every command written before the
	// flag meant. A flagged re-create of an index stored at an older text
	// encoding rebuilds the index from its records, keeping the existing
	// definition. The comparison is one-way: a create without the flag
	// never moves an existing index off the encoding it records, since a
	// command proposed before activation can commit after a flagged one.
	// The proposer sets it only once featuregate.IndexKeyOrder is enabled
	// for the group, so no replica writes the new encoding before every
	// replica can, and only together with Catalog, so the definition that
	// says how to read the entries commits with them. The catalog record is
	// the create payload, so it records the encoding too.
	KeyOrder bool

	// KeyOrderRecord is the revised form of a key-order create
	// (docs/secondary-indexes/engineering.md). An index a create carrying it
	// builds -- or one a later create rebuilds over such an index -- follows
	// the revised rebuild rules: a re-create moves it to the ordered encoding
	// only one way and keeps its definition, a create without Catalog never
	// builds ordered entries an engine could not read back, and the Pebble
	// state machine stages the rebuilt entries with the catalog record in
	// the apply batch. A create without it applies the rules every create
	// applied before the flag, so a member that predates it and one that
	// has it apply the same command alike. A binary from before the flag
	// refuses it, so the proposer sets it, together with KeyOrder and
	// Catalog, only once featuregate.IndexKeyOrderRecord is enabled for the
	// group. The catalog record carries it, so a reopened engine knows an
	// index it restores was built by the revised form.
	KeyOrderRecord bool

	// KeyOrderUnique is the revision of the revised form that refuses a
	// unique create over records holding a value twice. A unique text create
	// carrying it together with KeyOrderRecord is refused as an application
	// conflict when the records in its scope hold a value twice, before
	// anything is cleared or written. A KeyOrderRecord create without it
	// applies as the release that introduced KeyOrderRecord applies it: the
	// backfill skips the second record of a duplicated value, so a member of
	// that release and one of this release reach the same state from the
	// same command. A binary from before the flag refuses it, so the
	// proposer sets it, together with KeyOrderRecord, only once
	// featuregate.IndexKeyOrderUnique is enabled for the group. It changes
	// nothing for a create that is not a unique text create of the revised
	// form.
	KeyOrderUnique bool

	// UniqueStrict is the strict unique form of a revised create
	// (KeyOrderRecord): a unique value-ordered create carrying it is refused
	// with a conflict, before it stages anything, when the records its
	// backfill reads already hold two equal values in its scope, and its
	// backfill fails rather than skip an entry a unique violation refuses.
	// A revised create without it applies the rules of the release before
	// the flag -- a create carrying KeyOrderUnique is refused over duplicate
	// values, any other backfill skips the violating entry and the index
	// commits without it -- so a member that predates the flag and one
	// that has it apply the same command alike, a historical log included.
	// A binary from before the flag refuses it, so the proposer sets it,
	// together with KeyOrderRecord, only once featuregate.IndexUniqueStrict
	// is enabled for the group.
	UniqueStrict bool

	// NameRanges refuses a create of a new index whose entries would share
	// a key range with an index the shard already holds: index entries are
	// keyed "idx:" + name + ":" + value, so the range of an index "a"
	// contains every entry of an index "a:b", and neither can tell the
	// other's entries from its own (go-qrdb#2753). A create carrying it,
	// naming an index the shard does not hold, is refused as an application
	// conflict when an index the shard holds is named name + ":" + anything,
	// or name is that index's name + ":" + anything. A binary from before
	// the flag refuses it, so the proposer sets it only once
	// featuregate.IndexNameRanges is enabled for the group; a create without
	// it applies as before on every member.
	NameRanges bool

	// NameRangesRebuild refuses a create that would rebuild an index the
	// shard holds while another index it holds shares the key range
	// (NameRanges): the rebuild clears that range, the other index's entries
	// in it included (go-qrdb#2825). It is refused as an application
	// conflict before anything is cleared; a re-create that changes nothing
	// is not refused, and a create of a new index is NameRanges' alone. A
	// release that has NameRanges rebuilds under it, so the refusal has its
	// own flag: a binary from before it refuses the flag, the proposer sets
	// it only once featuregate.IndexNameRangesRebuild is enabled for the
	// group, and a create without it applies as before on every member.
	NameRangesRebuild bool
}

// IndexCreateFlagRescope is the bit of the OpIndexCreate flags trailer that
// carries IndexCreateOptions.Rescope.
const IndexCreateFlagRescope byte = 0x01

// IndexCreateFlagKeyOrder is the bit of the OpIndexCreate flags trailer that
// carries IndexCreateOptions.KeyOrder.
const IndexCreateFlagKeyOrder byte = 0x02

// IndexCreateFlagKeyOrderRecord is the bit of the OpIndexCreate flags trailer
// that carries IndexCreateOptions.KeyOrderRecord.
const IndexCreateFlagKeyOrderRecord byte = 0x04

// IndexCreateFlagKeyOrderUnique is the bit of the OpIndexCreate flags trailer
// that carries IndexCreateOptions.KeyOrderUnique.
const IndexCreateFlagKeyOrderUnique byte = 0x08

// IndexCreateFlagNameRanges is the bit of the OpIndexCreate flags trailer
// that carries IndexCreateOptions.NameRanges.
const IndexCreateFlagNameRanges byte = 0x10

// IndexCreateFlagUniqueStrict is the bit of the OpIndexCreate flags trailer
// that carries IndexCreateOptions.UniqueStrict.
const IndexCreateFlagUniqueStrict byte = 0x20

// IndexCreateFlagNameRangesRebuild is the bit of the OpIndexCreate flags
// trailer that carries IndexCreateOptions.NameRangesRebuild.
const IndexCreateFlagNameRangesRebuild byte = 0x40

// IndexDropOptions carries the properties an OpIndexDrop command encodes.
// The zero value is an UNCONDITIONAL drop, which is what every drop command
// written before the options existed means, so a Raft log containing both
// shapes replays unchanged.
type IndexDropOptions struct {
	// CheckOwner makes the drop conditional on the index's recorded owner
	// equalling Owner. A drop whose owner does not match changes nothing and
	// is refused with an index-ownership application error (go-qrdb#426).
	CheckOwner bool

	// Owner is the owner the caller claims. Read only when CheckOwner is set.
	Owner string

	// Catalog marks a drop proposed under the index-catalog cluster feature
	// (featuregate.IndexCatalog): the apply path clears the index's entries
	// in the apply batch, reading through it. A drop without it clears the
	// committed entries only, as a member that predates the catalog does, so
	// a group whose members disagree on the feature never diverges.
	Catalog bool
}

// indexDropFlagCheckOwner marks an owner-checked drop in the drop command's
// flag byte.
const indexDropFlagCheckOwner byte = 0x01

// indexDropFlagCatalog marks a drop proposed under the index-catalog feature
// (IndexDropOptions.Catalog) in the drop command's flag byte.
const indexDropFlagCatalog byte = 0x02

// Flags renders the options as the command's flag byte.
func (o IndexCreateOptions) Flags() byte {
	var flags byte
	if o.Unique {
		flags |= IndexFlagUnique
	}
	if o.Sparse {
		flags |= IndexFlagSparse
	}
	if o.Numeric {
		flags |= IndexFlagNumeric
	}
	if o.CaseInsensitive {
		flags |= IndexFlagCaseInsensitive
	}
	if o.Catalog {
		flags |= IndexFlagCatalog
	}
	return flags
}

// indexCreateOptionsFromFlags is the inverse of Flags.
func indexCreateOptionsFromFlags(flags byte) IndexCreateOptions {
	return IndexCreateOptions{
		Unique:          flags&IndexFlagUnique != 0,
		Sparse:          flags&IndexFlagSparse != 0,
		Numeric:         flags&IndexFlagNumeric != 0,
		CaseInsensitive: flags&IndexFlagCaseInsensitive != 0,
		Catalog:         flags&IndexFlagCatalog != 0,
	}
}

// EncodeIndexCreateOpts builds an Index Create command from opts.
// Format:
// [op:1][nameLen:2 LE][name][fieldLen:2 LE][field][flags:1][prefixLen:2 LE][prefix][ownerLen:2 LE][owner].
//
// The key-scope prefix (go-qrdb#410) and the owner (go-qrdb#426) are TRAILING
// extensions. Commands written before the prefix existed end after the flag
// byte, and commands written before the owner existed end after the prefix;
// DecodeIndexCreateOpts reads a missing tail as empty, so a Raft log
// containing every shape replays without a migration.
func EncodeIndexCreateOpts(name, fieldName string, opts IndexCreateOptions) ([]byte, error) {
	nameBytes := []byte(name)
	fieldBytes := []byte(fieldName)
	prefixBytes := []byte(opts.KeyPrefix)
	ownerBytes := []byte(opts.Owner)
	if err := checkUint16Len(len(nameBytes), "index name"); err != nil {
		return nil, err
	}
	if err := checkUint16Len(len(fieldBytes), "index field"); err != nil {
		return nil, err
	}
	if err := checkUint16Len(len(prefixBytes), "index key prefix"); err != nil {
		return nil, err
	}
	if err := checkUint16Len(len(ownerBytes), "index owner"); err != nil {
		return nil, err
	}
	buf := make([]byte, headerSize+2+len(nameBytes)+2+len(fieldBytes)+1+2+len(prefixBytes)+2+len(ownerBytes))
	off := 0

	buf[off] = OpIndexCreate
	off++

	if err := putUint16Len(buf[off:], len(nameBytes), "index name"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], nameBytes)
	off += len(nameBytes)

	if err := putUint16Len(buf[off:], len(fieldBytes), "index field"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], fieldBytes)
	off += len(fieldBytes)

	buf[off] = opts.Flags()
	off++

	if err := putUint16Len(buf[off:], len(prefixBytes), "index key prefix"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], prefixBytes)
	off += len(prefixBytes)

	if err := putUint16Len(buf[off:], len(ownerBytes), "index owner"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], ownerBytes)

	// The index cap trails the owner when there is one; an uncapped create
	// ends at the owner, as it did before the cap existed. A rescope create
	// always carries the cap (zero when uncapped) followed by one flags
	// byte; without Rescope the payload is the one written before the flag.
	// A KeyOrder, KeyOrderRecord, KeyOrderUnique, UniqueStrict, NameRanges or
	// NameRangesRebuild create carries the same flags byte, so a create with none of the flags is
	// byte for byte the payload written before any existed.
	flagged := opts.Rescope || opts.KeyOrder || opts.KeyOrderRecord || opts.KeyOrderUnique || opts.UniqueStrict || opts.NameRanges || opts.NameRangesRebuild
	if opts.MaxIndexes > 0 || flagged {
		buf = binary.LittleEndian.AppendUint32(buf, opts.MaxIndexes)
	}
	if flagged {
		var trailer byte
		if opts.Rescope {
			trailer |= IndexCreateFlagRescope
		}
		if opts.KeyOrder {
			trailer |= IndexCreateFlagKeyOrder
		}
		if opts.KeyOrderRecord {
			trailer |= IndexCreateFlagKeyOrderRecord
		}
		if opts.KeyOrderUnique {
			trailer |= IndexCreateFlagKeyOrderUnique
		}
		if opts.UniqueStrict {
			trailer |= IndexCreateFlagUniqueStrict
		}
		if opts.NameRanges {
			trailer |= IndexCreateFlagNameRanges
		}
		if opts.NameRangesRebuild {
			trailer |= IndexCreateFlagNameRangesRebuild
		}
		buf = append(buf, trailer)
	}

	return buf, nil
}

// EncodeIndexDrop creates a binary, UNCONDITIONAL Index Drop command.
// Format: [op:1][nameLen:2 LE][name].
func EncodeIndexDrop(name string) ([]byte, error) {
	nameBytes := []byte(name)
	if err := checkUint16Len(len(nameBytes), "index name"); err != nil {
		return nil, err
	}
	buf := make([]byte, headerSize+2+len(nameBytes))
	buf[0] = OpIndexDrop
	if err := putUint16Len(buf[1:3], len(nameBytes), "index name"); err != nil {
		return nil, err
	}
	copy(buf[3:], nameBytes)
	return buf, nil
}

// EncodeIndexDropOpts creates a binary Index Drop command carrying opts.
// Format: [op:1][nameLen:2 LE][name][flags:1][ownerLen:2 LE][owner].
//
// The flag byte and the owner are a TRAILING extension (go-qrdb#426). A zero
// opts encodes exactly what EncodeIndexDrop does, so an unconditional drop
// keeps the shape every existing log entry has.
func EncodeIndexDropOpts(name string, opts IndexDropOptions) ([]byte, error) {
	if !opts.CheckOwner && !opts.Catalog {
		return EncodeIndexDrop(name)
	}
	var flags byte
	if opts.CheckOwner {
		flags |= indexDropFlagCheckOwner
	}
	if opts.Catalog {
		flags |= indexDropFlagCatalog
	}
	nameBytes := []byte(name)
	ownerBytes := []byte(opts.Owner)
	if err := checkUint16Len(len(nameBytes), "index name"); err != nil {
		return nil, err
	}
	if err := checkUint16Len(len(ownerBytes), "index owner"); err != nil {
		return nil, err
	}
	buf := make([]byte, headerSize+2+len(nameBytes)+1+2+len(ownerBytes))
	off := 0
	buf[off] = OpIndexDrop
	off++
	if err := putUint16Len(buf[off:], len(nameBytes), "index name"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], nameBytes)
	off += len(nameBytes)
	buf[off] = flags
	off++
	if err := putUint16Len(buf[off:], len(ownerBytes), "index owner"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], ownerBytes)
	return buf, nil
}

// ---------------------------------------------------------------------------
// Time-series encoders
// ---------------------------------------------------------------------------

// EncodeTSWrite creates a binary Time-Series Write command.
// Format: [op:1][metricLen:2 LE][metric][timestamp:8 LE][value:8 LE float64][tagCount:2 LE][tags...]
// Each tag: [keyLen:2 LE][key][valLen:2 LE][val].
func EncodeTSWrite(metric string, timestamp int64, value float64, tags map[string]string) ([]byte, error) {
	metricBytes := []byte(metric)

	// Measure and validate together, before anything is allocated.
	if err := checkUint16Len(len(metricBytes), "metric"); err != nil {
		return nil, err
	}
	tagsSize, err := tagBlockSize(tags)
	if err != nil {
		return nil, err
	}

	size, err := tsMetricFrameSize(len(metricBytes), tagsSize)
	if err != nil {
		return nil, err
	}

	buf := make([]byte, size)
	off := 0

	buf[off] = OpTSWrite
	off++

	if err := putUint16Len(buf[off:], len(metricBytes), "metric"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], metricBytes)
	off += len(metricBytes)

	binary.LittleEndian.PutUint64(buf[off:], uint64(timestamp))
	off += 8

	binary.LittleEndian.PutUint64(buf[off:], math.Float64bits(value))
	off += 8

	if err := putUint16Len(buf[off:], len(tags), "tag count"); err != nil {
		return nil, err
	}
	off += 2

	for k, v := range tags {
		if err := putUint16Len(buf[off:], len(k), "tag key"); err != nil {
			return nil, err
		}
		off += 2
		copy(buf[off:], k)
		off += len(k)

		if err := putUint16Len(buf[off:], len(v), "tag value"); err != nil {
			return nil, err
		}
		off += 2
		copy(buf[off:], v)
		off += len(v)
	}

	return buf, nil
}

// EncodeTSWriteBatch creates a binary Time-Series WriteBatch command.
// Format: [op:1][pointCount:2 LE][points...]
// Each point is encoded as: [metricLen:2 LE][metric][timestamp:8 LE][value:8 LE float64][tagCount:2 LE][tags...].
func EncodeTSWriteBatch(points []TSWriteParams) ([]byte, error) {
	// One measuring pass, before anything proportional to the request is
	// allocated. Every nested field is validated here, so an unencodable point
	// anywhere in the batch is refused at the cost of pointSizes — bounded by
	// the point count, which is the first thing checked — rather than at the
	// cost of the whole encoded batch. Sizing first and validating inside the
	// writing loop, as this did, turns any malformed point into an allocation
	// the size of the entire request.
	if err := checkUint16Len(len(points), "point count"); err != nil {
		return nil, err
	}

	pointSizes := make([]int, len(points))
	size := headerSize + 2
	for i, p := range points {
		metricLen := len(p.Metric)
		if err := checkUint16Len(metricLen, "metric"); err != nil {
			return nil, err
		}
		tagsSize, err := tagBlockSize(p.Tags)
		if err != nil {
			return nil, err
		}

		pointSize := 2 + metricLen + 8 + 8 + 2 + tagsSize
		if err := checkUint16Len(pointSize, "point length"); err != nil {
			return nil, err
		}
		pointSizes[i] = pointSize
		if size, err = addSizes(size, 2, pointSize); err != nil { // 2 for the point length prefix
			return nil, err
		}
	}

	buf := make([]byte, size)
	off := 0

	buf[off] = OpTSWriteBatch
	off++

	if err := putUint16Len(buf[off:], len(points), "point count"); err != nil {
		return nil, err
	}
	off += 2

	for i, p := range points {
		metricBytes := []byte(p.Metric)

		if err := putUint16Len(buf[off:], pointSizes[i], "point length"); err != nil {
			return nil, err
		}
		off += 2

		if err := putUint16Len(buf[off:], len(metricBytes), "metric"); err != nil {
			return nil, err
		}
		off += 2
		copy(buf[off:], metricBytes)
		off += len(metricBytes)

		binary.LittleEndian.PutUint64(buf[off:], uint64(p.Timestamp))
		off += 8

		binary.LittleEndian.PutUint64(buf[off:], math.Float64bits(p.Value))
		off += 8

		if err := putUint16Len(buf[off:], len(p.Tags), "tag count"); err != nil {
			return nil, err
		}
		off += 2

		for k, v := range p.Tags {
			if err := putUint16Len(buf[off:], len(k), "tag key"); err != nil {
				return nil, err
			}
			off += 2
			copy(buf[off:], k)
			off += len(k)

			if err := putUint16Len(buf[off:], len(v), "tag value"); err != nil {
				return nil, err
			}
			off += 2
			copy(buf[off:], v)
			off += len(v)
		}
	}

	return buf, nil
}

// DecodeTSWriteBatch decodes a Time-Series WriteBatch payload into individual
// TSWriteParams and the metric cap the command carries (AppendTSMetricCap).
// Every point reports the compound-keys marker of the command it came in.
func DecodeTSWriteBatch(payload []byte) (points []TSWriteParams, maxMetrics uint32, err error) {
	if len(payload) < 2 {
		return nil, 0, &InvalidCommandError{Reason: "ts write batch: payload too short"}
	}

	off := 0
	pointCount := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2

	points = make([]TSWriteParams, 0, pointCount)
	for i := 0; i < pointCount; i++ {
		if off+2 > len(payload) {
			return nil, 0, &InvalidCommandError{Reason: "ts write batch: truncated point length"}
		}
		pLen := int(binary.LittleEndian.Uint16(payload[off:]))
		off += 2
		if off+pLen > len(payload) {
			return nil, 0, &InvalidCommandError{Reason: "ts write batch: point exceeds payload"}
		}
		p, err := DecodeTSWrite(payload[off : off+pLen])
		if err != nil {
			return nil, 0, err
		}
		points = append(points, p)
		off += pLen
	}

	maxMetrics, compoundKeys, err := decodeTSWriteTrailer(payload[off:], "ts write batch")
	if err != nil {
		return nil, 0, err
	}
	for i := range points {
		points[i].CompoundKeys = compoundKeys
	}
	return points, maxMetrics, nil
}

// AppendTSMetricCap appends the shard's metric cap (timeseries.max_metrics)
// to an encoded OpTSWrite, OpTSWritePoint or OpTSWriteBatch command, as its
// trailing extension; a zero cap, unlimited, appends no cap. The apply
// path refuses a write that would take the shard past the cap with
// EncodeLimitRefusal(LimitMetrics, ...): checked there rather than by the
// proposer, because two nodes proposing writes for the same shard each see
// the metric count before the other's write applies (go-qrdb#1088).
//
// compoundKeys, when true, appends the compound-keys marker after the cap: a
// replica then stores the points under the compound keys. A binary from before
// the marker refuses the command as malformed, so a proposer sets it only once
// every replica of the group supports the timeseries-compound-keys feature.
func AppendTSMetricCap(cmd []byte, maxMetrics uint32, compoundKeys ...bool) []byte {
	if maxMetrics != 0 {
		cmd = binary.LittleEndian.AppendUint32(cmd, maxMetrics)
	}
	return appendTSCompoundKeys(cmd, compoundKeys)
}

// decodeTSWriteTrailer reads what trails a time-series write
// (AppendTSMetricCap): the metric cap, none (unlimited) or exactly four bytes,
// then the compound-keys marker, none or exactly its one byte.
func decodeTSWriteTrailer(rest []byte, op string) (maxMetrics uint32, compoundKeys bool, err error) {
	if len(rest) >= 4 {
		maxMetrics = binary.LittleEndian.Uint32(rest)
		rest = rest[4:]
	}
	compoundKeys, err = decodeTSCompoundKeys(rest, op)
	if err != nil {
		return 0, false, err
	}
	return maxMetrics, compoundKeys, nil
}

// ---------------------------------------------------------------------------
// Transaction / Batch encoders
// ---------------------------------------------------------------------------

// EncodeOp encodes a single operation for use in transaction and batch payloads.
// Format: [opType:1][keyLen:4 LE][key][valLen:4 LE][value][rangeEndLen:4 LE][rangeEnd][leaseID:8 LE].
func EncodeOp(opType byte, key, value, rangeEnd []byte, leaseID int64) ([]byte, error) {
	// The key's four-byte frame can describe far more than MaxClientKeyLength
	// permits, so the global policy is checked explicitly — see
	// MaxClientKeyLength for why this encoder needs its own check where the
	// two-byte-framed ones get it for free from their frame width.
	//
	// OpMVCCRange is exempted: for that opcode "key" names the START of a
	// scan range (rangeEnd is the other bound), not a client key naming a
	// single stored record, and the global key-length policy is about the
	// latter.
	if opType != OpMVCCRange {
		if err := CheckKeyLen(key); err != nil {
			return nil, err
		}
	}
	// Validate each field, then accumulate through addSize. Summing first and
	// checking after is not equivalent: nothing stops a caller passing the SAME
	// large slice as key, value and rangeEnd, and where int is 32 bits three
	// individually-legal lengths sum past its maximum. The wrapped total then
	// reaches make, which panics or — worse — allocates an undersized buffer
	// that the writes below run off the end of (go-qrdb#52).
	size := 1 + 8
	for _, f := range []struct {
		bytes []byte
		name  string
	}{{key, "key"}, {value, "value"}, {rangeEnd, "range end"}} {
		if err := CheckUint32Len(len(f.bytes), f.name); err != nil {
			return nil, err
		}
		var err error
		if size, err = addSizes(size, frameSize, len(f.bytes)); err != nil {
			return nil, err
		}
	}
	buf := make([]byte, size)
	off := 0

	buf[off] = opType
	off++

	if err := putUint32Len(buf[off:], len(key), "key"); err != nil {
		return nil, err
	}
	off += frameSize
	copy(buf[off:], key)
	off += len(key)

	if err := putUint32Len(buf[off:], len(value), "value"); err != nil {
		return nil, err
	}
	off += frameSize
	copy(buf[off:], value)
	off += len(value)

	if err := putUint32Len(buf[off:], len(rangeEnd), "range end"); err != nil {
		return nil, err
	}
	off += frameSize
	copy(buf[off:], rangeEnd)
	off += len(rangeEnd)

	binary.LittleEndian.PutUint64(buf[off:], uint64(leaseID))

	return buf, nil
}

// EncodeCompare encodes a single compare for transaction payloads.
// Format: [keyLen:4 LE][key][target:1][result:1][valLen:4 LE][value][version:8 LE][createRev:8 LE][modRev:8 LE].
func EncodeCompare(key []byte, target, result byte, value []byte, version, createRevision, modRevision int64) ([]byte, error) {
	// See EncodeOp: this key is also framed wider than MaxClientKeyLength
	// permits, so the global policy needs its own check here too.
	if err := CheckKeyLen(key); err != nil {
		return nil, err
	}
	// Validate then accumulate, for the reason given in EncodeOp: key and value
	// may share one backing slice, and a checked sum is what makes the total
	// honest rather than the individual lengths.
	size := 1 + 1 + 8 + 8 + 8
	for _, f := range []struct {
		bytes []byte
		name  string
	}{{key, "key"}, {value, "value"}} {
		if err := CheckUint32Len(len(f.bytes), f.name); err != nil {
			return nil, err
		}
		var err error
		if size, err = addSizes(size, frameSize, len(f.bytes)); err != nil {
			return nil, err
		}
	}
	buf := make([]byte, size)
	off := 0

	if err := putUint32Len(buf[off:], len(key), "key"); err != nil {
		return nil, err
	}
	off += frameSize
	copy(buf[off:], key)
	off += len(key)

	buf[off] = target
	off++
	buf[off] = result
	off++

	if err := putUint32Len(buf[off:], len(value), "value"); err != nil {
		return nil, err
	}
	off += frameSize
	copy(buf[off:], value)
	off += len(value)

	binary.LittleEndian.PutUint64(buf[off:], uint64(version))
	off += 8
	binary.LittleEndian.PutUint64(buf[off:], uint64(createRevision))
	off += 8
	binary.LittleEndian.PutUint64(buf[off:], uint64(modRevision))

	return buf, nil
}

// EncodeTransaction creates a binary Transaction command.
// Format: [op:1][compareCount:4 LE][compares...][successCount:4 LE][successOps...][failureCount:4 LE][failureOps...].
func EncodeTransaction(compares, successOps, failureOps [][]byte) ([]byte, error) {
	return EncodeTransactionFlags(compares, successOps, failureOps, 0)
}

// CmdFlagOrderedUnique marks an OpTransaction or OpBatch command whose unique
// index pre-check replays the writes in op order (a write of a key releases
// the value that key held), rather than the legacy check in which only a
// deleted key frees its value. It is carried as a one-byte trailer after the
// last op and is proposed only once the cluster feature ordered-unique-check
// is enabled for the group: an older binary ignores the trailer and would
// apply the command with its legacy check, so an ungated trailer would let
// replicas diverge.
const CmdFlagOrderedUnique byte = 0x01

// EncodeTransactionFlags encodes a transaction command as EncodeTransaction
// does and, when flags is not 0, appends flags as a one-byte trailer after the
// failure ops. With flags 0 the bytes are exactly EncodeTransaction's.
func EncodeTransactionFlags(compares, successOps, failureOps [][]byte, flags byte) ([]byte, error) {
	// Measure and validate all three collections before allocating any of them,
	// so a malformed element in the third does not cost a buffer sized for the
	// whole transaction. framedSlicesSize is the measuring half of the
	// encodeFramedSlices calls below.
	size := headerSize
	for _, items := range [][][]byte{compares, successOps, failureOps} {
		n, err := framedSlicesSize(items)
		if err != nil {
			return nil, err
		}
		if size, err = addSize(size, n); err != nil {
			return nil, err
		}
	}
	if flags != 0 {
		var err error
		if size, err = addSize(size, 1); err != nil {
			return nil, err
		}
	}

	buf := make([]byte, size)
	off := 0

	buf[off] = OpTransaction
	off++

	n, err := encodeFramedSlices(buf[off:], compares)
	if err != nil {
		return nil, err
	}
	off += n
	n, err = encodeFramedSlices(buf[off:], successOps)
	if err != nil {
		return nil, err
	}
	off += n
	n, err = encodeFramedSlices(buf[off:], failureOps)
	if err != nil {
		return nil, err
	}
	off += n
	if flags != 0 {
		buf[off] = flags
	}

	return buf, nil
}

// EncodeBatch creates a binary Batch command.
// Format: [op:1][opCount:4 LE][ops...].
func EncodeBatch(ops [][]byte) ([]byte, error) {
	return EncodeBatchFlags(ops, 0)
}

// EncodeBatchFlags encodes a batch command as EncodeBatch does and, when flags
// is not 0, appends flags as a one-byte trailer after the last op. With flags
// 0 the bytes are exactly EncodeBatch's.
func EncodeBatchFlags(ops [][]byte, flags byte) ([]byte, error) {
	// Measure and validate before allocating, as EncodeTransaction does.
	n, err := framedSlicesSize(ops)
	if err != nil {
		return nil, err
	}
	size, err := addSize(headerSize, n)
	if err != nil {
		return nil, err
	}
	if flags != 0 {
		if size, err = addSize(size, 1); err != nil {
			return nil, err
		}
	}

	buf := make([]byte, size)
	off := 0

	buf[off] = OpBatch
	off++

	n, err = encodeFramedSlices(buf[off:], ops)
	if err != nil {
		return nil, err
	}
	off += n
	if flags != 0 {
		buf[off] = flags
	}

	return buf, nil
}

// encodeFramedSlices writes a count-prefixed run of length-prefixed byte
// slices into buf and returns the number of bytes written, or an error when a
// count or an element cannot be described by its length field. Both the count and
// each element length are frameSize-byte little-endian values. buf must be
// large enough to hold the whole run.
func encodeFramedSlices(buf []byte, items [][]byte) (int, error) {
	off := 0
	if err := putUint32Len(buf[off:], len(items), "item count"); err != nil {
		return 0, err
	}
	off += frameSize
	for _, item := range items {
		if err := putUint32Len(buf[off:], len(item), "item"); err != nil {
			return 0, err
		}
		off += frameSize
		copy(buf[off:], item)
		off += len(item)
	}
	return off, nil
}

// ---------------------------------------------------------------------------
// Decoders
// ---------------------------------------------------------------------------

// Command represents a decoded extended protocol command.
type Command struct {
	// Op is the operation code.
	Op byte

	// Payload is the raw payload bytes following the op code.
	Payload []byte
}

// DecodeCommand parses the op code and extracts the payload.
func DecodeCommand(data []byte) (Command, error) {
	if len(data) < headerSize {
		return Command{}, &InvalidCommandError{Reason: "data too short"}
	}
	return Command{
		Op:      data[0],
		Payload: data[headerSize:],
	}, nil
}

// DecodeMVCCPut extracts key, value, and leaseID from an MVCC Put payload.
// Format: [keyLen:2 LE][key][leaseID:8 LE][value].
func DecodeMVCCPut(payload []byte) (key, value []byte, leaseID int64, err error) {
	// The 8-byte lease ID must also fit after the key, so the length is
	// checked against the payload with both the 2-byte prefix AND that
	// trailing fixed-width field already reserved; DecodeKeyLen never sees a
	// keyLen that would leave the lease ID truncated.
	keyLen, err := DecodeKeyLen(payload, len(payload)-2-8, "mvcc put")
	if err != nil {
		return nil, nil, 0, err
	}
	key = payload[2 : 2+keyLen]
	leaseID = int64(binary.LittleEndian.Uint64(payload[2+keyLen:]))
	value = payload[2+keyLen+8:]
	return key, value, leaseID, nil
}

// DecodeMVCCDelete extracts the key from an MVCC Delete payload.
// Format: [keyLen:2 LE][key].
func DecodeMVCCDelete(payload []byte) (key []byte, err error) {
	keyLen, err := DecodeKeyLen(payload, len(payload)-2, "mvcc delete")
	if err != nil {
		return nil, err
	}
	return payload[2 : 2+keyLen], nil
}

// MVCCRangeParams holds decoded parameters for an MVCC Range command.
type MVCCRangeParams struct {
	Start     []byte
	End       []byte
	Revision  int64
	Limit     int64
	CountOnly bool
	KeysOnly  bool
}

// DecodeMVCCRange extracts range parameters from an MVCC Range payload.
func DecodeMVCCRange(payload []byte) (MVCCRangeParams, error) {
	if len(payload) < 2 {
		return MVCCRangeParams{}, &InvalidCommandError{Reason: "mvcc range: payload too short"}
	}

	off := 0
	startLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+startLen > len(payload) {
		return MVCCRangeParams{}, &InvalidCommandError{Reason: "mvcc range: start length exceeds payload"}
	}
	start := payload[off : off+startLen]
	off += startLen

	if off+2 > len(payload) {
		return MVCCRangeParams{}, &InvalidCommandError{Reason: "mvcc range: missing end length"}
	}
	endLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+endLen > len(payload) {
		return MVCCRangeParams{}, &InvalidCommandError{Reason: "mvcc range: end length exceeds payload"}
	}
	end := payload[off : off+endLen]
	off += endLen

	if off+17 > len(payload) {
		return MVCCRangeParams{}, &InvalidCommandError{Reason: "mvcc range: missing revision/limit/flags"}
	}
	revision := int64(binary.LittleEndian.Uint64(payload[off:]))
	off += 8
	limit := int64(binary.LittleEndian.Uint64(payload[off:]))
	off += 8
	flags := payload[off]

	return MVCCRangeParams{
		Start:     start,
		End:       end,
		Revision:  revision,
		Limit:     limit,
		CountOnly: flags&RangeFlagCountOnly != 0,
		KeysOnly:  flags&RangeFlagKeysOnly != 0,
	}, nil
}

// EncodeMVCCCompactNode creates a binary node-keyspace compaction.
// Format: [op:1][revision:8 LE].
func EncodeMVCCCompactNode(revision int64) ([]byte, error) {
	buf := make([]byte, headerSize+8)
	buf[0] = OpMVCCCompactNode
	binary.LittleEndian.PutUint64(buf[1:9], uint64(revision)) //nolint:gosec // G115: two's-complement round trip, decoded back to int64
	return buf, nil
}

// DecodeMVCCCompactNode extracts the revision from an OpMVCCCompactNode
// payload, which must be exactly the revision.
func DecodeMVCCCompactNode(payload []byte) (int64, error) {
	if len(payload) != 8 {
		return 0, &InvalidCommandError{Reason: "mvcc compact node: payload must be the 8-byte revision"}
	}
	return int64(binary.LittleEndian.Uint64(payload)), nil //nolint:gosec // G115: two's-complement round trip of the encoded int64
}

// DecodeMVCCCompactPrefix extracts the prefix and revision from an
// OpMVCCCompactPrefix payload. A payload whose length does not match its
// prefix length exactly is refused: trailing bytes would mean a writer framed
// something this decoder does not read.
func DecodeMVCCCompactPrefix(payload []byte) (prefix []byte, revision int64, err error) {
	if len(payload) < 10 {
		return nil, 0, &InvalidCommandError{Reason: "mvcc compact: payload too short"}
	}
	revision = int64(binary.LittleEndian.Uint64(payload[0:8])) //nolint:gosec // G115: two's-complement round trip of the encoded int64
	prefixLen := int(binary.LittleEndian.Uint16(payload[8:10]))
	if 10+prefixLen != len(payload) {
		return nil, 0, &InvalidCommandError{Reason: "mvcc compact: prefix length does not match payload"}
	}
	return payload[10:], revision, nil
}

// DecodeMVCCMovePrefix decodes an OpMVCCMovePrefix payload (the bytes after
// the opcode). A short payload, an empty prefix, an expected count below 1,
// a truncated op or compare, or bytes after the last compare are an
// *InvalidCommandError.
func DecodeMVCCMovePrefix(payload []byte) (src, dst []byte, expectedKeys int64, ops []DecodedOp, compares []DecodedCompare, err error) {
	off := 0
	readPrefix := func(what string) ([]byte, error) {
		if off+2 > len(payload) {
			return nil, &InvalidCommandError{Reason: "move prefix: payload too short"}
		}
		n := int(binary.LittleEndian.Uint16(payload[off:]))
		off += 2
		if n == 0 {
			return nil, &InvalidCommandError{Reason: "move prefix: empty " + what}
		}
		if off+n > len(payload) {
			return nil, &InvalidCommandError{Reason: "move prefix: " + what + " exceeds payload"}
		}
		p := payload[off : off+n]
		off += n
		return p, nil
	}
	// readFrames walks one [count:4 LE]([len:4 LE][item])* section,
	// handing each item to decode.
	readFrames := func(what string, decode func([]byte) error) error {
		if off+frameSize > len(payload) {
			return &InvalidCommandError{Reason: "move prefix: payload too short"}
		}
		count, cerr := decodeCount(binary.LittleEndian.Uint32(payload[off:]), len(payload)-off-frameSize, "move prefix: "+what)
		if cerr != nil {
			return cerr
		}
		off += frameSize
		for i := 0; i < count; i++ {
			if off+frameSize > len(payload) {
				return &InvalidCommandError{Reason: "move prefix: truncated " + what + " length"}
			}
			rawLen := binary.LittleEndian.Uint32(payload[off:])
			off += frameSize
			n, lerr := decodeLen(rawLen, len(payload)-off, "move prefix: "+what+" exceeds payload")
			if lerr != nil {
				return lerr
			}
			if derr := decode(payload[off : off+n]); derr != nil {
				return derr
			}
			off += n
		}
		return nil
	}
	if src, err = readPrefix("source"); err != nil {
		return nil, nil, 0, nil, nil, err
	}
	if dst, err = readPrefix("destination"); err != nil {
		return nil, nil, 0, nil, nil, err
	}
	if off+8+frameSize > len(payload) {
		return nil, nil, 0, nil, nil, &InvalidCommandError{Reason: "move prefix: payload too short"}
	}
	expectedKeys = int64(binary.LittleEndian.Uint64(payload[off:])) //nolint:gosec // G115: two's-complement round trip of the encoded int64
	off += 8
	if expectedKeys < 1 {
		return nil, nil, 0, nil, nil, &InvalidCommandError{Reason: "move prefix: expected key count below 1"}
	}
	ops = []DecodedOp{}
	if ferr := readFrames("op", func(b []byte) error {
		op, _, derr := DecodeOp(b)
		if derr != nil {
			return derr
		}
		ops = append(ops, op)
		return nil
	}); ferr != nil {
		return nil, nil, 0, nil, nil, ferr
	}
	compares = []DecodedCompare{}
	if ferr := readFrames("compare", func(b []byte) error {
		cmp, _, derr := DecodeCompare(b)
		if derr != nil {
			return derr
		}
		compares = append(compares, cmp)
		return nil
	}); ferr != nil {
		return nil, nil, 0, nil, nil, ferr
	}
	if off != len(payload) {
		return nil, nil, 0, nil, nil, &InvalidCommandError{Reason: "move prefix: trailing bytes after the last compare"}
	}
	return src, dst, expectedKeys, ops, compares, nil
}

// DecodeLeaseGrant extracts the TTL from a Lease Grant payload.
func DecodeLeaseGrant(payload []byte) (int64, error) {
	if len(payload) < 8 {
		return 0, &InvalidCommandError{Reason: "lease grant: payload too short"}
	}
	return int64(binary.LittleEndian.Uint64(payload[0:8])), nil
}

// DecodeLeaseRevoke extracts the lease ID from a Lease Revoke payload.
func DecodeLeaseRevoke(payload []byte) (int64, error) {
	if len(payload) < 8 {
		return 0, &InvalidCommandError{Reason: "lease revoke: payload too short"}
	}
	return int64(binary.LittleEndian.Uint64(payload[0:8])), nil
}

// DecodeLeaseKeepAlive extracts the lease ID from a Lease KeepAlive payload.
func DecodeLeaseKeepAlive(payload []byte) (int64, error) {
	if len(payload) < 8 {
		return 0, &InvalidCommandError{Reason: "lease keep-alive: payload too short"}
	}
	return int64(binary.LittleEndian.Uint64(payload[0:8])), nil
}

// DecodeLeaseCheckpoint extracts the token, the sampled Raft index and the
// entries of a Lease Checkpoint payload. The payload must hold exactly the
// count it declares, and the count must be within 1..MaxLeaseCheckpointBatch.
func DecodeLeaseCheckpoint(payload []byte) (token, index uint64, cps []lease.Checkpoint, err error) {
	if len(payload) < leaseCheckpointHeader {
		return 0, 0, nil, &InvalidCommandError{Reason: "lease checkpoint: payload too short"}
	}
	token = binary.LittleEndian.Uint64(payload[0:8])
	index = binary.LittleEndian.Uint64(payload[8:16])
	count := int(binary.LittleEndian.Uint32(payload[16:20]))
	if count == 0 || count > MaxLeaseCheckpointBatch {
		return 0, 0, nil, &InvalidCommandError{Reason: "lease checkpoint: batch size out of range"}
	}
	if len(payload) != leaseCheckpointHeader+leaseCheckpointEntry*count {
		return 0, 0, nil, &InvalidCommandError{Reason: "lease checkpoint: count does not match payload"}
	}
	cps = make([]lease.Checkpoint, count)
	off := leaseCheckpointHeader
	for i := range cps {
		cps[i] = lease.Checkpoint{
			ID:           int64(binary.LittleEndian.Uint64(payload[off:])),   //nolint:gosec // G115: two's-complement round trip of the encoded int64
			RemainingTTL: int64(binary.LittleEndian.Uint64(payload[off+8:])), //nolint:gosec // G115: two's-complement round trip of the encoded int64
		}
		off += leaseCheckpointEntry
	}
	return token, index, cps, nil
}

// DecodeIndexCreateOpts extracts the fields of an Index Create payload.
//
// A payload written before IndexFlagCaseInsensitive existed has the bit clear
// and therefore decodes to CaseInsensitive: false — case-SENSITIVE, which is
// what those commands meant. Replay of an existing Raft log is unchanged.
func DecodeIndexCreateOpts(payload []byte) (name, fieldName string, opts IndexCreateOptions, err error) {
	if len(payload) < 2 {
		return "", "", IndexCreateOptions{}, &InvalidCommandError{Reason: "index create: payload too short"}
	}

	off := 0
	nameLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+nameLen > len(payload) {
		return "", "", IndexCreateOptions{}, &InvalidCommandError{Reason: "index create: name length exceeds payload"}
	}
	name = string(payload[off : off+nameLen])
	off += nameLen

	if off+2 > len(payload) {
		return "", "", IndexCreateOptions{}, &InvalidCommandError{Reason: "index create: missing field length"}
	}
	fieldLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+fieldLen > len(payload) {
		return "", "", IndexCreateOptions{}, &InvalidCommandError{Reason: "index create: field length exceeds payload"}
	}
	fieldName = string(payload[off : off+fieldLen])
	off += fieldLen

	if off >= len(payload) {
		return "", "", IndexCreateOptions{}, &InvalidCommandError{Reason: "index create: missing flags"}
	}
	opts = indexCreateOptionsFromFlags(payload[off])
	off++

	// The key-scope prefix is a trailing extension (go-qrdb#410). A payload
	// that ends at the flag byte was written before it existed and carries no
	// prefix; that is a valid command, not a truncated one. A payload that
	// carries a length must carry the bytes the length promises.
	if off == len(payload) {
		return name, fieldName, opts, nil
	}
	if off+2 > len(payload) {
		return "", "", IndexCreateOptions{}, &InvalidCommandError{Reason: "index create: truncated key prefix length"}
	}
	prefixLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+prefixLen > len(payload) {
		return "", "", IndexCreateOptions{}, &InvalidCommandError{Reason: "index create: key prefix length exceeds payload"}
	}
	opts.KeyPrefix = string(payload[off : off+prefixLen])
	off += prefixLen

	// The owner is a second trailing extension (go-qrdb#426). A payload that
	// ends at the prefix was written before it existed and carries the empty
	// owner -- the explicit index API -- which is what such a command meant.
	if off == len(payload) {
		return name, fieldName, opts, nil
	}
	if off+2 > len(payload) {
		return "", "", IndexCreateOptions{}, &InvalidCommandError{Reason: "index create: truncated owner length"}
	}
	ownerLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+ownerLen > len(payload) {
		return "", "", IndexCreateOptions{}, &InvalidCommandError{Reason: "index create: owner length exceeds payload"}
	}
	opts.Owner = string(payload[off : off+ownerLen])
	off += ownerLen

	// The shard's index cap is a third trailing extension (go-qrdb#1088). A
	// payload that ends at the owner carries no cap.
	if off == len(payload) {
		return name, fieldName, opts, nil
	}
	rest := len(payload) - off
	if rest != 4 && rest != 5 {
		return "", "", IndexCreateOptions{}, &InvalidCommandError{Reason: "index create: malformed index cap"}
	}
	opts.MaxIndexes = binary.LittleEndian.Uint32(payload[off:])
	if rest == 5 {
		flags := payload[off+4]
		if flags&^(IndexCreateFlagRescope|IndexCreateFlagKeyOrder|IndexCreateFlagKeyOrderRecord|IndexCreateFlagKeyOrderUnique|IndexCreateFlagUniqueStrict|IndexCreateFlagNameRanges|IndexCreateFlagNameRangesRebuild) != 0 {
			return "", "", IndexCreateOptions{}, &InvalidCommandError{Reason: "index create: unknown flags"}
		}
		opts.Rescope = flags&IndexCreateFlagRescope != 0
		opts.KeyOrder = flags&IndexCreateFlagKeyOrder != 0
		opts.KeyOrderRecord = flags&IndexCreateFlagKeyOrderRecord != 0
		opts.KeyOrderUnique = flags&IndexCreateFlagKeyOrderUnique != 0
		opts.UniqueStrict = flags&IndexCreateFlagUniqueStrict != 0
		opts.NameRanges = flags&IndexCreateFlagNameRanges != 0
		opts.NameRangesRebuild = flags&IndexCreateFlagNameRangesRebuild != 0
	}
	return name, fieldName, opts, nil
}

// DecodeIndexDrop extracts the index name from an Index Drop payload. It
// ignores the trailing options; a handler that honours ownership decodes with
// DecodeIndexDropOpts instead.
func DecodeIndexDrop(payload []byte) (string, error) {
	name, _, err := DecodeIndexDropOpts(payload)
	return name, err
}

// DecodeIndexDropOpts extracts the index name and the drop options from an
// Index Drop payload. A payload that ends after the name was written before
// the options existed, or by EncodeIndexDrop, and decodes to the zero options:
// an unconditional drop.
func DecodeIndexDropOpts(payload []byte) (string, IndexDropOptions, error) {
	if len(payload) < 2 {
		return "", IndexDropOptions{}, &InvalidCommandError{Reason: "index drop: payload too short"}
	}
	nameLen := int(binary.LittleEndian.Uint16(payload[0:2]))
	off := 2
	if off+nameLen > len(payload) {
		return "", IndexDropOptions{}, &InvalidCommandError{Reason: "index drop: name length exceeds payload"}
	}
	name := string(payload[off : off+nameLen])
	off += nameLen
	if off == len(payload) {
		return name, IndexDropOptions{}, nil
	}
	flags := payload[off]
	off++
	if off+2 > len(payload) {
		return "", IndexDropOptions{}, &InvalidCommandError{Reason: "index drop: truncated owner length"}
	}
	ownerLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+ownerLen > len(payload) {
		return "", IndexDropOptions{}, &InvalidCommandError{Reason: "index drop: owner length exceeds payload"}
	}
	return name, IndexDropOptions{
		CheckOwner: flags&indexDropFlagCheckOwner != 0,
		Owner:      string(payload[off : off+ownerLen]),
		Catalog:    flags&indexDropFlagCatalog != 0,
	}, nil
}

// TSWriteParams holds decoded parameters for a time-series write.
type TSWriteParams struct {
	Metric    string
	Timestamp int64
	Value     float64
	Tags      map[string]string

	// MaxMetrics is the metric cap a decoded OpTSWrite or OpTSWritePoint
	// carries (see AppendTSMetricCap); zero is unlimited. A batch's cap is
	// the command's, returned by DecodeTSWriteBatch, and EncodeTSWriteBatch
	// does not read this field off its points.
	MaxMetrics uint32

	// CompoundKeys reports that the decoded command carries the compound-keys
	// marker (see AppendTSMetricCap). EncodeTSWriteBatch does not read it.
	CompoundKeys bool
}

// DecodeTSWrite extracts time-series write parameters from a payload.
func DecodeTSWrite(payload []byte) (TSWriteParams, error) {
	if len(payload) < 2 {
		return TSWriteParams{}, &InvalidCommandError{Reason: "ts write: payload too short"}
	}

	off := 0
	metricLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+metricLen > len(payload) {
		return TSWriteParams{}, &InvalidCommandError{Reason: "ts write: metric length exceeds payload"}
	}
	metric := string(payload[off : off+metricLen])
	off += metricLen

	if off+18 > len(payload) {
		return TSWriteParams{}, &InvalidCommandError{Reason: "ts write: missing timestamp/value/tagCount"}
	}
	timestamp := int64(binary.LittleEndian.Uint64(payload[off:]))
	off += 8
	value := math.Float64frombits(binary.LittleEndian.Uint64(payload[off:]))
	off += 8
	tagCount := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2

	tags := make(map[string]string, tagCount)
	for i := 0; i < tagCount; i++ {
		if off+2 > len(payload) {
			return TSWriteParams{}, &InvalidCommandError{Reason: "ts write: truncated tag key length"}
		}
		kLen := int(binary.LittleEndian.Uint16(payload[off:]))
		off += 2
		if off+kLen > len(payload) {
			return TSWriteParams{}, &InvalidCommandError{Reason: "ts write: tag key exceeds payload"}
		}
		k := string(payload[off : off+kLen])
		off += kLen

		if off+2 > len(payload) {
			return TSWriteParams{}, &InvalidCommandError{Reason: "ts write: truncated tag value length"}
		}
		vLen := int(binary.LittleEndian.Uint16(payload[off:]))
		off += 2
		if off+vLen > len(payload) {
			return TSWriteParams{}, &InvalidCommandError{Reason: "ts write: tag value exceeds payload"}
		}
		v := string(payload[off : off+vLen])
		off += vLen

		tags[k] = v
	}

	maxMetrics, compoundKeys, err := decodeTSWriteTrailer(payload[off:], "ts write")
	if err != nil {
		return TSWriteParams{}, err
	}

	return TSWriteParams{
		Metric:       metric,
		Timestamp:    timestamp,
		Value:        value,
		Tags:         tags,
		MaxMetrics:   maxMetrics,
		CompoundKeys: compoundKeys,
	}, nil
}

// DecodedOp holds the decoded fields of a single operation.
type DecodedOp struct {
	Type     byte
	Key      []byte
	Value    []byte
	RangeEnd []byte
	LeaseID  int64
	// Flags are the op's flags (OpFlagPrevKV) in an extended transaction
	// (CmdFlagTxnExtended), 0 otherwise.
	Flags byte
	// Read are the ReadOptions of an op flagged OpFlagReadOptions, the
	// zero value otherwise.
	Read ReadOptions
	// Txn is the nested transaction of an OpMVCCTxn in an extended
	// transaction, nil otherwise.
	Txn *DecodedTransaction
}

// DecodeOp decodes a single operation from its binary representation.
func DecodeOp(data []byte) (DecodedOp, int, error) {
	if len(data) < 1 {
		return DecodedOp{}, 0, &InvalidCommandError{Reason: "op: data too short"}
	}

	off := 0
	opType := data[off]
	off++

	if off+frameSize > len(data) {
		return DecodedOp{}, 0, &InvalidCommandError{Reason: "op: missing key length"}
	}
	rawKeyLen := binary.LittleEndian.Uint32(data[off:])
	off += frameSize
	keyLen, err := decodeLen(rawKeyLen, len(data)-off, "op: key exceeds data")
	if err != nil {
		return DecodedOp{}, 0, err
	}
	key := data[off : off+keyLen]
	off += keyLen

	if off+frameSize > len(data) {
		return DecodedOp{}, 0, &InvalidCommandError{Reason: "op: missing value length"}
	}
	rawValLen := binary.LittleEndian.Uint32(data[off:])
	off += frameSize
	valLen, err := decodeLen(rawValLen, len(data)-off, "op: value exceeds data")
	if err != nil {
		return DecodedOp{}, 0, err
	}
	value := data[off : off+valLen]
	off += valLen

	if off+frameSize > len(data) {
		return DecodedOp{}, 0, &InvalidCommandError{Reason: "op: missing range end length"}
	}
	rawRangeEndLen := binary.LittleEndian.Uint32(data[off:])
	off += frameSize
	reLen, err := decodeLen(rawRangeEndLen, len(data)-off, "op: range end exceeds data")
	if err != nil {
		return DecodedOp{}, 0, err
	}
	rangeEnd := data[off : off+reLen]
	off += reLen

	if off+8 > len(data) {
		return DecodedOp{}, 0, &InvalidCommandError{Reason: "op: missing lease ID"}
	}
	leaseID := int64(binary.LittleEndian.Uint64(data[off:]))
	off += 8

	return DecodedOp{
		Type:     opType,
		Key:      key,
		Value:    value,
		RangeEnd: rangeEnd,
		LeaseID:  leaseID,
	}, off, nil
}

// DecodedCompare holds the decoded fields of a transaction compare.
type DecodedCompare struct {
	Key            []byte
	Target         byte
	Result         byte
	Value          []byte
	Version        int64
	CreateRevision int64
	ModRevision    int64
	// RangeEnd and Lease are an extended transaction's compare extension
	// (EncodeCompareExt): the end of the compared range, nil for one key,
	// and the operand of a CompareTargetLease compare.
	RangeEnd []byte
	Lease    int64
}

// DecodeCompare decodes a single compare from its binary representation.
func DecodeCompare(data []byte) (DecodedCompare, int, error) {
	if len(data) < frameSize {
		return DecodedCompare{}, 0, &InvalidCommandError{Reason: "compare: data too short"}
	}

	off := 0
	rawKeyLen := binary.LittleEndian.Uint32(data[off:])
	off += frameSize
	keyLen, err := decodeLen(rawKeyLen, len(data)-off, "compare: key exceeds data")
	if err != nil {
		return DecodedCompare{}, 0, err
	}
	key := data[off : off+keyLen]
	off += keyLen

	if off+2 > len(data) {
		return DecodedCompare{}, 0, &InvalidCommandError{Reason: "compare: missing target/result"}
	}
	target := data[off]
	off++
	result := data[off]
	off++

	if off+frameSize > len(data) {
		return DecodedCompare{}, 0, &InvalidCommandError{Reason: "compare: missing value length"}
	}
	rawValLen := binary.LittleEndian.Uint32(data[off:])
	off += frameSize
	valLen, err := decodeLen(rawValLen, len(data)-off, "compare: value exceeds data")
	if err != nil {
		return DecodedCompare{}, 0, err
	}
	value := data[off : off+valLen]
	off += valLen

	if off+24 > len(data) {
		return DecodedCompare{}, 0, &InvalidCommandError{Reason: "compare: missing version/revisions"}
	}
	version := int64(binary.LittleEndian.Uint64(data[off:]))
	off += 8
	createRev := int64(binary.LittleEndian.Uint64(data[off:]))
	off += 8
	modRev := int64(binary.LittleEndian.Uint64(data[off:]))
	off += 8

	return DecodedCompare{
		Key:            key,
		Target:         target,
		Result:         result,
		Value:          value,
		Version:        version,
		CreateRevision: createRev,
		ModRevision:    modRev,
	}, off, nil
}

// DecodedTransaction holds decoded transaction components.
type DecodedTransaction struct {
	Compares   []DecodedCompare
	SuccessOps []DecodedOp
	FailureOps []DecodedOp
	// Flags is the command's flag trailer (CmdFlag*), 0 when the command
	// carries none, as every command an older binary proposed does.
	Flags byte
}

// maxPrealloc bounds how many elements a decoder will reserve capacity for up
// front. Element counts are read from the payload before the corresponding
// bytes have been shown to exist, and with a 4-byte count field a corrupt or
// hostile header can name billions of elements. Reserving min(count,
// maxPrealloc) keeps the common case allocation-efficient while ensuring a bad
// count costs a bounded allocation rather than an out-of-memory kill; append
// grows the slice normally for genuinely large payloads.
const maxPrealloc = 1024

// preallocSize returns the capacity to reserve for a decoded element count.
// decodeCount reads a frameSize-byte element count and refuses one the payload
// cannot possibly hold.
//
// The conversion is the point. `int(uint32)` is lossless only where int is 64
// bits; where it is 32, a count past MaxInt32 converts NEGATIVE, every
// `for i := 0; i < count` below is skipped, and a hostile frame like
// `ff ff ff ff` decodes as an EMPTY command with a nil error. That is
// fail-open deserialization on the apply path, and it decodes differently on
// different architectures from the same bytes — which a replicated state
// machine cannot tolerate (go-qrdb#52, #73).
//
// The payload bound is the stronger half and is not about width at all: every
// element carries at least its own frameSize length prefix, so a count larger
// than the remaining bytes can frame is a lie whatever the platform. It
// rejects 0x7fffffff on a 64-bit build too, where the conversion is harmless
// and the count is still impossible.
func decodeCount(raw uint32, remaining int, what string) (int, error) {
	if uint64(raw) > uint64(math.MaxInt) {
		return 0, &InvalidCommandError{Reason: what + ": count is not representable"}
	}
	n := int(raw)
	if remaining < 0 || n > remaining/frameSize {
		return 0, &InvalidCommandError{Reason: what + ": count exceeds payload"}
	}
	return n, nil
}

// decodeLen reads a frameSize-byte element length and refuses one the
// remaining bytes cannot hold. The bound is compared in uint64 rather than as
// off+n, which is what makes it correct on 32-bit builds: there int(raw) is
// large enough that the caller's offset arithmetic overflows — a length of
// 0x7fffffff makes off+n negative, so a naive bounds check passes and the
// slice expression panics. remaining is the count of bytes after the length
// field, so a returned n is always a valid slice bound.
func decodeLen(raw uint32, remaining int, reason string) (int, error) {
	if remaining < 0 || uint64(raw) > uint64(remaining) {
		return 0, &InvalidCommandError{Reason: reason}
	}
	return int(raw), nil
}

func preallocSize(count int) int {
	if count < 0 || count > maxPrealloc {
		return maxPrealloc
	}
	return count
}

// DecodeTransaction decodes a full transaction payload.
func DecodeTransaction(payload []byte) (DecodedTransaction, error) {
	return decodeTransaction(payload, 0, 0)
}

// decodeTransaction decodes a transaction payload. At depth 0 it is an
// entry's payload, ending in the entry's flag trailer; deeper, it is a nested
// transaction's (EncodeNestedTxn), which carries no trailer and is applied
// under inherited, its entry's flags.
func decodeTransaction(payload []byte, inherited byte, depth int) (DecodedTransaction, error) {
	off := 0

	if off+frameSize > len(payload) {
		return DecodedTransaction{}, &InvalidCommandError{Reason: "txn: missing compare count"}
	}
	compareCount, err := decodeCount(binary.LittleEndian.Uint32(payload[off:]),
		len(payload)-off-frameSize, "txn: compare")
	if err != nil {
		return DecodedTransaction{}, err
	}
	off += frameSize

	compares := make([]DecodedCompare, 0, preallocSize(compareCount))
	compareRests := make([][]byte, 0, preallocSize(compareCount))
	for i := 0; i < compareCount; i++ {
		if off+frameSize > len(payload) {
			return DecodedTransaction{}, &InvalidCommandError{Reason: "txn: truncated compare length"}
		}
		rawLen := binary.LittleEndian.Uint32(payload[off:])
		off += frameSize
		cLen, lerr := decodeLen(rawLen, len(payload)-off, "txn: compare exceeds payload")
		if lerr != nil {
			return DecodedTransaction{}, lerr
		}
		frame := payload[off : off+cLen]
		c, used, err := DecodeCompare(frame)
		if err != nil {
			return DecodedTransaction{}, err
		}
		compares = append(compares, c)
		compareRests = append(compareRests, frame[used:])
		off += cLen
	}

	decodeOps := func(label string) ([]DecodedOp, [][]byte, error) {
		if off+frameSize > len(payload) {
			return nil, nil, &InvalidCommandError{Reason: "txn: missing " + label + " count"}
		}
		count, cerr := decodeCount(binary.LittleEndian.Uint32(payload[off:]),
			len(payload)-off-frameSize, "txn: "+label)
		if cerr != nil {
			return nil, nil, cerr
		}
		off += frameSize
		ops := make([]DecodedOp, 0, preallocSize(count))
		rests := make([][]byte, 0, preallocSize(count))
		for i := 0; i < count; i++ {
			if off+frameSize > len(payload) {
				return nil, nil, &InvalidCommandError{Reason: "txn: truncated " + label + " op length"}
			}
			rawLen := binary.LittleEndian.Uint32(payload[off:])
			off += frameSize
			oLen, lerr := decodeLen(rawLen, len(payload)-off, "txn: "+label+" op exceeds payload")
			if lerr != nil {
				return nil, nil, lerr
			}
			frame := payload[off : off+oLen]
			op, used, err := DecodeOp(frame)
			if err != nil {
				return nil, nil, err
			}
			ops = append(ops, op)
			rests = append(rests, frame[used:])
			off += oLen
		}
		return ops, rests, nil
	}

	successOps, successRests, err := decodeOps("success")
	if err != nil {
		return DecodedTransaction{}, err
	}

	failureOps, failureRests, err := decodeOps("failure")
	if err != nil {
		return DecodedTransaction{}, err
	}

	flags := inherited
	if depth == 0 {
		if flags, err = decodeFlagTrailer(payload[off:], "txn"); err != nil {
			return DecodedTransaction{}, err
		}
	} else if off != len(payload) {
		return DecodedTransaction{}, &InvalidCommandError{Reason: "txn: trailing bytes after nested transaction"}
	}

	dt := DecodedTransaction{
		Compares:   compares,
		SuccessOps: successOps,
		FailureOps: failureOps,
		Flags:      flags,
	}
	// Only an extended transaction reads the frames' extensions; any other
	// ignores what follows a frame's fields, as it always has.
	if flags&CmdFlagTxnExtended != 0 {
		if err := applyTxnExt(&dt, compareRests, successRests, failureRests, depth); err != nil {
			return DecodedTransaction{}, err
		}
	}
	return dt, nil
}

// decodeFlagTrailer reads the optional one-byte flag trailer after a
// transaction's failure ops or a batch's last op: no bytes is flags 0, one
// byte is the flags, and anything longer is not a command any encoder writes.
func decodeFlagTrailer(rest []byte, label string) (byte, error) {
	switch len(rest) {
	case 0:
		return 0, nil
	case 1:
		return rest[0], nil
	default:
		return 0, &InvalidCommandError{Reason: label + ": trailing bytes after the last op"}
	}
}

// DecodeBatch decodes a batch payload into individual operations.
func DecodeBatch(payload []byte) ([]DecodedOp, error) {
	ops, _, err := DecodeBatchFlags(payload)
	return ops, err
}

// DecodeBatchFlags decodes a batch payload as DecodeBatch does and returns the
// command's flag trailer (CmdFlag*), 0 when it carries none.
func DecodeBatchFlags(payload []byte) ([]DecodedOp, byte, error) {
	if len(payload) < frameSize {
		return nil, 0, &InvalidCommandError{Reason: "batch: payload too short"}
	}

	off := 0
	opCount, err := decodeCount(binary.LittleEndian.Uint32(payload[off:]),
		len(payload)-off-frameSize, "batch: op")
	if err != nil {
		return nil, 0, err
	}
	off += frameSize

	ops := make([]DecodedOp, 0, preallocSize(opCount))
	for i := 0; i < opCount; i++ {
		if off+frameSize > len(payload) {
			return nil, 0, &InvalidCommandError{Reason: "batch: truncated op length"}
		}
		rawLen := binary.LittleEndian.Uint32(payload[off:])
		off += frameSize
		oLen, lerr := decodeLen(rawLen, len(payload)-off, "batch: op exceeds payload")
		if lerr != nil {
			return nil, 0, lerr
		}
		op, _, err := DecodeOp(payload[off : off+oLen])
		if err != nil {
			return nil, 0, err
		}
		ops = append(ops, op)
		off += oLen
	}

	flags, err := decodeFlagTrailer(payload[off:], "batch")
	if err != nil {
		return nil, 0, err
	}
	return ops, flags, nil
}

// ---------------------------------------------------------------------------
// Time-series extended encode/decode
// ---------------------------------------------------------------------------

// EncodeTSWritePoint creates a binary Time-Series WritePoint command.
// The on-wire format is identical to EncodeTSWrite but uses a distinct
// opcode so the state machine can validate before persisting.
func EncodeTSWritePoint(metric string, timestamp int64, value float64, tags map[string]string) ([]byte, error) {
	buf, err := EncodeTSWrite(metric, timestamp, value, tags)
	if err != nil {
		return nil, err
	}
	buf[0] = OpTSWritePoint
	return buf, nil
}

// TSDeleteParams holds decoded parameters for a time-series delete.
type TSDeleteParams struct {
	Metric  string
	StartNs int64
	EndNs   int64
	Tags    map[string]string
}

// EncodeTSDeleteSeries creates a binary Time-Series DeleteSeries command.
// Format: [op:1][metricLen:2 LE][metric][startNs:8 LE][endNs:8 LE][tagCount:2 LE][tags...][compoundKeys:1, optional].
//
// startNs and endNs are both included in the range.
//
// compoundKeys, when true, appends the compound-keys marker: a replica then
// works on the compound keys and deletes points of metric only. Both bounds
// are taken as they are, 0 included: a caller without a start passes
// math.MinInt64 and one without an end math.MaxInt64. Without the marker the
// command has the bytes, and the effect, it had before the marker existed: a
// startNs of 0 is 1970 and an endNs of 0 is no end. A binary from before the marker ignores it
// and applies the old rules, so a proposer sets it only once every replica of
// the group supports the timeseries-compound-keys feature.
func EncodeTSDeleteSeries(metric string, startNs, endNs int64, tags map[string]string, compoundKeys ...bool) ([]byte, error) {
	metricBytes := []byte(metric)

	// Measure and validate together, before anything is allocated.
	if err := checkUint16Len(len(metricBytes), "metric"); err != nil {
		return nil, err
	}
	tagsSize, err := tagBlockSize(tags)
	if err != nil {
		return nil, err
	}

	size, err := tsMetricFrameSize(len(metricBytes), tagsSize)
	if err != nil {
		return nil, err
	}

	buf := make([]byte, size)
	off := 0

	buf[off] = OpTSDeleteSeries
	off++

	if err := putUint16Len(buf[off:], len(metricBytes), "metric"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], metricBytes)
	off += len(metricBytes)

	binary.LittleEndian.PutUint64(buf[off:], uint64(startNs))
	off += 8

	binary.LittleEndian.PutUint64(buf[off:], uint64(endNs))
	off += 8

	if err := putUint16Len(buf[off:], len(tags), "tag count"); err != nil {
		return nil, err
	}
	off += 2

	for k, v := range tags {
		if err := putUint16Len(buf[off:], len(k), "tag key"); err != nil {
			return nil, err
		}
		off += 2
		copy(buf[off:], k)
		off += len(k)

		if err := putUint16Len(buf[off:], len(v), "tag value"); err != nil {
			return nil, err
		}
		off += 2
		copy(buf[off:], v)
		off += len(v)
	}

	return appendTSCompoundKeys(buf, compoundKeys), nil
}

// tsCompoundKeysMarker is the value of the one trailing byte that marks a
// time-series write, delete or retention command as one for the compound keys.
const tsCompoundKeysMarker = 1

// appendTSCompoundKeys appends the compound-keys marker to cmd when the
// encoder's optional argument asks for it.
func appendTSCompoundKeys(cmd []byte, compoundKeys []bool) []byte {
	if len(compoundKeys) > 0 && compoundKeys[0] {
		return append(cmd, tsCompoundKeysMarker)
	}
	return cmd
}

// decodeTSCompoundKeys reads the compound-keys marker trailing a time-series
// command: none, or exactly the one marker byte.
func decodeTSCompoundKeys(rest []byte, op string) (bool, error) {
	switch {
	case len(rest) == 0:
		return false, nil
	case len(rest) == 1 && rest[0] == tsCompoundKeysMarker:
		return true, nil
	default:
		return false, &InvalidCommandError{Reason: op + ": malformed compound-keys marker"}
	}
}

// DecodeTSDeleteSeries decodes a Time-Series DeleteSeries payload.
// compoundKeys reports whether it carries the compound-keys marker (see
// EncodeTSDeleteSeries).
func DecodeTSDeleteSeries(payload []byte) (params TSDeleteParams, compoundKeys bool, err error) {
	if len(payload) < 2 {
		return TSDeleteParams{}, false, &InvalidCommandError{Reason: "ts delete: payload too short"}
	}

	off := 0
	metricLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+metricLen > len(payload) {
		return TSDeleteParams{}, false, &InvalidCommandError{Reason: "ts delete: metric length exceeds payload"}
	}
	metric := string(payload[off : off+metricLen])
	off += metricLen

	if off+18 > len(payload) {
		return TSDeleteParams{}, false, &InvalidCommandError{Reason: "ts delete: missing startNs/endNs/tagCount"}
	}

	startNs := int64(binary.LittleEndian.Uint64(payload[off:]))
	off += 8

	endNs := int64(binary.LittleEndian.Uint64(payload[off:]))
	off += 8

	tagCount := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2

	tags := make(map[string]string, tagCount)
	for i := 0; i < tagCount; i++ {
		if off+2 > len(payload) {
			return TSDeleteParams{}, false, &InvalidCommandError{Reason: "ts delete: truncated tag key length"}
		}
		kLen := int(binary.LittleEndian.Uint16(payload[off:]))
		off += 2
		if off+kLen > len(payload) {
			return TSDeleteParams{}, false, &InvalidCommandError{Reason: "ts delete: tag key exceeds payload"}
		}
		k := string(payload[off : off+kLen])
		off += kLen

		if off+2 > len(payload) {
			return TSDeleteParams{}, false, &InvalidCommandError{Reason: "ts delete: truncated tag value length"}
		}
		vLen := int(binary.LittleEndian.Uint16(payload[off:]))
		off += 2
		if off+vLen > len(payload) {
			return TSDeleteParams{}, false, &InvalidCommandError{Reason: "ts delete: tag value exceeds payload"}
		}
		v := string(payload[off : off+vLen])
		off += vLen

		tags[k] = v
	}

	compoundKeys, err = decodeTSCompoundKeys(payload[off:], "ts delete")
	if err != nil {
		return TSDeleteParams{}, false, err
	}
	return TSDeleteParams{
		Metric:  metric,
		StartNs: startNs,
		EndNs:   endNs,
		Tags:    tags,
	}, compoundKeys, nil
}

// TSRetentionParams holds decoded parameters for a time-series retention policy.
type TSRetentionParams struct {
	Metric       string
	DurationNs   int64
	ResolutionNs int64
	Aggregation  byte
}

// EncodeTSSetRetention creates a binary Time-Series SetRetention command.
// Format: [op:1][metricLen:2 LE][metric][durationNs:8 LE][resolutionNs:8 LE][aggregation:1].
func EncodeTSSetRetention(metric string, durationNs, resolutionNs int64, aggregation byte) ([]byte, error) {
	metricBytes := []byte(metric)
	size := headerSize + 2 + len(metricBytes) + 8 + 8 + 1

	if err := checkUint16Len(len(metricBytes), "metric"); err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	off := 0

	buf[off] = OpTSSetRetention
	off++

	if err := putUint16Len(buf[off:], len(metricBytes), "metric"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], metricBytes)
	off += len(metricBytes)

	binary.LittleEndian.PutUint64(buf[off:], uint64(durationNs))
	off += 8

	binary.LittleEndian.PutUint64(buf[off:], uint64(resolutionNs))
	off += 8

	buf[off] = aggregation

	return buf, nil
}

// DecodeTSSetRetention decodes a Time-Series SetRetention payload.
func DecodeTSSetRetention(payload []byte) (TSRetentionParams, error) {
	if len(payload) < 2 {
		return TSRetentionParams{}, &InvalidCommandError{Reason: "ts set retention: payload too short"}
	}

	off := 0
	metricLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+metricLen > len(payload) {
		return TSRetentionParams{}, &InvalidCommandError{Reason: "ts set retention: metric length exceeds payload"}
	}
	metric := string(payload[off : off+metricLen])
	off += metricLen

	if off+17 > len(payload) {
		return TSRetentionParams{}, &InvalidCommandError{Reason: "ts set retention: missing duration/resolution/aggregation"}
	}

	durationNs := int64(binary.LittleEndian.Uint64(payload[off:]))
	off += 8

	resolutionNs := int64(binary.LittleEndian.Uint64(payload[off:]))
	off += 8

	aggregation := payload[off]

	return TSRetentionParams{
		Metric:       metric,
		DurationNs:   durationNs,
		ResolutionNs: resolutionNs,
		Aggregation:  aggregation,
	}, nil
}

// TSApplyRetentionParams holds decoded parameters for a time-series
// retention sweep.
type TSApplyRetentionParams struct {
	Metric   string
	CutoffNs int64
}

// EncodeTSApplyRetention creates a binary Time-Series ApplyRetention
// command. Format:
// [op:1][metricLen:2 LE][metric][cutoffNs:8 LE][compoundKeys:1, optional]. cutoffNs
// is computed by the proposing leader's clock, never a replica's own
// clock, so every replica deletes the identical set of points (see
// docs/time-series/engineering.md "Retention enforcement").
//
// compoundKeys, when true, appends the compound-keys marker as
// EncodeTSDeleteSeries does: a replica then works on the compound keys and
// deletes, and counts towards the per-command bound, points of metric only.
func EncodeTSApplyRetention(metric string, cutoffNs int64, compoundKeys ...bool) ([]byte, error) {
	metricBytes := []byte(metric)
	if err := checkUint16Len(len(metricBytes), "metric"); err != nil {
		return nil, err
	}
	size := headerSize + 2 + len(metricBytes) + 8

	buf := make([]byte, size)
	off := 0

	buf[off] = OpTSApplyRetention
	off++

	if err := putUint16Len(buf[off:], len(metricBytes), "metric"); err != nil {
		return nil, err
	}
	off += 2
	copy(buf[off:], metricBytes)
	off += len(metricBytes)

	binary.LittleEndian.PutUint64(buf[off:], uint64(cutoffNs))

	return appendTSCompoundKeys(buf, compoundKeys), nil
}

// DecodeTSApplyRetention decodes a Time-Series ApplyRetention payload.
// compoundKeys reports whether it carries the compound-keys marker (see
// EncodeTSApplyRetention).
func DecodeTSApplyRetention(payload []byte) (params TSApplyRetentionParams, compoundKeys bool, err error) {
	if len(payload) < 2 {
		return TSApplyRetentionParams{}, false, &InvalidCommandError{Reason: "ts apply retention: payload too short"}
	}

	off := 0
	metricLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+metricLen > len(payload) {
		return TSApplyRetentionParams{}, false, &InvalidCommandError{Reason: "ts apply retention: metric length exceeds payload"}
	}
	metric := string(payload[off : off+metricLen])
	off += metricLen

	if off+8 > len(payload) {
		return TSApplyRetentionParams{}, false, &InvalidCommandError{Reason: "ts apply retention: missing cutoffNs"}
	}
	cutoffNs := int64(binary.LittleEndian.Uint64(payload[off:]))
	off += 8

	compoundKeys, err = decodeTSCompoundKeys(payload[off:], "ts apply retention")
	if err != nil {
		return TSApplyRetentionParams{}, false, err
	}
	return TSApplyRetentionParams{
		Metric:   metric,
		CutoffNs: cutoffNs,
	}, compoundKeys, nil
}

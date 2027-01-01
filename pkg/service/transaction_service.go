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
	"bytes"
	"context"
	"fmt"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// TransactionServicer provides atomic compare-and-swap transactions over
// the MVCC key-value store. A transaction evaluates a set of preconditions
// (compares) and atomically executes the success operations when all pass,
// or the failure operations when any fail.
type TransactionServicer interface {
	// Execute atomically evaluates compares and executes the
	// corresponding operation set. When all compares succeed, successOps
	// are applied; otherwise failureOps are applied. Both sets are
	// executed atomically within a single MVCC revision.
	Execute(ctx context.Context, compares []Compare, successOps, failureOps []Op) (*TransactionResponse, error)

	// ExecuteWithMode atomically evaluates compares and executes the
	// corresponding operation set with the specified write durability.
	// When all compares succeed, successOps are applied; otherwise
	// failureOps are applied.
	ExecuteWithMode(ctx context.Context, compares []Compare, successOps, failureOps []Op, mode writemode.Mode) (*TransactionResponse, error)

	// ExecuteEntity atomically evaluates entity-typed compares and
	// executes the corresponding entity-typed operation set. Entity
	// keys are constructed from the EntityType and ID fields. When all
	// compares succeed, the success operations are applied; otherwise
	// the failure operations are applied.
	ExecuteEntity(ctx context.Context, req *TransactionEntityRequest) (*TransactionEntityResponse, error)
}

// TransactionService implements TransactionServicer backed by a QuicRaft host
// running an MVCCStateMachine.
type TransactionService struct {
	host    Host
	shardID uint64
	sqlData sqlDataRecord
}

// NewTransactionService creates a new TransactionServicer that operates on the
// specified shard. The shard must be running an MVCCStateMachine for
// transaction operations to succeed.
func NewTransactionService(host Host, shardID uint64) TransactionServicer {
	return &TransactionService{
		host:    host,
		shardID: shardID,
	}
}

// Execute atomically evaluates compares and executes the corresponding
// operation set through Raft consensus. When all compares succeed, successOps
// are applied; otherwise failureOps are applied.
func (s *TransactionService) Execute(ctx context.Context, compares []Compare, successOps, failureOps []Op) (*TransactionResponse, error) {
	if depth := txnDepth(successOps, failureOps); depth > protocol.MaxTxnDepth {
		return nil, &EncodeRequestError{Err: &transactionDepthError{Depth: depth, Max: protocol.MaxTxnDepth}}
	}
	if err := refuseInvertedRanges(compares, successOps, failureOps); err != nil {
		return nil, err
	}
	if err := s.refuseInactiveExt(compares, successOps, failureOps); err != nil {
		return nil, err
	}
	if err := s.refuseInactiveReads(successOps, failureOps); err != nil {
		return nil, err
	}
	return s.proposeTransaction(compares, successOps, failureOps, true, func(cmd []byte) (sm.Result, error) {
		return propose(ctx, s.host, s.shardID, cmd)
	})
}

// ExecuteWithMode atomically evaluates compares and executes the
// corresponding operation set with the specified write durability through
// Raft consensus. When all compares succeed, successOps are applied;
// otherwise failureOps are applied.
func (s *TransactionService) ExecuteWithMode(ctx context.Context, compares []Compare, successOps, failureOps []Op, mode writemode.Mode) (*TransactionResponse, error) {
	if depth := txnDepth(successOps, failureOps); depth > protocol.MaxTxnDepth {
		return nil, &EncodeRequestError{Err: &transactionDepthError{Depth: depth, Max: protocol.MaxTxnDepth}}
	}
	if err := refuseInvertedRanges(compares, successOps, failureOps); err != nil {
		return nil, err
	}
	if err := s.refuseInactiveExt(compares, successOps, failureOps); err != nil {
		return nil, err
	}
	if err := s.refuseInactiveReads(successOps, failureOps); err != nil {
		return nil, err
	}
	// A WALDurable write returns before the state machine has answered, so it
	// cannot tell which branch ran.
	return s.proposeTransaction(compares, successOps, failureOps, mode != writemode.WALDurable, func(cmd []byte) (sm.Result, error) {
		return proposeWithMode(ctx, s.host, s.shardID, cmd, mode)
	})
}

// proposeTransaction encodes the transaction, asks for SQL data if a branch
// that can run stores some, and proposes it with send. answers reports whether
// send returns the state machine's answer; without one, a branch that may run
// counts as one that does.
func (s *TransactionService) proposeTransaction(compares []Compare, successOps, failureOps []Op, answers bool, send func(cmd []byte) (sm.Result, error)) (*TransactionResponse, error) {
	cmd, err := s.encodeTransactionCommand(compares, successOps, failureOps)
	if err != nil {
		return nil, &EncodeRequestError{Err: err}
	}
	var decided *TransactionResponse
	sqlSuccess, sqlFailure := writesSQLData(successOps), writesSQLData(failureOps)
	var decide func() (bool, error)
	if answers {
		decide = func() (bool, error) {
			success, failure := successOps, failureOps
			if sqlSuccess {
				success = nil
			} else {
				failure = nil
			}
			cmd, err := s.encodeTransactionCommand(compares, success, failure)
			if err != nil {
				return false, &EncodeRequestError{Err: err}
			}
			if decided, err = s.runTransaction(cmd, success, failure, send); err != nil {
				return false, err
			}
			return decided.Succeeded, nil
		}
	}
	if propose, err := s.sqlData.admitBranches(s.host, s.shardID, len(compares) > 0, sqlSuccess, sqlFailure, decide); err != nil {
		return nil, err
	} else if !propose {
		return decided, nil
	}
	return s.runTransaction(cmd, successOps, failureOps, send)
}

// runTransaction proposes cmd, the transaction of successOps and failureOps,
// with send and answers with what it did.
func (s *TransactionService) runTransaction(cmd []byte, successOps, failureOps []Op, send func(cmd []byte) (sm.Result, error)) (*TransactionResponse, error) {
	result, err := send(cmd)
	if err != nil {
		return nil, translateProposeError(err)
	}
	// A state-machine-encoded application error (e.g. a unique-index violation
	// that rejected the transaction without stalling consensus) must be
	// surfaced before the result.Data success flag is interpreted.
	if resultErr := checkResultError(result); resultErr != nil {
		return nil, resultErr
	}
	return s.buildTransactionResponse(result, successOps, failureOps)
}

// encodeTransactionCommand encodes compares, success ops, and failure ops
// into a single transaction command for Raft proposal. Returns an error,
// without proposing anything, if any success or failure operation is not a
// supported transaction op type (see UnsupportedTransactionOpError).
func (s *TransactionService) encodeTransactionCommand(compares []Compare, successOps, failureOps []Op) ([]byte, error) {
	ext := s.extended(compares, successOps, failureOps)
	encodedCompares, encodedSuccess, encodedFailure, err := encodeTxnParts(compares, successOps, failureOps, ext)
	if err != nil {
		return nil, err
	}
	flags := uniqueCheckFlags(s.host, s.shardID)
	if ext {
		flags |= protocol.CmdFlagTxnExtended
	}
	return protocol.EncodeTransactionFlags(encodedCompares, encodedSuccess, encodedFailure, flags)
}

// transactionDepthError reports a transaction that nests deeper than one
// entry may carry (protocol.MaxTxnDepth). It is refused before proposal: the
// decoder refuses such an entry at apply time, which would stop the group.
type transactionDepthError struct {
	// Depth is how deep the request nests; Max is the bound.
	Depth, Max int
}

func (e *transactionDepthError) Error() string {
	return fmt.Sprintf("transaction nests %d levels deep, at most %d", e.Depth, e.Max)
}

// txnDepth is how many levels of nested transactions the branches hold: 0
// for none. It looks no deeper than protocol.MaxTxnDepth+1 levels, so a
// hostile request costs a bounded stack.
func txnDepth(opSets ...[]Op) int {
	return txnDepthUpTo(protocol.MaxTxnDepth+1, opSets...)
}

func txnDepthUpTo(limit int, opSets ...[]Op) int {
	deepest := 0
	for _, ops := range opSets {
		for _, op := range ops {
			if op.Type != OpTxn || op.Txn == nil {
				continue
			}
			d := 1
			if limit > 1 {
				d += txnDepthUpTo(limit-1, op.Txn.Success, op.Txn.Failure)
			}
			deepest = max(deepest, d)
		}
	}
	return deepest
}

// uniqueCheckFlags returns the flag trailer an OpTransaction or OpBatch
// proposed to shardID carries: protocol.CmdFlagOrderedUnique, so apply checks
// unique indexes in op order, unless host gates features and
// featuregate.OrderedUniqueCheck is not enabled for the group. Until it is,
// the command is encoded without the trailer, exactly as an older binary
// encodes it, and every replica applies the legacy check (an older binary
// ignores the trailer, so a flagged command would diverge the group). A host
// that gates nothing (standalone, embedded) has one binary and gets the flag
// at once.
func uniqueCheckFlags(host Host, shardID uint64) byte {
	if gated, ok := host.(FeatureGatedHost); ok && !gated.FeatureEnabled(shardID, featuregate.OrderedUniqueCheck) {
		return 0
	}
	return protocol.CmdFlagOrderedUnique
}

// buildTransactionResponse constructs a TransactionResponse from the Raft
// proposal result and the original operation sets.
func (s *TransactionService) buildTransactionResponse(result sm.Result, successOps, failureOps []Op) (*TransactionResponse, error) {
	// An extended transaction answers every op (protocol.EncodeTxnResult).
	if protocol.IsTxnResult(result.Data) {
		r, err := protocol.DecodeTxnResult(result.Data)
		if err != nil {
			return nil, &TransactionResultError{Err: err}
		}
		return txnResponse(r, successOps, failureOps, int64(result.Value))
	}
	// Parse result: Value = revision, Data = the succeeded flag and, when the
	// executed branch read, one answer per op (protocol.EncodeTransactionResult).
	succeeded, reads, err := protocol.DecodeTransactionResult(result.Data)
	if err != nil {
		return nil, &TransactionResultError{Err: err}
	}
	revision := int64(result.Value)

	// Build per-operation responses for the executed branch.
	var executedOps []Op
	if succeeded {
		executedOps = successOps
	} else {
		executedOps = failureOps
	}
	if (reads != nil || hasReadOp(executedOps, nil)) && len(reads) != len(executedOps) {
		return nil, &TransactionResultError{Err: &TransactionResultShapeError{Ops: len(executedOps), Answers: len(reads)}}
	}

	responses := make([]OpResponse, len(executedOps))
	for i := range executedOps {
		responses[i] = OpResponse{Succeeded: true}
		if reads != nil {
			responses[i].Kvs = reads[i].Kvs
			responses[i].Count = reads[i].Count
		}
	}

	return &TransactionResponse{
		Succeeded: succeeded,
		Revision:  revision,
		Responses: responses,
	}, nil
}

// txnResponse maps an extended transaction's apply result onto the ops of the
// branch it ran, nested transactions included. Every level answers at the
// entry's revision.
func txnResponse(r *protocol.TxnResult, successOps, failureOps []Op, revision int64) (*TransactionResponse, error) {
	executedOps := failureOps
	if r.Succeeded {
		executedOps = successOps
	}
	if len(r.Ops) != len(executedOps) {
		return nil, &TransactionResultError{Err: &TransactionResultShapeError{Ops: len(executedOps), Answers: len(r.Ops)}}
	}
	responses := make([]OpResponse, len(executedOps))
	for i, op := range executedOps {
		answer := r.Ops[i]
		responses[i] = OpResponse{
			Succeeded: true,
			Kvs:       answer.Kvs,
			Count:     answer.Count,
			Deleted:   answer.Deleted,
			PrevKvs:   answer.PrevKvs,
		}
		if op.Type == OpDelete {
			// A delete's count is the value bytes it removed.
			responses[i].Count, responses[i].DeletedBytes = 0, answer.Count
		}
		if op.Type != OpTxn {
			continue
		}
		if answer.Txn == nil || op.Txn == nil {
			return nil, &TransactionResultError{Err: &TransactionResultShapeError{Ops: len(executedOps), Answers: len(r.Ops)}}
		}
		nested, err := txnResponse(answer.Txn, op.Txn.Success, op.Txn.Failure, revision)
		if err != nil {
			return nil, err
		}
		responses[i].Txn = nested
	}
	return &TransactionResponse{Succeeded: r.Succeeded, Revision: revision, Responses: responses, DeletedCounted: true}, nil
}

// refuseInactiveReads refuses a transaction holding a read until every
// replica of the shard can answer one (featuregate.TransactionReads): a
// replica built before reads would refuse the op its peers answered.
func (s *TransactionService) refuseInactiveReads(successOps, failureOps []Op) error {
	if !hasReadOp(successOps, failureOps) {
		return nil
	}
	if gated, ok := s.host.(FeatureGatedHost); ok && !gated.FeatureEnabled(s.shardID, featuregate.TransactionReads) {
		// Refused before anything is proposed: nothing was stored, so a
		// quota wrapper gives back the bytes it reserved for the writes.
		return markNotStored(&feature.NotActiveError{Feature: featuregate.TransactionReads, ShardID: s.shardID})
	}
	return nil
}

// ExecuteEntity atomically evaluates entity-typed compares and executes
// the corresponding entity-typed operations through Raft consensus.
// Entity keys are constructed as "{entityType}/{id}".
func (s *TransactionService) ExecuteEntity(ctx context.Context, req *TransactionEntityRequest) (*TransactionEntityResponse, error) {
	if req == nil {
		return nil, &EntityEmptyTypeError{}
	}

	// Encode entity compares to raw compares.
	encodedCompares := make([][]byte, len(req.Compares))
	for i, c := range req.Compares {
		if c.EntityType == "" {
			return nil, &EntityEmptyTypeError{}
		}
		if c.ID == "" {
			return nil, &EntityEmptyIDError{EntityType: c.EntityType}
		}
		key := []byte(EntityKey(c.EntityType, c.ID))
		encodedCompare, err := protocol.EncodeCompare(
			key,
			byte(c.Target),
			byte(c.Result),
			c.Value,
			0, // version
			0, // createRevision
			0, // modRevision
		)
		if err != nil {
			return nil, &EncodeRequestError{Err: err}
		}
		encodedCompares[i] = encodedCompare
	}

	// Encode entity success operations.
	encodedSuccess, err := encodeEntityOps(req.Success)
	if err != nil {
		return nil, &EncodeRequestError{Err: err}
	}

	// Encode entity failure operations.
	encodedFailure, err := encodeEntityOps(req.Failure)
	if err != nil {
		return nil, &EncodeRequestError{Err: err}
	}

	shardID := s.shardID
	if req.ShardID != 0 {
		shardID = req.ShardID
	}
	// run proposes the transaction of the two branches and reports whether the
	// compares held.
	run := func(success, failure [][]byte) (bool, error) {
		cmd, err := protocol.EncodeTransactionFlags(encodedCompares, success, failure, uniqueCheckFlags(s.host, shardID))
		if err != nil {
			return false, &EncodeRequestError{Err: err}
		}
		result, err := propose(ctx, s.host, shardID, cmd)
		if err != nil {
			return false, translateProposeError(err)
		}
		// A state-machine-encoded application error (e.g. a unique-index
		// violation that rejected the transaction without stalling consensus)
		// must be surfaced before the result.Data success flag is interpreted.
		if resultErr := checkResultError(result); resultErr != nil {
			return false, resultErr
		}
		// Value = revision, Data[0] = succeeded flag.
		return len(result.Data) > 0 && result.Data[0] == 1, nil
	}

	sqlSuccess, sqlFailure := entityOpsWriteSQLData(req.Success), entityOpsWriteSQLData(req.Failure)
	var succeeded bool
	stores, err := s.sqlData.admitBranches(s.host, shardID, len(req.Compares) > 0, sqlSuccess, sqlFailure, func() (held bool, err error) {
		if sqlSuccess {
			succeeded, err = run(nil, encodedFailure)
		} else {
			succeeded, err = run(encodedSuccess, nil)
		}
		return succeeded, err
	})
	if err != nil {
		return nil, err
	}
	if stores {
		if succeeded, err = run(encodedSuccess, encodedFailure); err != nil {
			return nil, err
		}
	}

	// Build per-operation response data for the executed branch.
	var executedCount int
	if succeeded {
		executedCount = len(req.Success)
	} else {
		executedCount = len(req.Failure)
	}

	responses := make([][]byte, executedCount)

	return &TransactionEntityResponse{
		Succeeded: succeeded,
		Responses: responses,
	}, nil
}

// encodeEntityOps validates and encodes a slice of TransactionEntityOp
// into binary protocol representations.
func encodeEntityOps(ops []TransactionEntityOp) ([][]byte, error) {
	encoded := make([][]byte, len(ops))
	for i, op := range ops {
		if op.EntityType == "" {
			return nil, &EntityEmptyTypeError{}
		}
		if op.ID == "" {
			return nil, &EntityEmptyIDError{EntityType: op.EntityType}
		}

		protocolOp, ok := entityOpTypeHandlers[op.Type]
		if !ok {
			return nil, &InvalidEntityOpTypeError{OpType: op.Type}
		}

		key := []byte(EntityKey(op.EntityType, op.ID))
		encodedOp, err := protocol.EncodeOp(protocolOp, key, op.Data, nil, 0)
		if err != nil {
			return nil, err
		}
		encoded[i] = encodedOp
	}
	return encoded, nil
}

// ---------------------------------------------------------------------------
// Op encoding helpers
// ---------------------------------------------------------------------------

// opTypeMap maps service OpType values to protocol op codes. Both reads are
// protocol.OpMVCCRange, whose empty range end is a single-key get, the shape
// of an etcd RangeRequest.
var opTypeMap = map[OpType]byte{
	OpPut:    protocol.OpMVCCPut,
	OpDelete: protocol.OpMVCCDelete,
	OpGet:    protocol.OpMVCCRange,
	OpRange:  protocol.OpMVCCRange,
}

// refuseInvertedRanges refuses, before anything is proposed, a transaction
// read or compare whose range end does not sort after its key: such a get or
// compare names no key range. Nested transactions are checked too.
func refuseInvertedRanges(compares []Compare, successOps, failureOps []Op) error {
	for _, c := range compares {
		if len(c.RangeEnd) > 0 && bytes.Compare(c.RangeEnd, c.Key) <= 0 {
			return &EncodeRequestError{Err: &TransactionCompareRangeEndError{Key: c.Key}}
		}
	}
	for _, ops := range [][]Op{successOps, failureOps} {
		for _, op := range ops {
			switch {
			case op.Type == OpTxn && op.Txn != nil:
				if err := refuseInvertedRanges(op.Txn.Compares, op.Txn.Success, op.Txn.Failure); err != nil {
					return err
				}
			case (op.Type == OpGet || op.Type == OpRange) && len(op.RangeEnd) > 0 && !op.OpenEnd && bytes.Compare(op.RangeEnd, op.Key) <= 0:
				return &EncodeRequestError{Err: &TransactionGetRangeEndError{Key: op.Key}}
			}
		}
	}
	return nil
}

// encodeServiceOp encodes one op outside a transaction branch (batch and
// prefix-move writes). A get there reads exactly its key, so a range end on a
// get is refused.
func encodeServiceOp(op Op) ([]byte, error) {
	if op.Type == OpGet && len(op.RangeEnd) > 0 {
		return nil, &TransactionGetRangeEndError{Key: op.Key}
	}
	return encodeTxnOp(op, false)
}

// encodeTxnOp converts a service.Op of a transaction branch to its binary
// protocol representation. A write is encoded as itself; a read (OpGet,
// OpRange) is encoded as an OpMVCCRange the state machine answers inside the
// same apply, carrying no value or lease. An unmapped OpType -- any future or
// invalid value -- fails closed with UnsupportedTransactionOpError rather
// than silently defaulting to a write, which would otherwise let a caller's
// request corrupt the target key with an empty-value put. With ext set, the
// op may be a nested transaction and may carry the prev_kv flag.
//
// An empty key is refused here, before anything is proposed: no state machine
// can store one, and refusing at the proposer is the early answer to the
// refusal every state machine also makes at apply.
func encodeTxnOp(op Op, ext bool) ([]byte, error) {
	if op.Type == OpTxn {
		if !ext || op.Txn == nil {
			return nil, &UnsupportedTransactionOpError{OpType: op.Type}
		}
		compares, success, failure, err := encodeTxnParts(op.Txn.Compares, op.Txn.Success, op.Txn.Failure, ext)
		if err != nil {
			return nil, err
		}
		return protocol.EncodeNestedTxn(compares, success, failure)
	}
	protocolOp, ok := opTypeMap[op.Type]
	if !ok {
		return nil, &UnsupportedTransactionOpError{OpType: op.Type}
	}
	if len(op.Key) == 0 {
		return nil, &InvalidKeyError{Field: "op"}
	}
	if op.OpenEnd && len(op.RangeEnd) == 0 {
		// An open end is a range: every confinement check reads a range by
		// its range end, so an open end without one is refused.
		return nil, &InvalidKeyError{Field: "open-ended op range end"}
	}
	var (
		encoded []byte
		err     error
	)
	switch op.Type {
	case OpGet, OpRange:
		// A get with a range end reads the range, as OpRange does.
		encoded, err = protocol.EncodeOp(protocolOp, op.Key, nil, op.RangeEnd, 0)
	default:
		encoded, err = protocol.EncodeOp(protocolOp, op.Key, op.Value, op.RangeEnd, op.LeaseID)
	}
	if err != nil || !ext {
		return encoded, err
	}
	var flags byte
	if op.PrevKV {
		flags |= protocol.OpFlagPrevKV
	}
	if ro, ok := readOptionsOf(op); ok {
		// The options ride in the op's value, which a read and a delete
		// otherwise leave empty.
		flags |= protocol.OpFlagReadOptions
		switch op.Type {
		case OpGet, OpRange:
			encoded, err = protocol.EncodeOp(protocolOp, op.Key, protocol.EncodeReadOptions(ro), op.RangeEnd, 0)
		default:
			encoded, err = protocol.EncodeOp(protocolOp, op.Key, protocol.EncodeReadOptions(ro), op.RangeEnd, op.LeaseID)
		}
		if err != nil {
			return nil, err
		}
	}
	return protocol.EncodeOpExt(encoded, flags), nil
}

// readOptionsOf returns the protocol.ReadOptions a transaction op carries
// (protocol.OpFlagReadOptions): a get or range's limit, keys-only,
// count-only and open end, or a ranged delete's open end. ok is false when
// it carries none, so the op is encoded as before the options existed.
func readOptionsOf(op Op) (protocol.ReadOptions, bool) {
	var ro protocol.ReadOptions
	switch op.Type {
	case OpGet, OpRange:
		if op.Limit > 0 {
			ro.Limit = op.Limit
		}
		ro.KeysOnly = op.KeysOnly
		ro.CountOnly = op.CountOnly
		ro.OpenEnd = op.OpenEnd
	case OpDelete:
		ro.OpenEnd = op.OpenEnd
		ro.ExcludeSQLite = op.ExcludeSQLite && len(op.RangeEnd) > 0
		if ro.ExcludeSQLite {
			ro.SQLiteNamespace = string(op.SQLiteNamespace)
		}
	}
	return ro, ro != protocol.ReadOptions{}
}

// encodeTxnParts encodes a transaction's compares and branches, in the
// extended format when ext.
func encodeTxnParts(compares []Compare, successOps, failureOps []Op, ext bool) (encodedCompares, encodedSuccess, encodedFailure [][]byte, err error) {
	encodedCompares = make([][]byte, len(compares))
	for i, c := range compares {
		if len(c.Key) == 0 {
			return nil, nil, nil, &InvalidKeyError{Field: "compare", Index: i}
		}
		if ext {
			encodedCompares[i], err = protocol.EncodeCompareExt(c.Key, byte(c.Target), byte(c.Result), c.Value,
				c.Version, c.CreateRevision, c.ModRevision, c.RangeEnd, c.Lease)
		} else {
			encodedCompares[i], err = protocol.EncodeCompare(c.Key, byte(c.Target), byte(c.Result), c.Value,
				c.Version, c.CreateRevision, c.ModRevision)
		}
		if err != nil {
			return nil, nil, nil, err
		}
	}
	encodeOps := func(ops []Op) ([][]byte, error) {
		out := make([][]byte, len(ops))
		for i, op := range ops {
			encoded, err := encodeTxnOp(op, ext)
			if err != nil {
				return nil, err
			}
			out[i] = encoded
		}
		return out, nil
	}
	if encodedSuccess, err = encodeOps(successOps); err != nil {
		return nil, nil, nil, err
	}
	if encodedFailure, err = encodeOps(failureOps); err != nil {
		return nil, nil, nil, err
	}
	return encodedCompares, encodedSuccess, encodedFailure, nil
}

// refuseInactiveExt refuses a transaction of the extended shape (a range or
// lease compare, a prev_kv, a ranged delete or a nested transaction) until
// every replica of the shard can apply one (featuregate.EtcdTxn): a replica
// built before the extended format would refuse the entry its peers applied.
func (s *TransactionService) refuseInactiveExt(compares []Compare, successOps, failureOps []Op) error {
	shape := shapeOf(compares, successOps, failureOps)
	if shape.ext && !s.etcdTxnActive() {
		// Refused before anything is proposed, as refuseInactiveReads is.
		return markNotStored(&feature.NotActiveError{Feature: featuregate.EtcdTxn, ShardID: s.shardID})
	}
	if shape.readOpts && !s.featureActive(featuregate.EtcdTxnReadOptions) {
		// A replica built before the read options refuses the op flag its
		// peers apply.
		return markNotStored(&feature.NotActiveError{Feature: featuregate.EtcdTxnReadOptions, ShardID: s.shardID})
	}
	return nil
}

// etcdTxnActive reports whether the cluster activated the extended
// transaction format. A host that does not gate features runs one binary.
func (s *TransactionService) etcdTxnActive() bool {
	return s.featureActive(featuregate.EtcdTxn)
}

// EtcdTxnActive reports whether the cluster activated the extended
// transaction format (featuregate.EtcdTxn) on the shard txSvc writes to, so a
// decorator may add a nested transaction to what its caller sent. It follows
// txSvc's TransactionUnwrapper chain; a service with no TransactionService
// under it gates nothing.
func EtcdTxnActive(txSvc TransactionServicer) bool {
	tx, ok := baseTransactionService(txSvc)
	return !ok || tx.etcdTxnActive()
}

// featureActive reports whether the cluster activated f. A host that does
// not gate features runs one binary.
func (s *TransactionService) featureActive(f feature.Feature) bool {
	if gated, ok := s.host.(FeatureGatedHost); ok {
		return gated.FeatureEnabled(s.shardID, f)
	}
	return true
}

// extended reports whether a transaction is proposed in the extended format
// (protocol.CmdFlagTxnExtended): when it uses what only that format carries,
// and, once the cluster activated it, when it deletes, so each delete answers
// with the number of keys it removed.
func (s *TransactionService) extended(compares []Compare, successOps, failureOps []Op) bool {
	shape := shapeOf(compares, successOps, failureOps)
	return shape.ext || (shape.del && s.etcdTxnActive())
}

// txnShape is what a transaction's compares and ops, nested ones included,
// use.
type txnShape struct {
	// ext: a range or lease compare, a prev_kv, a ranged delete or a
	// nested transaction, which only the extended format carries.
	ext bool
	// del: a delete.
	del bool
	// readOpts: an op carrying protocol.ReadOptions (readOptionsOf), which
	// only the extended format carries, under featuregate.EtcdTxnReadOptions.
	readOpts bool
}

func shapeOf(compares []Compare, opSets ...[]Op) txnShape {
	var shape txnShape
	for _, c := range compares {
		if len(c.RangeEnd) != 0 || c.Target == CompareLease {
			shape.ext = true
		}
	}
	for _, ops := range opSets {
		for _, op := range ops {
			if op.PrevKV || (op.Counted && op.Type == OpDelete) {
				shape.ext = true
			}
			if _, ok := readOptionsOf(op); ok {
				shape.ext = true
				shape.readOpts = true
			}
			switch op.Type {
			case OpDelete:
				shape.del = true
				if len(op.RangeEnd) != 0 {
					shape.ext = true
				}
			case OpTxn:
				shape.ext = true
				if op.Txn != nil {
					nested := shapeOf(op.Txn.Compares, op.Txn.Success, op.Txn.Failure)
					shape.del = shape.del || nested.del
					shape.readOpts = shape.readOpts || nested.readOpts
				}
			}
		}
	}
	return shape
}

// hasReadOp reports whether either branch of a transaction holds a read.
func hasReadOp(successOps, failureOps []Op) bool {
	for _, ops := range [][]Op{successOps, failureOps} {
		for _, op := range ops {
			if op.Type == OpGet || op.Type == OpRange {
				return true
			}
			if op.Type == OpTxn && op.Txn != nil && hasReadOp(op.Txn.Success, op.Txn.Failure) {
				return true
			}
		}
	}
	return false
}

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

package server

import (
	"bytes"
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// quotaTransactionService wraps a TransactionServicer to enforce a tenant's
// storage-byte quota. A transaction commits KV/MVCC Puts directly to the host,
// bypassing the wrapped KV/MVCC servicers, so its put bytes are admitted through
// the Accountant here. Because either the success or the failure branch runs
// (never both), the reservation uses the larger of the two branches' put bytes,
// guaranteeing the admitted amount covers whichever branch the compares select.
// A transaction that would exceed MaxStorageBytes is rejected with
// *quota.ExceededError before consensus; reserved bytes are released on error.
//
// Consistent with the KV quota path, puts are accounted by value length and
// deletes are not credited (the reconciler corrects the persisted counter for
// volume tenants).
type quotaTransactionService struct {
	inner    service.TransactionServicer
	acct     *quota.Accountant
	tenantID string
	limit    int64
	// credit gives a transactional delete's bytes back, as
	// quotaKVService.Delete does. The size credited is read by a get the
	// wrapper places ahead of the delete in the same transaction, so it is
	// what this transaction removed: two transactions racing to delete one
	// key credit it once. False leaves deletes uncredited.
	credit bool
}

// deleteReads is where withDeleteReads placed its credit gets in the ops it
// returned: gets are the positions of this branch's gets, and nested the
// reads of each nested transaction, by that op's position.
type deleteReads struct {
	gets   []int
	nested map[int]*nestedDeleteReads
}

// nestedDeleteReads is the credit reads of a nested transaction's branches.
type nestedDeleteReads struct {
	success, failure deleteReads
}

// empty reports whether no credit get was placed.
func (r deleteReads) empty() bool {
	return len(r.gets) == 0 && len(r.nested) == 0
}

// withDeleteReads returns ops with a get ahead of each delete -- of its key,
// or of its whole range for a ranged delete -- and where those gets are.
// Nested transactions get theirs in their own branches. A delete that a put
// of the same branch writes into is not read: creditDeletes keeps the put's
// bytes charged for the value it leaves. With no delete to read, ops is
// returned as is.
func withDeleteReads(ops []service.Op) ([]service.Op, deleteReads) {
	var out []service.Op
	var reads deleteReads
	read := make(map[string]bool)
	for i, op := range ops {
		var get *service.Op
		var nested *nestedDeleteReads
		switch {
		case op.Type == service.OpDelete:
			id := string(op.Key) + "\x00" + string(op.RangeEnd)
			if !putsInto(ops, op) && !read[id] {
				read[id] = true
				get = &service.Op{Type: service.OpGet, Key: op.Key}
				if len(op.RangeEnd) > 0 {
					get.RangeEnd = op.RangeEnd
				}
			}
		case op.Type == service.OpTxn && op.Txn != nil:
			success, successReads := withDeleteReads(op.Txn.Success)
			failure, failureReads := withDeleteReads(op.Txn.Failure)
			if !successReads.empty() || !failureReads.empty() {
				nested = &nestedDeleteReads{success: successReads, failure: failureReads}
				op.Txn = &service.TxnOp{Compares: op.Txn.Compares, Success: success, Failure: failure}
			}
		}
		if out == nil && (get != nil || nested != nil) {
			out = append(make([]service.Op, 0, len(ops)+1), ops[:i]...)
		}
		if get != nil {
			reads.gets = append(reads.gets, len(out))
			out = append(out, *get)
		}
		if nested != nil {
			if reads.nested == nil {
				reads.nested = make(map[int]*nestedDeleteReads)
			}
			reads.nested[len(out)] = nested
		}
		if out != nil {
			out = append(out, op)
		}
	}
	if out == nil {
		return ops, deleteReads{}
	}
	return out, reads
}

// putsInto reports whether a put of ops writes a key del removes.
func putsInto(ops []service.Op, del service.Op) bool {
	for _, op := range ops {
		if op.Type != service.OpPut {
			continue
		}
		if len(del.RangeEnd) == 0 {
			if bytes.Equal(op.Key, del.Key) {
				return true
			}
			continue
		}
		if bytes.Compare(op.Key, del.Key) >= 0 && (service.IsOpenRangeEnd(del.RangeEnd) || bytes.Compare(op.Key, del.RangeEnd) < 0) {
			return true
		}
	}
	return false
}

// takeDeleteReads removes the answers to the gets withDeleteReads placed
// from resp, nested responses included, so the caller sees one answer per op
// it sent, and returns the bytes those gets found in the branches that ran:
// the values their deletes removed, each key once. A response without those
// answers credits nothing.
func takeDeleteReads(resp *service.TransactionResponse, reads deleteReads) int64 {
	return takeBranchReads(resp, reads, make(map[string]bool))
}

// takeBranchReads is takeDeleteReads for one branch's response, counting
// each key in seen once.
func takeBranchReads(resp *service.TransactionResponse, reads deleteReads, seen map[string]bool) int64 {
	if resp == nil || reads.empty() {
		return 0
	}
	if len(reads.gets) > 0 && reads.gets[len(reads.gets)-1] >= len(resp.Responses) {
		return 0
	}
	var n int64
	out := make([]service.OpResponse, 0, len(resp.Responses))
	next := 0
	for i, r := range resp.Responses {
		if next < len(reads.gets) && reads.gets[next] == i {
			next++
			for _, kv := range r.Kvs {
				if kv != nil && !seen[string(kv.Key)] {
					seen[string(kv.Key)] = true
					n += int64(len(kv.Value))
				}
			}
			continue
		}
		if nested, ok := reads.nested[i]; ok && r.Txn != nil {
			branch := nested.failure
			if r.Txn.Succeeded {
				branch = nested.success
			}
			n += takeBranchReads(r.Txn, branch, seen)
		}
		out = append(out, r)
	}
	resp.Responses = out
	return n
}

// readsInactive reports whether err is a shard refusing a transaction
// read before any replica can answer one: nothing was proposed, so the
// transaction can be sent again without its gets.
func readsInactive(err error) bool {
	var inactive *feature.NotActiveError
	return errors.As(err, &inactive) && inactive.Feature == featuregate.TransactionReads
}

// readsTooLarge reports whether err refused a transaction whose reads would
// answer more than one reply may carry.
func readsTooLarge(err error) bool {
	var tooLarge *service.TxnReadResultTooLargeError
	return errors.As(err, &tooLarge)
}

// execute reserves the larger branch's put bytes, runs the transaction with
// a get ahead of each credited delete, settles the reservation to the
// branch that ran, and credits the bytes that branch's deletes removed.
func (s *quotaTransactionService) execute(ctx context.Context, successOps, failureOps []service.Op, run func(successOps, failureOps []service.Op) (*service.TransactionResponse, error)) (*service.TransactionResponse, error) {
	n := branchPutBytes(successOps, failureOps)
	if err := s.reserve(ctx, n); err != nil {
		return nil, err
	}
	success, failure := successOps, failureOps
	var successReads, failureReads deleteReads
	if s.credit {
		success, successReads = withDeleteReads(successOps)
		failure, failureReads = withDeleteReads(failureOps)
	}
	resp, err := run(success, failure)
	if err != nil && (!successReads.empty() || !failureReads.empty()) && (readsInactive(err) || readsTooLarge(err)) {
		// The shard cannot answer a transaction read yet, or the values
		// the credit reads would take the reply past its limit (a
		// refused transaction applied nothing): send the transaction as
		// written and leave its deletes uncredited, an over-count rather
		// than a credit for bytes another transaction may have removed.
		// The caller never asked for those values, so they must not fail
		// its transaction.
		successReads, failureReads = deleteReads{}, deleteReads{}
		resp, err = run(successOps, failureOps)
	}
	reads := failureReads
	if resp != nil && resp.Succeeded {
		reads = successReads
	}
	credited := takeDeleteReads(resp, reads)
	if err != nil {
		if !releasable(err) {
			return resp, err
		}
		s.acct.Release(s.tenantID, int64(n))
		return nil, err
	}
	if resp != nil {
		s.settle(n, appliedPutBytes(resp, successOps, failureOps))
		s.acct.Sub(s.tenantID, credited)
	}
	return resp, nil
}

// Compile-time interface check.
var (
	_ service.TransactionServicer  = (*quotaTransactionService)(nil)
	_ service.TransactionUnwrapper = (*quotaTransactionService)(nil)
)

// newQuotaTransactionService wraps inner with storage-byte quota enforcement for
// the given tenant and limit (MaxStorageBytes).
func newQuotaTransactionService(inner service.TransactionServicer, acct *quota.Accountant, tenantID string, limit int64) *quotaTransactionService {
	return &quotaTransactionService{inner: inner, acct: acct, tenantID: tenantID, limit: limit}
}

// writeApplied reports whether err comes from a write that was applied: the
// SQLite gate failing to settle a committed transaction's database count.
// Its storage bytes stay charged.
func writeApplied(err error) bool {
	var committed *sqliteCommittedUsageError
	return errors.As(err, &committed)
}

// releasable reports whether a failed transaction's reserved bytes may be
// given back: only an error proving the write was not stored
// (service.ErrNotStored) of a write that was not applied. A proposal can
// commit and then fail to answer (ErrOutcomeUnknown, or any unmarked
// error), so every other error keeps the bytes charged, an over-count
// rather than durable data past the quota.
func releasable(err error) bool {
	return writeProvenNotStored(err) && !writeApplied(err)
}

// Unwrap returns the transaction service the quota decorates.
func (s *quotaTransactionService) Unwrap() service.TransactionServicer {
	return s.inner
}

// reserve admits n bytes against the tenant's quota.
func (s *quotaTransactionService) reserve(ctx context.Context, n int) error {
	return s.acct.Reserve(ctx, s.tenantID, s.limit, int64(n))
}

// branchPutBytes returns the larger put-byte total of the two mutually
// exclusive transaction branches.
func branchPutBytes(successOps, failureOps []service.Op) int {
	s := opPutBytes(successOps)
	if f := opPutBytes(failureOps); f > s {
		return f
	}
	return s
}

// entityBranchPutBytes returns the larger put-byte total of the two mutually
// exclusive entity-transaction branches.
func entityBranchPutBytes(success, failure []service.TransactionEntityOp) int {
	s := entityOpPutBytes(success)
	if f := entityOpPutBytes(failure); f > s {
		return f
	}
	return s
}

// entityOpPutBytes sums the data lengths of the put operations in ops.
func entityOpPutBytes(ops []service.TransactionEntityOp) int {
	var n int
	for _, op := range ops {
		if op.Type == "put" {
			n += len(op.Data)
		}
	}
	return n
}

// appliedPutBytes returns the put bytes of the branches the transaction ran:
// the success branch when its compares held, the failure branch otherwise,
// and within it each nested transaction's branch as its response names it.
// A nested transaction answered without its response keeps its larger
// branch charged.
func appliedPutBytes(resp *service.TransactionResponse, successOps, failureOps []service.Op) int {
	ops := failureOps
	if resp.Succeeded {
		ops = successOps
	}
	var n int
	for i, op := range ops {
		switch {
		case op.Type == service.OpPut:
			n += len(op.Value)
		case op.Type == service.OpTxn && op.Txn != nil:
			if i < len(resp.Responses) && resp.Responses[i].Txn != nil {
				n += appliedPutBytes(resp.Responses[i].Txn, op.Txn.Success, op.Txn.Failure)
			} else {
				n += branchPutBytes(op.Txn.Success, op.Txn.Failure)
			}
		}
	}
	return n
}

// settle gives back the part of a reservation that the applied branch did
// not store. The reservation covers the larger branch; once the response
// names the branch that ran, only its put bytes stay charged, so a
// transaction whose compares failed with an empty failure branch (an
// optimistic-conflict refusal) keeps nothing.
func (s *quotaTransactionService) settle(reserved, applied int) {
	if extra := reserved - applied; extra > 0 {
		s.acct.Release(s.tenantID, int64(extra))
	}
}

// Execute admits the larger branch's put bytes against the quota, forwards,
// and settles the reservation to the branch that ran.
func (s *quotaTransactionService) Execute(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
	return s.execute(ctx, successOps, failureOps, func(successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
		return s.inner.Execute(ctx, compares, successOps, failureOps)
	})
}

// ExecuteWithMode admits the larger branch's put bytes against the quota, then
// forwards.
func (s *quotaTransactionService) ExecuteWithMode(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op, mode writemode.Mode) (*service.TransactionResponse, error) {
	return s.execute(ctx, successOps, failureOps, func(successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
		return s.inner.ExecuteWithMode(ctx, compares, successOps, failureOps, mode)
	})
}

// ExecuteEntity admits the larger entity branch's put bytes against the quota,
// then forwards.
func (s *quotaTransactionService) ExecuteEntity(ctx context.Context, req *service.TransactionEntityRequest) (*service.TransactionEntityResponse, error) {
	var n int
	if req != nil {
		n = entityBranchPutBytes(req.Success, req.Failure)
	}
	if err := s.reserve(ctx, n); err != nil {
		return nil, err
	}
	resp, err := s.inner.ExecuteEntity(ctx, req)
	if err != nil {
		if !releasable(err) {
			return resp, err
		}
		s.acct.Release(s.tenantID, int64(n))
		return nil, err
	}
	if resp != nil && req != nil {
		applied := entityOpPutBytes(req.Failure)
		if resp.Succeeded {
			applied = entityOpPutBytes(req.Success)
		}
		s.settle(n, applied)
	}
	return resp, nil
}

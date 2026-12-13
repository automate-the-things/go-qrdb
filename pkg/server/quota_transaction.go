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

// withDeleteReads returns ops with a get of each key ahead of its first
// single-key delete, and the positions of those gets in the returned ops.
// A key the branch also puts is not read: creditDeletes keeps its put
// bytes charged for the value it leaves. With no delete to read, ops is
// returned as is.
func withDeleteReads(ops []service.Op) ([]service.Op, []int) {
	put := make(map[string]bool)
	for _, op := range ops {
		if op.Type == service.OpPut {
			put[string(op.Key)] = true
		}
	}
	var out []service.Op
	var reads []int
	read := make(map[string]bool)
	for i, op := range ops {
		key := string(op.Key)
		if op.Type == service.OpDelete && len(op.RangeEnd) == 0 && !put[key] && !read[key] {
			if out == nil {
				out = append(make([]service.Op, 0, len(ops)+1), ops[:i]...)
			}
			read[key] = true
			reads = append(reads, len(out))
			out = append(out, service.Op{Type: service.OpGet, Key: op.Key})
		}
		if out != nil {
			out = append(out, op)
		}
	}
	if out == nil {
		return ops, nil
	}
	return out, reads
}

// withRangedDeletePrevKV returns ops with PrevKV set on each ranged delete
// (a non-empty RangeEnd), so the delete answers with the key-values it
// removed and its bytes can be credited, and whether it set any. A ranged
// delete has no single key a get could price ahead of it, and its prev_kv
// is exactly what this transaction removed. With nothing to set, ops is
// returned as is.
func withRangedDeletePrevKV(ops []service.Op) ([]service.Op, bool) {
	var out []service.Op
	for i, op := range ops {
		if op.Type == service.OpDelete && len(op.RangeEnd) != 0 && !op.PrevKV {
			if out == nil {
				out = append([]service.Op(nil), ops...)
			}
			out[i].PrevKV = true
		}
	}
	if out == nil {
		return ops, false
	}
	return out, true
}

// takeRangedDeletePrevKvs returns the value bytes the ranged deletes of ops,
// the branch the caller sent, removed, as their answers' PrevKvs report, and
// strips those PrevKvs from the answer to every ranged delete whose caller did
// not ask for them. resp answers one op per op of ops (after
// takeDeleteReads); a response of any other shape credits nothing.
func takeRangedDeletePrevKvs(resp *service.TransactionResponse, ops []service.Op) int64 {
	if resp == nil || len(resp.Responses) != len(ops) {
		return 0
	}
	var n int64
	for i, op := range ops {
		if op.Type != service.OpDelete || len(op.RangeEnd) == 0 {
			continue
		}
		answer := &resp.Responses[i]
		for _, kv := range answer.PrevKvs {
			if kv != nil {
				n += int64(len(kv.Value))
			}
		}
		if !op.PrevKV {
			answer.PrevKvs = nil
		}
	}
	return n
}

// takeDeleteReads removes the answers to the gets withDeleteReads placed
// from resp, so the caller sees one answer per op it sent, and returns the
// bytes those gets found: the values the branch's deletes removed. A
// response without those answers credits nothing.
func takeDeleteReads(resp *service.TransactionResponse, reads []int) int64 {
	if resp == nil || len(reads) == 0 || reads[len(reads)-1] >= len(resp.Responses) {
		return 0
	}
	var n int64
	out := make([]service.OpResponse, 0, len(resp.Responses)-len(reads))
	next := 0
	for i, r := range resp.Responses {
		if next < len(reads) && reads[next] == i {
			next++
			for _, kv := range r.Kvs {
				if kv != nil {
					n += int64(len(kv.Value))
				}
			}
			continue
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
// a get ahead of each credited single-key delete and prev_kv on each ranged
// delete, settles the reservation to the branch that ran, and credits the
// bytes that branch's deletes removed.
func (s *quotaTransactionService) execute(ctx context.Context, successOps, failureOps []service.Op, run func(successOps, failureOps []service.Op) (*service.TransactionResponse, error)) (*service.TransactionResponse, error) {
	n := branchPutBytes(successOps, failureOps)
	if err := s.reserve(ctx, n); err != nil {
		return nil, err
	}
	success, failure := successOps, failureOps
	prevSuccess, prevFailure := successOps, failureOps
	var successReads, failureReads []int
	var prevKV bool
	if s.credit {
		var successPrevKV, failurePrevKV bool
		prevSuccess, successPrevKV = withRangedDeletePrevKV(successOps)
		prevFailure, failurePrevKV = withRangedDeletePrevKV(failureOps)
		prevKV = successPrevKV || failurePrevKV
		success, successReads = withDeleteReads(prevSuccess)
		failure, failureReads = withDeleteReads(prevFailure)
	}
	resp, err := run(success, failure)
	if err != nil && (successReads != nil || failureReads != nil) && (readsInactive(err) || readsTooLarge(err)) {
		// The shard cannot answer a transaction read yet, or the values
		// the credit reads would take the reply past its limit (a
		// refused transaction applied nothing): send the transaction as
		// written and leave its deletes uncredited, an over-count rather
		// than a credit for bytes another transaction may have removed.
		// The caller never asked for those values, so they must not fail
		// its transaction.
		// The ranged deletes keep their prev_kv: it answers only what
		// they removed and needs no transaction read.
		successReads, failureReads = nil, nil
		resp, err = run(prevSuccess, prevFailure)
	}
	if err != nil && prevKV && readsTooLarge(err) {
		// The values the ranged deletes' prev_kv would answer pass the
		// reply limit: send the transaction as written, those deletes
		// uncredited, as above.
		resp, err = run(successOps, failureOps)
	}
	reads, ops := failureReads, failureOps
	if resp != nil && resp.Succeeded {
		reads, ops = successReads, successOps
	}
	credited := takeDeleteReads(resp, reads)
	if s.credit {
		credited += takeRangedDeletePrevKvs(resp, ops)
	}
	if err != nil {
		if !releasable(err) {
			return resp, err
		}
		s.acct.Release(s.tenantID, int64(n))
		return nil, err
	}
	if resp != nil {
		s.settle(n, appliedPutBytes(resp.Succeeded, successOps, failureOps))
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

// appliedPutBytes returns the put bytes of the branch the transaction ran:
// the success branch when its compares held, the failure branch otherwise.
func appliedPutBytes(succeeded bool, successOps, failureOps []service.Op) int {
	if succeeded {
		return opPutBytes(successOps)
	}
	return opPutBytes(failureOps)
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

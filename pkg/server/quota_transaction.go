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
	// prior reads the value a transactional delete is about to remove, so
	// a successful delete gives its bytes back as quotaKVService.Delete
	// does. Nil leaves deletes uncredited.
	prior priorValueReader
}

// priorValueReader reads a key's current value; the tenant's KV servicer
// under the quota wrapper satisfies it.
type priorValueReader interface {
	Get(ctx context.Context, key string) ([]byte, error)
}

// deletePriorSizes reads the current value size of every single-key delete
// in either branch, before the transaction runs (the read-then-delete of
// quotaKVService.Delete). A key that does not exist, or whose read fails,
// is left out: nothing is credited for it. Range deletes are not read.
func (s *quotaTransactionService) deletePriorSizes(ctx context.Context, branches ...[]service.Op) map[string]int64 {
	if s.prior == nil {
		return nil
	}
	var sizes map[string]int64
	for _, ops := range branches {
		for _, op := range ops {
			if op.Type != service.OpDelete || op.RangeEnd != nil {
				continue
			}
			key := string(op.Key)
			if _, seen := sizes[key]; seen {
				continue
			}
			v, err := s.prior.Get(ctx, key)
			if err != nil || len(v) == 0 {
				continue
			}
			if sizes == nil {
				sizes = make(map[string]int64)
			}
			sizes[key] = int64(len(v))
		}
	}
	return sizes
}

// creditDeletes gives back the prior bytes of the keys the branch that ran
// deleted. Each key counts once, and a key the same branch also puts is not
// credited: its put bytes stay charged for the value it leaves.
func (s *quotaTransactionService) creditDeletes(sizes map[string]int64, ops []service.Op) {
	if len(sizes) == 0 {
		return
	}
	put := make(map[string]bool)
	for _, op := range ops {
		if op.Type == service.OpPut {
			put[string(op.Key)] = true
		}
	}
	var n int64
	done := make(map[string]bool)
	for _, op := range ops {
		key := string(op.Key)
		if op.Type != service.OpDelete || op.RangeEnd != nil || done[key] || put[key] {
			continue
		}
		done[key] = true
		n += sizes[key]
	}
	s.acct.Sub(s.tenantID, n)
}

// ranOps returns the branch a transaction response says ran.
func ranOps(succeeded bool, successOps, failureOps []service.Op) []service.Op {
	if succeeded {
		return successOps
	}
	return failureOps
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
	n := branchPutBytes(successOps, failureOps)
	if err := s.reserve(ctx, n); err != nil {
		return nil, err
	}
	sizes := s.deletePriorSizes(ctx, successOps, failureOps)
	resp, err := s.inner.Execute(ctx, compares, successOps, failureOps)
	if err != nil {
		if !releasable(err) {
			return resp, err
		}
		s.acct.Release(s.tenantID, int64(n))
		return nil, err
	}
	if resp != nil {
		s.settle(n, appliedPutBytes(resp.Succeeded, successOps, failureOps))
		s.creditDeletes(sizes, ranOps(resp.Succeeded, successOps, failureOps))
	}
	return resp, nil
}

// ExecuteWithMode admits the larger branch's put bytes against the quota, then
// forwards.
func (s *quotaTransactionService) ExecuteWithMode(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op, mode writemode.Mode) (*service.TransactionResponse, error) {
	n := branchPutBytes(successOps, failureOps)
	if err := s.reserve(ctx, n); err != nil {
		return nil, err
	}
	sizes := s.deletePriorSizes(ctx, successOps, failureOps)
	resp, err := s.inner.ExecuteWithMode(ctx, compares, successOps, failureOps, mode)
	if err != nil {
		if !releasable(err) {
			return resp, err
		}
		s.acct.Release(s.tenantID, int64(n))
		return nil, err
	}
	if resp != nil {
		s.settle(n, appliedPutBytes(resp.Succeeded, successOps, failureOps))
		s.creditDeletes(sizes, ranOps(resp.Succeeded, successOps, failureOps))
	}
	return resp, nil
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

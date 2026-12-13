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

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ErrEmptyCompareKey is returned when a transaction Compare carries an empty
// key. A Compare targets exactly one existing key's metadata, so — unlike a
// Put/Delete/Get, whose empty key can be usefully confined to the bare
// namespace prefix via prefixKeyBytes — an empty compare key has no such
// well-defined meaning: an un-namespaced request forwards it unchanged to the
// state machine as a compare of no key at all. Namespacing it to the bare
// "<tenant>/<db>/" prefix instead of rejecting it would silently replace that
// malformed request with a real (almost certainly nonexistent) key
// comparison, changing what the client's request means. The
// namespace layer rejects it up front so the observed behavior matches the
// un-namespaced case. Nothing is proposed, so it is service.ErrNotStored:
// the quota and SQLite admission wrappers above give their reservations back.
var ErrEmptyCompareKey error = notStoredRefusalError("server: transaction compare key cannot be empty")

// notStoredRefusalError is a sentinel refusal raised before anything is proposed;
// it matches service.ErrNotStored.
type notStoredRefusalError string

func (e notStoredRefusalError) Error() string { return string(e) }

// Is reports the refusal as proven not stored.
func (e notStoredRefusalError) Is(target error) bool { return target == service.ErrNotStored }

// namespacedTransactionService wraps a TransactionServicer so that the keys of
// every compare and operation are transparently prefixed with the composite
// (tenant, db) namespace and stripped from any key-values echoed in the
// response. Entity-typed transactions have their entity ID prefixed, mirroring
// the namespaced KV entity methods so the resulting entity keys match.
type namespacedTransactionService struct {
	dbGuard
	inner  service.TransactionServicer
	prefix string
	// leases is the lease ownership of the namespace: a put may attach only
	// a lease the namespace owns, as namespacedMVCCService.PutWithLease
	// requires. Nil owns no lease.
	leases leaseOwnership
}

// Compile-time interface check.
var (
	_ service.TransactionServicer  = (*namespacedTransactionService)(nil)
	_ service.TransactionUnwrapper = (*namespacedTransactionService)(nil)
)

// newNamespacedTransactionService creates a TransactionServicer scoped to the
// given composite namespace prefix.
func newNamespacedTransactionService(inner service.TransactionServicer, prefix string) *namespacedTransactionService {
	return &namespacedTransactionService{inner: inner, prefix: prefix}
}

// Unwrap returns the transaction service the namespace decorates.
func (s *namespacedTransactionService) Unwrap() service.TransactionServicer {
	return s.inner
}

// requireOwnedLeases refuses, before anything is proposed, a put in any
// branch (nested ones included) that attaches a lease this namespace does
// not own: on a shared shard the engine accepts any live lease, so without
// this a transaction could attach another database's lease to its key, learn
// that the lease exists, and let its owner or its expiry delete the key. The
// refusal is the *service.LeaseNotFoundError namespacedMVCCService.PutWithLease
// answers, marked not stored.
func (s *namespacedTransactionService) requireOwnedLeases(ctx context.Context, opSets ...[]service.Op) error {
	for _, ops := range opSets {
		for _, op := range ops {
			switch {
			case op.Type == service.OpTxn && op.Txn != nil:
				if err := s.requireOwnedLeases(ctx, op.Txn.Success, op.Txn.Failure); err != nil {
					return err
				}
			case op.Type == service.OpPut && op.LeaseID != 0:
				var err error
				if s.leases == nil {
					err = &service.LeaseNotFoundError{LeaseID: op.LeaseID}
				} else {
					err = s.leases.requireOwned(ctx, op.LeaseID)
				}
				if err != nil {
					return leaseRefusalError{err: leaseLookupRefusal(op.LeaseID, err)}
				}
			}
		}
	}
	return nil
}

// leaseRefusalError is a lease-ownership refusal raised before anything is
// proposed: it unwraps to the refusal and matches service.ErrNotStored, so
// the quota and SQLite admission wrappers give their reservations back.
type leaseRefusalError struct{ err error }

func (e leaseRefusalError) Error() string { return e.err.Error() }

func (e leaseRefusalError) Unwrap() error { return e.err }

// Is reports the refusal as proven not stored.
func (e leaseRefusalError) Is(target error) bool { return target == service.ErrNotStored }

// leaseLookupRefusal answers a lease the lookup found absent (never granted,
// expired or revoked), in the service's or the lessor's form and whatever
// read error wraps it, as *service.LeaseNotFoundError for id, the refusal
// namespacedMVCCService.PutWithLease answers and every transport maps to
// etcd's ErrGRPCLeaseNotFound. Any other lookup failure passes unchanged.
func leaseLookupRefusal(id int64, err error) error {
	var svcNotFound *service.LeaseNotFoundError
	var notFound *lease.NotFoundError
	if errors.As(err, &svcNotFound) || errors.As(err, &notFound) {
		return &service.LeaseNotFoundError{LeaseID: id}
	}
	return err
}

// prefixCompares returns a copy of compares with each key namespaced. A
// compare targets a single existing key's metadata, and an absent (nil or
// empty) key has no well-defined target: the un-namespaced state machine
// rejects it outright (see ErrEmptyCompareKey). Mapping it to the bare
// namespace prefix instead — as a Put/Delete/Get empty key is confined via
// prefixKeyBytes — would silently turn that rejection into a comparison
// against a real (almost certainly nonexistent) literal key, so an empty
// compare key is rejected here rather than confined.
func (s *namespacedTransactionService) prefixCompares(compares []service.Compare) ([]service.Compare, error) {
	out := make([]service.Compare, len(compares))
	for i, c := range compares {
		if len(c.Key) == 0 {
			return nil, ErrEmptyCompareKey
		}
		out[i] = s.prefixCompare(c)
	}
	return out, nil
}

// prefixCompare places one compare inside the namespace. A range compare
// stays inside the namespace, as a range op does.
func (s *namespacedTransactionService) prefixCompare(c service.Compare) service.Compare {
	if len(c.RangeEnd) > 0 {
		c.Key = prefixStartBytes(c.Key, s.prefix)
		c.RangeEnd = prefixEndBytes(c.RangeEnd, s.prefix)
	} else {
		c.Key = prefixBytes(c.Key, s.prefix)
	}
	return c
}

// refuseEmptyNestedCompareKeys refuses a nested transaction whose compares
// name an empty key, as prefixCompares refuses one at the top level.
func refuseEmptyNestedCompareKeys(opSets ...[]service.Op) error {
	for _, ops := range opSets {
		for _, op := range ops {
			if op.Type != service.OpTxn || op.Txn == nil {
				continue
			}
			for _, c := range op.Txn.Compares {
				if len(c.Key) == 0 {
					return ErrEmptyCompareKey
				}
			}
			if err := refuseEmptyNestedCompareKeys(op.Txn.Success, op.Txn.Failure); err != nil {
				return err
			}
		}
	}
	return nil
}

// prefixOps returns a copy of ops with each key and range end namespaced.
// Range ops have both bounds confined to the namespace (an absent bound stays
// within it); single-key ops have their Key confined with prefixKeyBytes (an
// absent key maps to the bare namespace prefix rather than escaping to the
// shared store root) and a nil RangeEnd preserved with prefixBytes. See the
// batch service prefixOps for the rationale.
func (s *namespacedTransactionService) prefixOps(ops []service.Op) []service.Op {
	out := make([]service.Op, len(ops))
	for i, op := range ops {
		if op.Type == service.OpTxn {
			out[i] = op
			if op.Txn == nil {
				continue
			}
			compares := make([]service.Compare, len(op.Txn.Compares))
			for j, c := range op.Txn.Compares {
				compares[j] = s.prefixCompare(c)
			}
			out[i].Txn = &service.TxnOp{
				Compares: compares,
				Success:  s.prefixOps(op.Txn.Success),
				Failure:  s.prefixOps(op.Txn.Failure),
			}
			continue
		}
		if isRangeOp(op) {
			op.Key = prefixStartBytes(op.Key, s.prefix)
			if !op.OpenEnd {
				// A literal bound, as a native caller names it.
				op.RangeEnd = prefixEndBytes(op.RangeEnd, s.prefix)
			} else if succ := prefixSuccessor(s.prefix); succ != nil {
				// An open end (etcd's) is every key from Key on: inside
				// the namespace, every key of it from Key on, a bounded
				// range the inner service reads as given.
				op.RangeEnd = succ
				op.OpenEnd = false
			} else {
				op.RangeEnd = []byte{0}
			}
		} else {
			op.Key = prefixKeyBytes(op.Key, s.prefix)
			op.RangeEnd = prefixBytes(op.RangeEnd, s.prefix)
		}
		out[i] = op
	}
	return out
}

// stripResponse returns a copy of resp with key-value keys stripped from each
// operation response.
func (s *namespacedTransactionService) stripResponse(resp *service.TransactionResponse) *service.TransactionResponse {
	if resp == nil {
		return nil
	}
	out := *resp
	if resp.Responses != nil {
		responses := make([]service.OpResponse, len(resp.Responses))
		for i, r := range resp.Responses {
			r.Kvs = stripKeyValues(r.Kvs, s.prefix)
			r.PrevKvs = stripKeyValues(r.PrevKvs, s.prefix)
			r.Txn = s.stripResponse(r.Txn)
			responses[i] = r
		}
		out.Responses = responses
	}
	return &out
}

// Execute evaluates the prefixed compares and applies the prefixed operations
// atomically.
func (s *namespacedTransactionService) Execute(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
	ctx = s.scope(ctx)
	prefixedCompares, err := s.prefixCompares(compares)
	if err != nil {
		return nil, err
	}
	if err := refuseEmptyNestedCompareKeys(successOps, failureOps); err != nil {
		return nil, err
	}
	if err := s.requireOwnedLeases(ctx, successOps, failureOps); err != nil {
		return nil, err
	}
	prefixedSuccess := s.prefixOps(successOps)
	prefixedFailure := s.prefixOps(failureOps)
	resp, err := s.inner.Execute(ctx, prefixedCompares, prefixedSuccess, prefixedFailure)
	if err != nil {
		return nil, err
	}
	return s.stripResponse(resp), nil
}

// ExecuteWithMode evaluates the prefixed compares and applies the prefixed
// operations atomically with the specified write durability.
func (s *namespacedTransactionService) ExecuteWithMode(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op, mode writemode.Mode) (*service.TransactionResponse, error) {
	ctx = s.scope(ctx)
	prefixedCompares, err := s.prefixCompares(compares)
	if err != nil {
		return nil, err
	}
	if err := refuseEmptyNestedCompareKeys(successOps, failureOps); err != nil {
		return nil, err
	}
	if err := s.requireOwnedLeases(ctx, successOps, failureOps); err != nil {
		return nil, err
	}
	prefixedSuccess := s.prefixOps(successOps)
	prefixedFailure := s.prefixOps(failureOps)
	resp, err := s.inner.ExecuteWithMode(ctx, prefixedCompares, prefixedSuccess, prefixedFailure, mode)
	if err != nil {
		return nil, err
	}
	return s.stripResponse(resp), nil
}

// ExecuteEntity evaluates entity-typed compares and applies entity-typed
// operations with their entity IDs prefixed so the resulting keys are scoped to
// the namespace. The response carries raw operation payloads (no keys), so it
// is forwarded unchanged.
func (s *namespacedTransactionService) ExecuteEntity(ctx context.Context, req *service.TransactionEntityRequest) (*service.TransactionEntityResponse, error) {
	ctx = s.scope(ctx)
	if req == nil {
		return s.inner.ExecuteEntity(ctx, req)
	}
	cp := *req
	cp.Compares = make([]service.EntityCompare, len(req.Compares))
	for i, c := range req.Compares {
		c.ID = s.prefix + c.ID
		cp.Compares[i] = c
	}
	cp.Success = s.prefixEntityOps(req.Success)
	cp.Failure = s.prefixEntityOps(req.Failure)
	return s.inner.ExecuteEntity(ctx, &cp)
}

// prefixEntityOps returns a copy of ops with each entity ID prefixed.
func (s *namespacedTransactionService) prefixEntityOps(ops []service.TransactionEntityOp) []service.TransactionEntityOp {
	out := make([]service.TransactionEntityOp, len(ops))
	for i, op := range ops {
		op.ID = s.prefix + op.ID
		out[i] = op
	}
	return out
}

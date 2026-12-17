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

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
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
	// leases confines a put's lease to the namespace's own leases, as
	// namespacedMVCCService.PutWithLease does; nil refuses every lease.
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

// refuseUnguardedLeases refuses, before anything is proposed, a put naming
// a lease no guard can confine to the namespace: any lease when the
// namespace has no lease ownership, and a negative lease ID, which no grant
// returns and which the guards use for their refusals.
func (s *namespacedTransactionService) refuseUnguardedLeases(opSets ...[]service.Op) error {
	for _, ops := range opSets {
		for _, op := range ops {
			switch {
			case op.Type == service.OpTxn && op.Txn != nil:
				if err := s.refuseUnguardedLeases(op.Txn.Success, op.Txn.Failure); err != nil {
					return err
				}
			case op.Type == service.OpPut && op.LeaseID != 0 && (s.leases == nil || op.LeaseID < 0):
				return &leaseNotStoredError{err: &service.LeaseNotFoundError{LeaseID: op.LeaseID}}
			}
		}
	}
	return nil
}

// requireOwnedLeases decides, before anything is proposed, the lease of every
// put in either branch, nested ones included, on a state machine that cannot
// apply the guards (leaseOwnership.guardsInEntry): a lease this namespace
// does not own -- another namespace's, or one the lessor does not have --
// refuses the transaction whichever branch runs. Lease IDs are allocated in
// sequence and never reused, so a lease owned now stays this namespace's
// until it ends, and the apply refuses one that ended in between.
func (s *namespacedTransactionService) requireOwnedLeases(ctx context.Context, opSets ...[]service.Op) error {
	for _, ops := range opSets {
		for _, op := range ops {
			switch {
			case op.Type == service.OpTxn && op.Txn != nil:
				if err := s.requireOwnedLeases(ctx, op.Txn.Success, op.Txn.Failure); err != nil {
					return err
				}
			case op.Type == service.OpPut && op.LeaseID != 0:
				// Every failure of the check -- a lease not found, or a
				// lookup that timed out or failed -- comes before anything
				// is proposed, so it is proven not stored; the cause is kept.
				if err := s.leases.requireOwned(ctx, op.LeaseID); err != nil {
					return &leaseNotStoredError{err: err}
				}
			}
		}
	}
	return nil
}

// leaseNotStoredError marks a lease refusal as proving nothing was stored,
// keeping its cause (a *service.LeaseNotFoundError, or the lookup's own
// failure) for errors.As.
type leaseNotStoredError struct {
	err error
}

func (e *leaseNotStoredError) Error() string { return e.err.Error() }

func (e *leaseNotStoredError) Unwrap() error { return e.err }

// Is reports the service.ErrNotStored marker.
func (e *leaseNotStoredError) Is(target error) bool { return target == service.ErrNotStored }

// leaseGuards is where guardLeases placed its lease guards in a branch:
// guards is how many lead the branch, and nested the guards of each nested
// transaction, by its position in the branch as the caller wrote it.
type leaseGuards struct {
	guards int
	nested map[int]*nestedLeaseGuards
}

// nestedLeaseGuards is the lease guards of a nested transaction's branches.
type nestedLeaseGuards struct {
	success, failure leaseGuards
}

func (g leaseGuards) empty() bool {
	return g.guards == 0 && len(g.nested) == 0
}

// guardLeases returns the prefixed branch ops led by one guard for each
// lease its puts name, nested branches guarded in turn. A guard is a nested
// transaction whose compare holds when the lease still carries this
// namespace's ownership record; otherwise its failure branch puts under the
// negated lease ID, which no lease has, and the apply refuses the whole
// transaction. The ownership is so decided in the entry that applies the
// put, and only on the branch that runs.
func (s *namespacedTransactionService) guardLeases(ops []service.Op, inEntry bool) ([]service.Op, leaseGuards) {
	var g leaseGuards
	var guards []service.Op
	seen := make(map[int64]bool)
	body := make([]service.Op, len(ops))
	for i, op := range ops {
		switch {
		case op.Type == service.OpTxn && op.Txn != nil:
			success, successGuards := s.guardLeases(op.Txn.Success, inEntry)
			failure, failureGuards := s.guardLeases(op.Txn.Failure, inEntry)
			if !successGuards.empty() || !failureGuards.empty() {
				if g.nested == nil {
					g.nested = make(map[int]*nestedLeaseGuards)
				}
				g.nested[i] = &nestedLeaseGuards{success: successGuards, failure: failureGuards}
				op.Txn = &service.TxnOp{Compares: op.Txn.Compares, Success: success, Failure: failure}
			}
		case op.Type == service.OpPut && op.LeaseID > 0 && !seen[op.LeaseID] && inEntry:
			if c, ok := s.leases.ownershipCompare(op.LeaseID); ok {
				seen[op.LeaseID] = true
				guards = append(guards, service.Op{Type: service.OpTxn, Txn: &service.TxnOp{
					Compares: []service.Compare{c},
					Failure:  []service.Op{{Type: service.OpPut, Key: op.Key, LeaseID: -op.LeaseID}},
				}})
			}
		}
		body[i] = op
	}
	if len(guards) == 0 {
		return body, g
	}
	g.guards = len(guards)
	return append(guards, body...), g
}

// unguard removes the guards' responses from resp, the response of the
// branch g guarded, nested branches included.
func unguard(resp *service.TransactionResponse, g leaseGuards) {
	if resp == nil || g.empty() {
		return
	}
	if g.guards > 0 && len(resp.Responses) >= g.guards {
		resp.Responses = resp.Responses[g.guards:]
	}
	for i, n := range g.nested {
		if i >= len(resp.Responses) || resp.Responses[i].Txn == nil {
			continue
		}
		r := resp.Responses[i].Txn
		if r.Succeeded {
			unguard(r, n.success)
		} else {
			unguard(r, n.failure)
		}
	}
}

// guardRefusal answers a guard's refusal as the lease it guarded not found,
// proven not stored: the apply refused the whole transaction.
func guardRefusal(err error) error {
	var notFound *service.LeaseNotFoundError
	if errors.As(err, &notFound) && notFound.LeaseID < 0 {
		return &leaseNotStoredError{err: &service.LeaseNotFoundError{LeaseID: -notFound.LeaseID}}
	}
	return err
}

// opsDepth is how many levels of nested transactions the branches hold, 0
// for none, counted no further than limit.
func opsDepth(limit int, opSets ...[]service.Op) int {
	deepest := 0
	for _, ops := range opSets {
		for _, op := range ops {
			if op.Type != service.OpTxn || op.Txn == nil {
				continue
			}
			d := 1
			if limit > 1 {
				d += opsDepth(limit-1, op.Txn.Success, op.Txn.Failure)
			}
			deepest = max(deepest, d)
		}
	}
	return deepest
}

// extendedFormatActive reports whether the transaction service under the
// wrappers has activated the extended transaction format; a service that
// does not say gates nothing.
func extendedFormatActive(svc service.TransactionServicer) bool {
	for svc != nil {
		if a, ok := svc.(interface{ ExtendedFormatActive() bool }); ok {
			return a.ExtendedFormatActive()
		}
		u, ok := svc.(service.TransactionUnwrapper)
		if !ok {
			return true
		}
		svc = u.Unwrap()
	}
	return true
}

// execute prefixes and guards a transaction, runs it, and answers it as the
// caller wrote it.
func (s *namespacedTransactionService) execute(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op, run func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error)) (*service.TransactionResponse, error) {
	ctx = s.scope(ctx)
	prefixedCompares, err := s.prefixCompares(compares)
	if err != nil {
		return nil, err
	}
	if err := refuseEmptyNestedCompareKeys(successOps, failureOps); err != nil {
		return nil, err
	}
	if err := s.refuseUnguardedLeases(successOps, failureOps); err != nil {
		return nil, err
	}
	// The guards are a nested transaction, which only the extended format
	// carries, one level below the put they guard. A request that does not
	// already need that format, on a shard that has not activated it (a
	// rolling upgrade), or whose nesting already reaches protocol.MaxTxnDepth,
	// has its leases decided before proposal instead, so a guard never makes
	// a request the caller could send unguarded refusable.
	inEntry := s.leases != nil && s.leases.guardsInEntry() &&
		(extendedFormatActive(s.inner) || service.NeedsExtendedFormat(compares, successOps, failureOps)) &&
		opsDepth(protocol.MaxTxnDepth, successOps, failureOps) < protocol.MaxTxnDepth
	if s.leases != nil && !inEntry {
		if err := s.requireOwnedLeases(ctx, successOps, failureOps); err != nil {
			return nil, err
		}
	}
	success, successGuards := s.guardLeases(s.prefixOps(successOps), inEntry)
	failure, failureGuards := s.guardLeases(s.prefixOps(failureOps), inEntry)
	resp, err := run(ctx, prefixedCompares, success, failure)
	if err != nil {
		return nil, guardRefusal(err)
	}
	if resp.Succeeded {
		unguard(resp, successGuards)
	} else {
		unguard(resp, failureGuards)
	}
	return s.stripResponse(resp), nil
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
			op.RangeEnd = prefixEndBytes(op.RangeEnd, s.prefix)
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
	return s.execute(ctx, compares, successOps, failureOps, s.inner.Execute)
}

// ExecuteWithMode evaluates the prefixed compares and applies the prefixed
// operations atomically with the specified write durability.
func (s *namespacedTransactionService) ExecuteWithMode(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op, mode writemode.Mode) (*service.TransactionResponse, error) {
	return s.execute(ctx, compares, successOps, failureOps, func(ctx context.Context, c []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
		return s.inner.ExecuteWithMode(ctx, c, success, failure, mode)
	})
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

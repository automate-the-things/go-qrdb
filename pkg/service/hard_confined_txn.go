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
	"context"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// opsOrComparesTouchHardConfined reports whether any Compare or Op in a
// proposed transaction or batch names a key, or a range, reaching into the
// hard-confined namespace (see hard_confined_keys.go) -- the "txn compare"
// surface: a caller could otherwise use a transaction's compare
// (binary-searching the comparison result over repeated attempts) or a
// write disguised as a transaction op to read or corrupt the cluster CA's
// key material without ever calling Get.
func opsOrComparesTouchHardConfined(compares []Compare, opSets ...[]Op) bool {
	for _, c := range compares {
		if len(c.RangeEnd) == 0 && isHardConfinedKey(string(c.Key)) {
			return true
		}
		if len(c.RangeEnd) != 0 && hardConfinedRangeOverlaps(string(c.Key), string(c.RangeEnd)) {
			return true
		}
	}
	for _, ops := range opSets {
		for _, op := range ops {
			if op.Type == OpTxn {
				if op.Txn != nil && opsOrComparesTouchHardConfined(op.Txn.Compares, op.Txn.Success, op.Txn.Failure) {
					return true
				}
				continue
			}
			if op.Type == OpDelete && isHardConfinedKey(string(op.Key)) {
				// A batch removes the key a delete names, whatever its range
				// end says.
				return true
			}
			if op.OpenEnd {
				// Every key from Key on (etcd's open end), whatever its
				// range end says, which reaches a confined namespace unless
				// all of them sort below Key.
				if hardConfinedOpenRangeOverlaps(string(op.Key)) {
					return true
				}
				continue
			}
			if len(op.RangeEnd) == 0 {
				if isHardConfinedKey(string(op.Key)) {
					return true
				}
				continue
			}
			if hardConfinedRangeOverlaps(string(op.Key), string(op.RangeEnd)) {
				return true
			}
		}
	}
	return false
}

// hardConfinedOpenRangeOverlaps reports whether the keys from start on reach
// a hard-confined namespace.
func hardConfinedOpenRangeOverlaps(start string) bool {
	for _, end := range hardConfinedPrefixEnds {
		if start < end {
			return true
		}
	}
	return isHardConfinedWholeKey(start)
}

// openRangeTenantEnd sorts after every tenant's namespace: a tenant ID is
// UTF-8 text, and no text begins with this byte or one above it.
const openRangeTenantEnd = "\xf8"

// tenantRangesToProbe returns the parts of a proposal's ranges that may hold
// records confined in a tenant's namespace and that cannot be filtered out of
// its answer: those of its compares, of its ranged deletes, and of its reads
// that answer a count or a page.
func tenantRangesToProbe(compares []Compare, opSets ...[]Op) [][2][]byte {
	var out [][2][]byte
	add := func(start, end string) {
		if start < end {
			out = append(out, tenantConfinedOverlapRanges(start, end)...)
		}
	}
	for _, c := range compares {
		add(string(c.Key), string(c.RangeEnd))
	}
	for _, ops := range opSets {
		for _, op := range ops {
			switch {
			case op.Type == OpTxn && op.Txn != nil:
				out = append(out, tenantRangesToProbe(op.Txn.Compares, op.Txn.Success, op.Txn.Failure)...)
			case (op.Type == OpGet || op.Type == OpRange) && !op.CountOnly && op.Limit == 0:
			case op.OpenEnd:
				add(string(op.Key), openRangeTenantEnd)
			default:
				add(string(op.Key), string(op.RangeEnd))
			}
		}
	}
	return out
}

// tenantRangesDeleted returns the parts of the ranged deletes of a proposal,
// nested ones included, that may hold records confined in a tenant's
// namespace.
func tenantRangesDeleted(opSets ...[]Op) [][2][]byte {
	var out [][2][]byte
	for _, ops := range opSets {
		for _, op := range ops {
			switch {
			case op.Type == OpTxn && op.Txn != nil:
				out = append(out, tenantRangesDeleted(op.Txn.Success, op.Txn.Failure)...)
			case op.Type == OpDelete:
				out = append(out, tenantRangesToProbe(nil, []Op{op})...)
			}
		}
	}
	return out
}

// probeOps returns the reads that answer which keys ranges hold.
func probeOps(ranges [][2][]byte) []Op {
	ops := make([]Op, len(ranges))
	for i, r := range ranges {
		ops[i] = Op{Type: OpRange, Key: r[0], RangeEnd: r[1], KeysOnly: true}
	}
	return ops
}

// refuseHeldRecords refuses a proposal when the answers to its probeOps, read
// through the wrapped service, hold a confined record. An ordinary range over
// a namespace no service principal lives in is therefore open. A record
// created after this read is not in it: hardConfinedTxn.executeDeletes keeps
// one from a ranged delete, and a range can otherwise compare against one or
// count it, but never write one or read one's content.
func refuseHeldRecords(responses []OpResponse) error {
	for _, resp := range responses {
		if len(filterHardConfinedKeyValues(resp.Kvs)) != len(resp.Kvs) {
			return &HardConfinedKeyError{Key: hardConfinedPrefixesLabel}
		}
	}
	return nil
}

// puts reports whether ops, nested ones aside, store a key.
func puts(ops []Op) bool {
	return slices.ContainsFunc(ops, func(op Op) bool { return op.Type == OpPut })
}

// stripHardConfined removes the confined records from the answers of a
// transaction or batch, nested ones included, and from the counts of its
// reads.
func stripHardConfined(responses []OpResponse) {
	for i := range responses {
		r := &responses[i]
		if len(r.Kvs) > 0 {
			visible := filterHardConfinedKeyValues(r.Kvs)
			r.Count -= int64(len(r.Kvs) - len(visible))
			r.Kvs = visible
		}
		if len(r.PrevKvs) > 0 {
			r.PrevKvs = filterHardConfinedKeyValues(r.PrevKvs)
		}
		if r.Txn != nil {
			stripHardConfined(r.Txn.Responses)
		}
	}
}

// hardConfinedTxn wraps a TransactionServicer, refusing any Execute /
// ExecuteWithMode whose compares or operations touch the hard-confined
// namespace before the transaction is ever proposed. Unlike a plain
// Range, a transaction's compare has no result to filter -- the compare
// ITSELF is the leak (a caller can binary-search a value by repeating
// compares with different operands) -- so this is refused outright,
// never filtered.
//
// ExecuteEntity is NOT promoted through embedding: TransactionService's
// ExecuteEntity proposes its encoded ops directly against the host, never
// calling this interface's Execute/ExecuteWithMode, so embedding would
// bypass the refusal above entirely. Its compares and ops are checked the
// same way, after composing each entity key from EntityType and ID.
type hardConfinedTxn struct {
	TransactionServicer
}

// entityTxnTouchesHardConfined reports whether any entity-typed compare or
// operation in req composes a hard-confined key, mirroring
// opsOrComparesTouchHardConfined for TransactionEntityRequest's shape.
func entityTxnTouchesHardConfined(req *TransactionEntityRequest) bool {
	if req == nil {
		return false
	}
	for _, c := range req.Compares {
		if isHardConfinedKey(EntityKey(c.EntityType, c.ID)) {
			return true
		}
	}
	for _, op := range req.Success {
		if isHardConfinedKey(EntityKey(op.EntityType, op.ID)) {
			return true
		}
	}
	for _, op := range req.Failure {
		if isHardConfinedKey(EntityKey(op.EntityType, op.ID)) {
			return true
		}
	}
	return false
}

// NewHardConfinedTransaction wraps svc, or returns nil unchanged so a
// resolver that found no service configured for a scope keeps reporting
// that rather than a wrapped nil satisfying the interface.
func NewHardConfinedTransaction(svc TransactionServicer) TransactionServicer {
	if svc == nil {
		return nil
	}
	return &hardConfinedTxn{TransactionServicer: svc}
}

func (h *hardConfinedTxn) Execute(ctx context.Context, compares []Compare, successOps, failureOps []Op) (*TransactionResponse, error) {
	return h.execute(ctx, compares, successOps, failureOps, h.TransactionServicer.Execute)
}

func (h *hardConfinedTxn) ExecuteWithMode(ctx context.Context, compares []Compare, successOps, failureOps []Op, mode writemode.Mode) (*TransactionResponse, error) {
	return h.execute(ctx, compares, successOps, failureOps, func(ctx context.Context, compares []Compare, successOps, failureOps []Op) (*TransactionResponse, error) {
		return h.TransactionServicer.ExecuteWithMode(ctx, compares, successOps, failureOps, mode)
	})
}

// executeFunc proposes a transaction to the wrapped service.
type executeFunc func(ctx context.Context, compares []Compare, successOps, failureOps []Op) (*TransactionResponse, error)

func (h *hardConfinedTxn) execute(ctx context.Context, compares []Compare, successOps, failureOps []Op, run executeFunc) (*TransactionResponse, error) {
	if err := refuseInvertedRanges(compares, successOps, failureOps); err != nil {
		return nil, err
	}
	if opsOrComparesTouchHardConfined(compares, successOps, failureOps) {
		return nil, &HardConfinedKeyError{Key: hardConfinedPrefixesLabel}
	}
	var revision int64
	if ranges := tenantRangesToProbe(compares, successOps, failureOps); len(ranges) > 0 {
		probe, err := h.TransactionServicer.Execute(ctx, nil, probeOps(ranges), nil)
		if err != nil {
			return nil, err
		}
		if err := refuseHeldRecords(probe.Responses); err != nil {
			return nil, err
		}
		revision = probe.Revision
	}
	var resp *TransactionResponse
	var err error
	if deleted := tenantRangesDeleted(successOps, failureOps); len(deleted) > 0 {
		resp, err = executeDeletes(ctx, revision, deleted, compares, successOps, failureOps, run)
	} else {
		resp, err = run(ctx, compares, successOps, failureOps)
	}
	if resp != nil {
		stripHardConfined(resp.Responses)
	}
	return resp, err
}

// executeDeletes runs a transaction whose ranged deletes cover the ranges
// deleted, which held no confined record at revision. The transaction itself
// compares that no key was created in them since, so a record committed after
// that read is never removed: when a key was created, the ranges are read
// again in the same entry and the transaction is refused, if they hold a
// confined record, or tried at the new revision.
//
// The caller's success ops stay at the top level, where the wrapped service's
// decorators count the bytes they store. Its failure ops run nested, under the
// compare that tells which condition failed, so failure ops that put are
// refused here: their bytes would not be counted.
func executeDeletes(ctx context.Context, revision int64, deleted [][2][]byte, compares []Compare, successOps, failureOps []Op, run executeFunc) (*TransactionResponse, error) {
	if len(compares) == 0 {
		// Nothing selects the failure ops.
		failureOps = nil
	}
	if puts(failureOps) {
		return nil, &HardConfinedKeyError{Key: hardConfinedPrefixesLabel}
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		unchanged := make([]Compare, len(deleted), len(deleted)+len(compares))
		for i, r := range deleted {
			unchanged[i] = Compare{Key: r[0], RangeEnd: r[1], Target: CompareCreateRevision, Result: CompareLess, CreateRevision: revision + 1}
		}
		resp, err := run(ctx, append(unchanged, compares...), successOps, []Op{{Type: OpTxn, Txn: &TxnOp{
			Compares: unchanged, Success: failureOps, Failure: probeOps(deleted),
		}}})
		if err != nil || resp == nil || resp.Succeeded {
			return resp, err
		}
		if len(resp.Responses) != 1 || resp.Responses[0].Txn == nil {
			return nil, &TransactionResultError{Err: &TransactionResultShapeError{Ops: 1, Answers: len(resp.Responses)}}
		}
		answer := resp.Responses[0].Txn
		if answer.Succeeded {
			// The caller's own compares failed.
			resp.Responses = answer.Responses
			return resp, nil
		}
		if err := refuseHeldRecords(answer.Responses); err != nil {
			return nil, err
		}
		revision = resp.Revision
	}
}

func (h *hardConfinedTxn) ExecuteEntity(ctx context.Context, req *TransactionEntityRequest) (*TransactionEntityResponse, error) {
	if entityTxnTouchesHardConfined(req) {
		return nil, &HardConfinedKeyError{Key: hardConfinedPrefixesLabel}
	}
	return h.TransactionServicer.ExecuteEntity(ctx, req)
}

// hardConfinedBatch wraps a BatchServicer, refusing any Execute /
// ExecuteWithMode whose operations touch the hard-confined namespace
// before the batch is ever proposed.
//
// ExecuteEntity is NOT promoted through embedding, for the same reason
// TransactionServicer.ExecuteEntity is overridden on hardConfinedTxn: it
// proposes directly against the host rather than calling this interface's
// Execute/ExecuteWithMode.
//
// Import is the one surface this wrapper cannot confine from the outside:
// it parses a caller-supplied file into rows and proposes the resulting
// encoded ops directly, the same way ExecuteEntity does, so there is no
// "ops" value for Execute's own check to inspect before Import has
// already built and proposed them. NewHardConfinedBatch instead installs a
// row-key guard on the wrapped value through ImportKeyGuardSetter (when it
// satisfies that interface), which importRecords consults per row before a
// write for a hard-confined key is ever proposed. Import itself still gets
// an explicit override below -- a thin passthrough when the guard
// installed, an outright refusal when it could not -- so it is not
// silently promoted through embedding the way it would be if this type
// relied on the embedded BatchServicer alone; the confinement happens one
// layer down, at the proposal site, which is where Import's own
// vulnerability lives.
type hardConfinedBatch struct {
	BatchServicer

	// importGuardInstalled records whether NewHardConfinedBatch was able to
	// install the row-key guard on the wrapped value. false for any
	// BatchServicer that does not satisfy ImportKeyGuardSetter -- a test
	// double with no confinement needs of its own, or a future alternate
	// implementation that forgot to -- in which case Import has no way to
	// confine itself and must refuse rather than import unguarded.
	importGuardInstalled bool
}

// ImportKeyGuardSetter is satisfied by a BatchServicer that can accept an
// externally-supplied row-key guard for Import to consult per row before
// proposing a write. *BatchService is the one production implementation;
// NewHardConfinedBatch installs the hard-confinement guard through this
// interface when the wrapped value satisfies it, so a future alternate
// BatchServicer implementation opts in the same way, rather than this
// package needing to know its concrete type. A BatchServicer that does not
// satisfy it gets Import refused outright (see
// HardConfinedImportGuardUnavailableError): there is no other way to
// confine its writes.
type ImportKeyGuardSetter interface {
	// SetImportKeyGuard installs (or clears, with nil) the guard Import
	// consults for each row's storage key before proposing its write.
	SetImportKeyGuard(guard func(key string) error)
}

// NewHardConfinedBatch wraps svc, or returns nil unchanged so a resolver
// that found no service configured for a scope keeps reporting that
// rather than a wrapped nil satisfying the interface. When svc satisfies
// ImportKeyGuardSetter, it also installs a row-key guard so Import --
// which proposes rows directly and never calls Execute -- refuses a
// hard-confined row instead of writing it. When svc does not satisfy it,
// no guard can be installed, and Import refuses outright
// (HardConfinedImportGuardUnavailableError) rather than importing with no
// confinement at all.
func NewHardConfinedBatch(svc BatchServicer) BatchServicer {
	if svc == nil {
		return nil
	}
	setter, ok := svc.(ImportKeyGuardSetter)
	if ok {
		setter.SetImportKeyGuard(hardConfinedImportKeyGuard)
	}
	return &hardConfinedBatch{BatchServicer: svc, importGuardInstalled: ok}
}

// hardConfinedImportKeyGuard is the *BatchService row-key guard
// NewHardConfinedBatch installs: it refuses the exact same keys Put/
// PutIfAbsent would refuse through hardConfinedKV.
func hardConfinedImportKeyGuard(key string) error {
	if isHardConfinedKey(key) {
		return &HardConfinedKeyError{Key: key}
	}
	return nil
}

// HardConfinedImportGuardUnavailableError is returned by Import when the
// wrapped BatchServicer is not a *BatchService, so NewHardConfinedBatch
// could not install the row-key guard Import relies on for confinement.
// Refusing is the fail-closed choice: importing unguarded would let a row
// naming the cluster CA's key material through with no check at all.
type HardConfinedImportGuardUnavailableError struct{}

// Error returns a human-readable description.
func (e *HardConfinedImportGuardUnavailableError) Error() string {
	return "service: Import has no hard-confinement guard to enforce on this BatchServicer and refuses rather than import unguarded"
}

// refuseHeldRecords refuses ops when a range they cover holds a confined
// record. A batch removes only the key a delete names, never the rest of its
// range, so a record created after this read stays.
func (h *hardConfinedBatch) refuseHeldRecords(ctx context.Context, ops []Op) error {
	ranges := tenantRangesToProbe(nil, ops)
	if len(ranges) == 0 {
		return nil
	}
	resp, err := h.BatchServicer.Execute(ctx, probeOps(ranges))
	if err != nil {
		return err
	}
	return refuseHeldRecords(resp.Responses)
}

func (h *hardConfinedBatch) Execute(ctx context.Context, ops []Op) (*BatchResponse, error) {
	if opsOrComparesTouchHardConfined(nil, ops) {
		return nil, &HardConfinedKeyError{Key: hardConfinedPrefixesLabel}
	}
	if err := h.refuseHeldRecords(ctx, ops); err != nil {
		return nil, err
	}
	resp, err := h.BatchServicer.Execute(ctx, ops)
	if resp != nil {
		stripHardConfined(resp.Responses)
	}
	return resp, err
}

func (h *hardConfinedBatch) ExecuteWithMode(ctx context.Context, ops []Op, mode writemode.Mode) (*BatchResponse, error) {
	if opsOrComparesTouchHardConfined(nil, ops) {
		return nil, &HardConfinedKeyError{Key: hardConfinedPrefixesLabel}
	}
	if err := h.refuseHeldRecords(ctx, ops); err != nil {
		return nil, err
	}
	resp, err := h.BatchServicer.ExecuteWithMode(ctx, ops, mode)
	if resp != nil {
		stripHardConfined(resp.Responses)
	}
	return resp, err
}

func (h *hardConfinedBatch) ExecuteEntity(ctx context.Context, req *BatchEntityRequest) (*BatchEntityResponse, error) {
	if req != nil {
		for _, op := range req.Ops {
			if key := EntityKey(op.EntityType, op.ID); isHardConfinedKey(key) {
				return nil, &HardConfinedKeyError{Key: key}
			}
		}
	}
	return h.BatchServicer.ExecuteEntity(ctx, req)
}

// ImportBegin, ImportAppend and ImportAbort are declared explicitly rather
// than relying on promotion through embedding -- but unlike ImportCommit
// below, none of the three needs importGuardInstalled: they only ever
// write to the hidden \x00qrdb.import/ session namespace
// (batch_import_session.go), never to a caller-chosen key, so there is
// nothing for the row-key guard to confine here. They are still declared
// directly so a reviewer -- and TestHardConfinedDecorators_OverrideEveryInterfaceMethod
// -- sees that absence stated, not merely inferred from its being missing.
func (h *hardConfinedBatch) ImportBegin(ctx context.Context, opts ImportOptions) (string, error) {
	return h.BatchServicer.ImportBegin(ctx, opts)
}

func (h *hardConfinedBatch) ImportAppend(ctx context.Context, sessionID string, seq uint64, chunk []byte) error {
	return h.BatchServicer.ImportAppend(ctx, sessionID, seq, chunk)
}

func (h *hardConfinedBatch) ImportAbort(ctx context.Context, sessionID string) error {
	return h.BatchServicer.ImportAbort(ctx, sessionID)
}

// ImportCommit is declared explicitly rather than relying on promotion
// through embedding: the actual confinement happens one layer down, via
// the row-key guard NewHardConfinedBatch installs on a wrapped
// *BatchService (see above), so this delegates straight through ONLY when
// that guard was actually installed. When it was not -- the wrapped value
// is some other BatchServicer, a test double or a future alternate
// implementation -- there is no confinement for ImportCommit to rely on at
// all, and committing anyway would silently let a row naming the cluster
// CA's key material through, so this refuses instead. ImportCommit ends by
// calling the same importRecords path a single-message import once did
// (the session's staged chunks, concatenated, stand in for that one file),
// proposing rows directly rather than through Execute, which is why it
// needs this guard and the three verbs above do not.
func (h *hardConfinedBatch) ImportCommit(ctx context.Context, sessionID string) (*ImportResult, error) {
	if !h.importGuardInstalled {
		return nil, &HardConfinedImportGuardUnavailableError{}
	}
	return h.BatchServicer.ImportCommit(ctx, sessionID)
}

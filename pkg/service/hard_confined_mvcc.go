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
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// hardConfinedMVCC wraps an MVCCKVServicer, extending hardConfinedKV's
// point-key and enumeration refusals (promoted through embedding, since
// MVCCKVServicer embeds KVServicer) with the same treatment over this
// interface's own revision-aware reads and ranges: a point-shaped read
// (GetRevision and friends) is refused outright, and Range strips the
// hard-confined key out of its result rather than refusing the whole
// call, matching hardConfinedKV's List/Scan.
//
// RestoreToRevision needs no override: it already refuses the entire
// internal key namespace unconditionally (see RestoreInternalKeyError and
// mvcc_restore.go), which is a superset of the hard-confined namespace.
// Compact and CurrentRevision take no key and need none either.
//
// KeepsRevisionHistory, CompactionPolicy and SetCompactionPolicy are
// forwarded to the wrapped servicer below, mirroring pkg/server's
// quotaMVCCService, which solves the identical problem for quota
// accounting: RevisionHistoryReporter and CompactionPolicyHolder are
// OPTIONAL capabilities other code discovers with a type assertion
// against whatever value it was handed, and wrapping unconditionally
// without forwarding them would silently break compaction-policy support
// for anything wrapped by this type.
type hardConfinedMVCC struct {
	hardConfinedKV
	mvcc MVCCKVServicer
}

// Compile-time interface checks.
var (
	_ CompactionPolicyHolder  = (*hardConfinedMVCC)(nil)
	_ RevisionHistoryReporter = (*hardConfinedMVCC)(nil)
	_ PrefixMover             = (*hardConfinedMVCC)(nil)
)

// NewHardConfinedMVCC wraps svc, or returns nil unchanged so a resolver
// that found no service configured for a scope keeps reporting that
// rather than a wrapped nil satisfying the interface.
func NewHardConfinedMVCC(svc MVCCKVServicer) MVCCKVServicer {
	if svc == nil {
		return nil
	}
	return &hardConfinedMVCC{hardConfinedKV: hardConfinedKV{KVServicer: svc}, mvcc: svc}
}

// KeepsRevisionHistory forwards to the wrapped servicer; one that cannot
// report is assumed to keep history, matching quotaMVCCService's default.
func (h *hardConfinedMVCC) KeepsRevisionHistory() bool {
	r, ok := h.mvcc.(RevisionHistoryReporter)
	return !ok || r.KeepsRevisionHistory()
}

// HasLeader forwards to the wrapped servicer; one that cannot report has
// no leader to vouch for a require-leader stream.
func (h *hardConfinedMVCC) HasLeader() bool {
	return ReportsLeader(h.mvcc)
}

// ReservesZeroNamespace forwards to the wrapped servicer.
func (h *hardConfinedMVCC) ReservesZeroNamespace() bool {
	return ReservesZeroNamespace(h.mvcc)
}

// CompactionPolicy forwards to the wrapped servicer: a policy is no
// storage, so there is nothing of the cluster CA's for this wrapper to
// confine here.
func (h *hardConfinedMVCC) CompactionPolicy(ctx context.Context) (*compaction.Policy, error) {
	p, ok := h.mvcc.(CompactionPolicyHolder)
	if !ok {
		return nil, nil
	}
	return p.CompactionPolicy(ctx)
}

// MovePrefix refuses, with *HardConfinedKeyError, a prefix move whose source
// or destination could reach a hard-confined key, or whose extra op or
// read-set compare names one, and otherwise forwards to the inner servicer's MovePrefix
// (*PrefixMoveUnsupportedError when it has none).
func (h *hardConfinedMVCC) MovePrefix(ctx context.Context, req *MovePrefixRequest) (int64, error) {
	if req != nil {
		for _, p := range []string{req.Src, req.Dst} {
			if rootConfinedPrefixOverlaps(p) || isHardConfinedWholeKey(p) {
				return 0, &HardConfinedKeyError{Key: p}
			}
		}
		for _, op := range req.Ops {
			if isHardConfinedKey(string(op.Key)) {
				return 0, &HardConfinedKeyError{Key: string(op.Key)}
			}
		}
		// A compare is an existence oracle over the key it names.
		for _, c := range req.Compares {
			if isHardConfinedKey(string(c.Key)) {
				return 0, &HardConfinedKeyError{Key: string(c.Key)}
			}
		}
	}
	mover, ok := h.mvcc.(PrefixMover)
	if !ok {
		return 0, &PrefixMoveUnsupportedError{}
	}
	if err := ValidateMovePrefix(req); err != nil {
		return 0, err
	}
	req, err := h.pinTenantMove(ctx, req)
	if err != nil {
		return 0, err
	}
	return mover.MovePrefix(ctx, req)
}

// pinTenantMove refuses a move that would carry a record confined in a
// tenant's namespace away, or put a key where one belongs. Only a prefix that
// can span a tenant's namespace needs the look: its keys are listed, and the
// request returned moves exactly those. It compares that each still exists,
// and the move itself refuses any other number of keys, so none can join the
// source between the look and the move.
func (h *hardConfinedMVCC) pinTenantMove(ctx context.Context, req *MovePrefixRequest) (*MovePrefixRequest, error) {
	if !tenantConfinedPrefixOverlaps(req.Src) && !tenantConfinedPrefixOverlaps(req.Dst) {
		return req, nil
	}
	kvs, _, _, err := h.mvcc.Range(ctx, []byte(req.Src), []byte(confinedPrefixEnd(req.Src)), WithKeysOnly())
	if err != nil {
		return nil, err
	}
	pinned := *req
	pinned.Compares = append([]Compare(nil), req.Compares...)
	for _, kv := range kvs {
		key := string(kv.Key)
		if isHardConfinedKey(key) || isHardConfinedKey(req.Dst+key[len(req.Src):]) {
			return nil, &HardConfinedKeyError{Key: hardConfinedPrefixesLabel}
		}
		pinned.Compares = append(pinned.Compares, Compare{Key: kv.Key, Target: CompareVersion, Result: CompareGreater})
	}
	if int64(len(kvs)) != req.ExpectedKeys {
		return nil, &CommandConflictError{Message: fmt.Sprintf("move of prefix %q: live count %d, expected %d", req.Src, len(kvs), req.ExpectedKeys)}
	}
	return &pinned, nil
}

// SetCompactionPolicy forwards to the wrapped servicer.
func (h *hardConfinedMVCC) SetCompactionPolicy(ctx context.Context, policy *compaction.Policy) error {
	p, ok := h.mvcc.(CompactionPolicyHolder)
	if !ok {
		return &CompactionPolicyUnavailableError{}
	}
	return p.SetCompactionPolicy(ctx, policy)
}

func (h *hardConfinedMVCC) PutWithLease(ctx context.Context, key string, value []byte, leaseID int64) (*KeyValue, error) {
	if isHardConfinedKey(key) {
		return nil, &HardConfinedKeyError{Key: key}
	}
	return h.mvcc.PutWithLease(ctx, key, value, leaseID)
}

func (h *hardConfinedMVCC) PutWithLeaseAndMode(ctx context.Context, key string, value []byte, leaseID int64, mode writemode.Mode) (*KeyValue, error) {
	if isHardConfinedKey(key) {
		return nil, &HardConfinedKeyError{Key: key}
	}
	return h.mvcc.PutWithLeaseAndMode(ctx, key, value, leaseID, mode)
}

func (h *hardConfinedMVCC) GetRevision(ctx context.Context, key string) (*KeyValue, error) {
	if isHardConfinedKey(key) {
		return nil, &HardConfinedKeyError{Key: key}
	}
	return h.mvcc.GetRevision(ctx, key)
}

func (h *hardConfinedMVCC) GetRevisionWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) (*KeyValue, error) {
	if isHardConfinedKey(key) {
		return nil, &HardConfinedKeyError{Key: key}
	}
	return h.mvcc.GetRevisionWithConsistency(ctx, key, opts)
}

func (h *hardConfinedMVCC) GetAtRevision(ctx context.Context, key string, revision int64) (*KeyValue, error) {
	if isHardConfinedKey(key) {
		return nil, &HardConfinedKeyError{Key: key}
	}
	return h.mvcc.GetAtRevision(ctx, key, revision)
}

func (h *hardConfinedMVCC) GetAtRevisionWithConsistency(ctx context.Context, key string, revision int64, opts consistency.ReadOptions) (*KeyValue, error) {
	if isHardConfinedKey(key) {
		return nil, &HardConfinedKeyError{Key: key}
	}
	return h.mvcc.GetAtRevisionWithConsistency(ctx, key, revision, opts)
}

// Range filters the hard-confined key out of its result, mirroring
// hardConfinedKV's List/Scan: a wide-open "give me everything" range --
// which, over this UN-namespaced servicer, genuinely reaches
// "__sys:cluster_ca/..." in the underlying store, unlike a namespaced
// tenant view -- must not refuse outright just because that key happens
// to lie within it. The one exception is the point form (end empty, per
// MVCCKVServicer.Range's own "only the key at start" convention): that is
// a single-key read like Get, with nothing to filter, so it is refused
// outright instead.
//
// MVCCKVServicer.Range returns (kvs, count, revision, err) -- count
// BEFORE revision, per its own doc comment and MVCCKVService.Range's
// literal `return rr.KeyValues, rr.Count, rr.Revision, nil`. Binding them
// in the other order compiles (both are int64) and passed the review
// delta's own tests, because the fake test double encoded the identical
// swap; a live cell caught it by reporting the wrong revision.
//
// Count is corrected, not merely left at the underlying answer: a
// CountOnly caller (WithCountOnly, which returns no key-values at all)
// would otherwise learn whether the confined key falls within [start, end)
// purely from how the count changes across ranges, without ever seeing a
// key-value to filter. confinedCountInRange issues a second, bounded
// CountOnly query restricted to the overlap with the confined namespace --
// skipped entirely when [start, end) doesn't reach that namespace at all,
// which is every ordinary application range -- carrying the caller's own
// WithRevision through to it (a historical range must subtract only the
// confined records that existed AT that revision, not however many exist
// now), and that sub-query's count is what gets subtracted. A limited range
// is counted from the keys it answers instead (limitedVisibleRange).
func (h *hardConfinedMVCC) Range(ctx context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	if len(end) == 0 && isHardConfinedKey(string(start)) {
		return nil, 0, 0, &HardConfinedKeyError{Key: string(start)}
	}
	return h.visibleRange(ctx, start, end, opts, h.mvcc.Range)
}

func (h *hardConfinedMVCC) RangeWithConsistency(ctx context.Context, start, end []byte, opts consistency.ReadOptions, rangeOpts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	if len(end) == 0 && isHardConfinedKey(string(start)) {
		return nil, 0, 0, &HardConfinedKeyError{Key: string(start)}
	}
	return h.visibleRange(ctx, start, end, rangeOpts, func(ctx context.Context, s, e []byte, ro ...RangeOption) ([]*KeyValue, int64, int64, error) {
		return h.mvcc.RangeWithConsistency(ctx, s, e, opts, ro...)
	})
}

// rangeFunc is one of the wrapped servicer's range reads.
type rangeFunc func(ctx context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error)

// visibleRange answers a range from its visible keys. A count-only range or a
// page counts keys it does not return, so the confined ones among them are
// counted by a read of their own; a record committed between the two reads
// never takes the count below the keys answered.
func (h *hardConfinedMVCC) visibleRange(ctx context.Context, start, end []byte, opts []RangeOption, read rangeFunc) ([]*KeyValue, int64, int64, error) {
	resolved := ApplyRangeOptions(opts)
	returnsAll := !resolved.CountOnly && resolved.Page == nil
	if returnsAll && resolved.Limit > 0 {
		return limitedVisibleRange(ctx, start, end, resolved.Limit, opts, read)
	}
	kvs, count, revision, err := read(ctx, start, end, opts...)
	if err != nil {
		return nil, 0, 0, err
	}
	visible := filterHardConfinedKeyValues(kvs)
	if returnsAll {
		return visible, count - int64(len(kvs)-len(visible)), revision, nil
	}
	confined, err := h.confinedCountInRange(ctx, start, end, opts, read)
	if err != nil {
		return nil, 0, 0, err
	}
	return visible, max(count-confined, int64(len(visible))), revision, nil
}

// limitedVisibleRange answers the first limit visible keys of a range and
// their number, as an unwrapped store does for a limited range. Confined
// records use up the store's own limit, so while they leave the answer short
// the range is read again with a larger one. The answer is always one read's.
func limitedVisibleRange(ctx context.Context, start, end []byte, limit int64, opts []RangeOption, read rangeFunc) ([]*KeyValue, int64, int64, error) {
	for asked := limit; ; {
		kvs, _, revision, err := read(ctx, start, end, append(opts[:len(opts):len(opts)], WithLimit(asked))...)
		if err != nil {
			return nil, 0, 0, err
		}
		visible := filterHardConfinedKeyValues(kvs)
		if got := int64(len(kvs)); int64(len(visible)) >= limit || got < asked {
			visible = visible[:min(int64(len(visible)), limit)]
			return visible, int64(len(visible)), revision, nil
		}
		asked = 2*asked + 1
	}
}

// confinedCountInRange returns how many hard-confined keys fall within
// [start, end), via a dedicated sub-query restricted to the overlap of
// [start, end) with a confined prefix -- issued only when there is an
// overlap at all, so an ordinary application range that never touches a
// CA prefix costs nothing beyond the overlap check.
//
// The sub-query cannot use WithCountOnly: a confined prefix's overlap
// region holds BOTH its "material" record (hard-confined) and its
// "certificate" sibling (public, never confined -- see this package's
// own hard_confined_keys.go doc comment), and a raw store-level count
// over that region counts both. isHardConfinedKey is the precise filter
// filterHardConfinedKeyValues itself uses on the OUTER range's results,
// so the correction counted here must apply the identical filter to its
// own sub-query's results, or it would subtract one confined key too
// many for every CA prefix the outer range actually reaches.
//
// callerOpts' own WithRevision (if any) is carried through to the
// sub-query unchanged, so a historical range (GetAtRevision-shaped)
// subtracts only the confined records that existed at THAT revision, not
// however many exist at the current one.
func (h *hardConfinedMVCC) confinedCountInRange(ctx context.Context, start, end []byte, callerOpts []RangeOption, rangeFn rangeFunc) (int64, error) {
	ranges := hardConfinedOverlapRanges(start, end)
	if len(ranges) == 0 {
		return 0, nil
	}
	subOpts := []RangeOption{WithKeysOnly()}
	if resolved := ApplyRangeOptions(callerOpts); resolved.Revision != 0 {
		subOpts = append(subOpts, WithRevision(resolved.Revision))
	}
	var total int64
	for _, r := range ranges {
		kvs, _, _, err := rangeFn(ctx, r[0], r[1], subOpts...)
		if err != nil {
			return 0, err
		}
		for _, kv := range kvs {
			if kv != nil && isHardConfinedKey(string(kv.Key)) {
				total++
			}
		}
	}
	return total, nil
}

// filterHardConfinedKeyValues returns a new slice with any *KeyValue whose
// Key lies in the hard-confined namespace removed.
func filterHardConfinedKeyValues(kvs []*KeyValue) []*KeyValue {
	out := make([]*KeyValue, 0, len(kvs))
	for _, kv := range kvs {
		if kv == nil || isHardConfinedKey(string(kv.Key)) {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func (h *hardConfinedMVCC) Compact(ctx context.Context, revision int64) error {
	return h.mvcc.Compact(ctx, revision)
}

func (h *hardConfinedMVCC) CurrentRevision(ctx context.Context) (int64, error) {
	return h.mvcc.CurrentRevision(ctx)
}

func (h *hardConfinedMVCC) RestoreToRevision(ctx context.Context, req *RestoreRevisionRequest) (*RestoreRevisionResult, error) {
	return h.mvcc.RestoreToRevision(ctx, req)
}

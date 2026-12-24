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
	"fmt"
	"maps"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// quotaMVCCService wraps an MVCCKVServicer with storage-byte quota enforcement.
// The embedded quotaKVService supplies the accounted KVServicer surface
// (Put/Delete/PutEntity/...); the MVCC-only lease-bearing writes are accounted
// here, and the remaining MVCC read/maintenance operations pass straight
// through.
type quotaMVCCService struct {
	*quotaKVService
	mvcc service.MVCCKVServicer
}

// Compile-time interface checks.
var (
	_ service.MVCCKVServicer          = (*quotaMVCCService)(nil)
	_ service.CompactionPolicyHolder  = (*quotaMVCCService)(nil)
	_ service.RevisionHistoryReporter = (*quotaMVCCService)(nil)
	_ service.PrefixMover             = (*quotaMVCCService)(nil)
)

// newQuotaMVCCService wraps inner with storage-byte quota enforcement for the
// given tenant and limit (MaxStorageBytes).
func newQuotaMVCCService(inner service.MVCCKVServicer, acct *quota.Accountant, tenantID string, limit int64) *quotaMVCCService {
	return &quotaMVCCService{
		quotaKVService: newQuotaKVService(inner, acct, tenantID, limit),
		mvcc:           inner,
	}
}

// PutWithLease accounts len(value) bytes after admitting the write.
func (s *quotaMVCCService) PutWithLease(ctx context.Context, key string, value []byte, leaseID int64) (*service.KeyValue, error) {
	n := len(value)
	if err := s.reserve(ctx, n); err != nil {
		return nil, err
	}
	kv, err := s.mvcc.PutWithLease(ctx, key, value, leaseID)
	if err != nil {
		s.acct.Release(s.tenantID, int64(n))
		return nil, err
	}
	return kv, nil
}

// MovePrefix admits only the value bytes of the request's extra puts, then
// forwards to the inner service's server-side move
// (*service.PrefixMoveUnsupportedError when it has none). A failed move gives
// the reservation back only when its error proves nothing was stored
// (service.ErrNotStored); a move that committed (the SQLite gate's
// *sqliteCommittedUsageError) or whose outcome is unknown (a proposal
// timeout) keeps it, and the inner revision is returned with the error. The moved bytes are not charged again:
// they were charged when they were staged (Q5 A of
// docs/decisions/sqlite-vfs-build.md), and their source keys are deleted at
// the same revision. Destination bytes the move overwrites are not credited,
// as deletes are not credited (quotaTransactionService).
func (s *quotaMVCCService) MovePrefix(ctx context.Context, req *service.MovePrefixRequest) (int64, error) {
	mover, ok := s.mvcc.(service.PrefixMover)
	if !ok {
		return 0, &service.PrefixMoveUnsupportedError{}
	}
	n := 0
	if req != nil {
		n = opPutBytes(req.Ops)
	}
	if err := s.reserve(ctx, n); err != nil {
		return 0, err
	}
	rev, err := mover.MovePrefix(ctx, req)
	if err != nil && !writeApplied(err) {
		s.releaseIfProvenNotStored(err, n)
	}
	return rev, err
}

// PutWithLeaseAndMode accounts len(value) bytes after admitting the write.
func (s *quotaMVCCService) PutWithLeaseAndMode(ctx context.Context, key string, value []byte, leaseID int64, mode writemode.Mode) (*service.KeyValue, error) {
	n := len(value)
	if err := s.reserve(ctx, n); err != nil {
		return nil, err
	}
	kv, err := s.mvcc.PutWithLeaseAndMode(ctx, key, value, leaseID, mode)
	if err != nil {
		s.acct.Release(s.tenantID, int64(n))
		return nil, err
	}
	return kv, nil
}

// ---------------------------------------------------------------------------
// MVCC read/maintenance passthroughs (no accounting).
// ---------------------------------------------------------------------------

func (s *quotaMVCCService) GetRevision(ctx context.Context, key string) (*service.KeyValue, error) {
	return s.mvcc.GetRevision(ctx, key)
}

func (s *quotaMVCCService) GetRevisionWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) (*service.KeyValue, error) {
	return s.mvcc.GetRevisionWithConsistency(ctx, key, opts)
}

func (s *quotaMVCCService) GetAtRevision(ctx context.Context, key string, revision int64) (*service.KeyValue, error) {
	return s.mvcc.GetAtRevision(ctx, key, revision)
}

func (s *quotaMVCCService) GetAtRevisionWithConsistency(ctx context.Context, key string, revision int64, opts consistency.ReadOptions) (*service.KeyValue, error) {
	return s.mvcc.GetAtRevisionWithConsistency(ctx, key, revision, opts)
}

func (s *quotaMVCCService) Range(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	return s.mvcc.Range(ctx, start, end, opts...)
}

func (s *quotaMVCCService) RangeWithConsistency(ctx context.Context, start, end []byte, opts consistency.ReadOptions, rangeOpts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	return s.mvcc.RangeWithConsistency(ctx, start, end, opts, rangeOpts...)
}

func (s *quotaMVCCService) Compact(ctx context.Context, revision int64) error {
	return s.mvcc.Compact(ctx, revision)
}

// KeepsRevisionHistory forwards to the wrapped view; a view that cannot say
// keeps history.
func (s *quotaMVCCService) KeepsRevisionHistory() bool {
	r, ok := s.mvcc.(service.RevisionHistoryReporter)
	return !ok || r.KeepsRevisionHistory()
}

// HasLeader forwards to the wrapped view; a view that cannot say has none.
func (s *quotaMVCCService) HasLeader() bool {
	return service.ReportsLeader(s.mvcc)
}

// ReservesZeroNamespace forwards to the wrapped view.
func (s *quotaMVCCService) ReservesZeroNamespace() bool {
	return service.ReservesZeroNamespace(s.mvcc)
}

// CompactionPolicy forwards to the wrapped view: a policy is no storage.
func (s *quotaMVCCService) CompactionPolicy(ctx context.Context) (*compaction.Policy, error) {
	h, ok := s.mvcc.(service.CompactionPolicyHolder)
	if !ok {
		return nil, nil
	}
	return h.CompactionPolicy(ctx)
}

// SetCompactionPolicy forwards to the wrapped view.
func (s *quotaMVCCService) SetCompactionPolicy(ctx context.Context, policy *compaction.Policy) error {
	h, ok := s.mvcc.(service.CompactionPolicyHolder)
	if !ok {
		return &service.CompactionPolicyUnavailableError{}
	}
	return h.SetCompactionPolicy(ctx, policy)
}

func (s *quotaMVCCService) CurrentRevision(ctx context.Context) (int64, error) {
	return s.mvcc.CurrentRevision(ctx)
}

// RestoreToRevision accounts the storage a selective restore adds before
// applying it. A restore is a bulk write like any other and must not be a
// route around the tenant's storage limit: recreating keys deleted since the
// target revision grows the keyspace, and reverting to a larger historical
// value grows it too.
//
// The plan is priced with a dry run through the inner service, which is the
// only way to learn the size of a restore before committing to it, and the
// reservation covers the plan's gross written bytes. Deletes in the plan free
// storage, but they are not netted off: crediting them up front would let a
// plan that deletes early and writes late admit a peak footprint above the
// limit. Over-reserving is the conservative direction — it can refuse a
// restore that would have just fit, never admit one that does not.
//
// A SQLite database in the plan is priced by what its restore writes, not by
// its whole image. The plan lists every page of the image at the target
// revision (the dry run cannot know which pages differ), but the database's
// restore rewrites only the pages whose content differs from the target, and
// truncates the pages past the target's page count. Charging every listed
// page would bill a large database's whole size for a restore that changes a
// few pages, and the tenant's later writes would fail with SQLITE_FULL
// against bytes that were never written. So the reservation covers only the
// meta record and the pages the restore rewrites (each at its full length,
// like any write, so the admission stays conservative), an unchanged page
// costs nothing, and once the database's restore has committed the bytes it
// freed are credited: the values its rewrites replaced and the pages it
// truncated. The tenant's usage then moves by exactly the net change in the
// database's stored bytes. A database the pricing cannot read is charged its
// whole image and credited nothing, as before.
//
// A failed restore releases the whole reservation, unless the failure is a
// *service.RestorePartialError: part of the plan may then have committed,
// so only the bytes of its Unwritten changes (capped at the reservation)
// are released, every other change stays charged, and nothing is credited.
//
// A dry run is forwarded unaccounted: it writes nothing.
func (s *quotaMVCCService) RestoreToRevision(ctx context.Context, req *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	if req != nil && req.DryRun {
		return s.mvcc.RestoreToRevision(ctx, req)
	}

	// The plan, its apply and the credit run under one lock: a second
	// restore priced before the first applied would be credited the same
	// removed pages again.
	mu := s.restoreLock()
	mu.Lock()
	defer mu.Unlock()

	plan, err := s.mvcc.RestoreToRevision(ctx, restoreDryRunOf(req))
	if err != nil {
		return nil, err
	}

	price, err := s.priceRestore(ctx, plan)
	if err != nil {
		return nil, err
	}
	written := price.written()
	if written > 0 {
		if err := s.reserve(ctx, int(written)); err != nil {
			return nil, err
		}
	}

	result, err := s.mvcc.RestoreToRevision(ctx, req)
	if err != nil {
		release := written
		var partial *service.RestorePartialError
		if errors.As(err, &partial) {
			release = 0
			for _, c := range partial.Unwritten {
				release += price.charge[c.Key]
			}
			release = min(release, written)
		}
		if release > 0 {
			s.acct.Release(s.tenantID, release)
		}
		return nil, err
	}

	// Changes the compare-and-swap guard refused wrote nothing, so their share
	// of the reservation is given back. Without this a restore that conflicts
	// on most of its plan would leave the tenant charged for bytes no write
	// ever produced. A conflicted database removed nothing either, so only
	// the databases that committed have their removed pages credited.
	var unapplied int64
	conflicted := make(map[string]bool)
	for _, c := range result.Conflicts {
		unapplied += price.charge[c.Key]
		if db, ok := sqlitevfs.DatabaseOfKey([]byte(c.Key)); ok {
			conflicted[db] = true
		}
	}
	if unapplied > 0 {
		s.acct.Release(s.tenantID, unapplied)
	}
	var freed int64
	for db, n := range price.freed {
		if !conflicted[db] {
			freed += n
		}
	}
	if freed > 0 {
		s.acct.Sub(s.tenantID, freed)
	}

	return result, nil
}

// restorePrice is what a restore plan costs: the bytes each change writes,
// by key, and the bytes each SQLite database's restore removes, by database.
// restoreLockKey names one tenant's restores under one accountant.
type restoreLockKey struct {
	acct     *quota.Accountant
	tenantID string
}

// tenantRestoreLocks serialises a tenant's accounted restores. The quota wrapper is
// built per resolve, so the lock cannot live on it: two restores priced
// against the same state would each be credited the pages only one of them
// removes.
var tenantRestoreLocks = struct {
	sync.Mutex
	byTenant map[restoreLockKey]*sync.Mutex
}{byTenant: make(map[restoreLockKey]*sync.Mutex)}

// restoreLock returns the mutex that serialises the tenant's restores.
func (s *quotaMVCCService) restoreLock() *sync.Mutex {
	key := restoreLockKey{acct: s.acct, tenantID: s.tenantID}
	tenantRestoreLocks.Lock()
	defer tenantRestoreLocks.Unlock()
	mu, ok := tenantRestoreLocks.byTenant[key]
	if !ok {
		mu = new(sync.Mutex)
		tenantRestoreLocks.byTenant[key] = mu
	}
	return mu
}

type restorePrice struct {
	charge map[string]int64
	freed  map[string]int64
}

// written returns the bytes the plan writes in total.
func (p restorePrice) written() int64 {
	var n int64
	for _, b := range p.charge {
		n += b
	}
	return n
}

// priceRestore prices plan. A change outside the SQLite layout is charged the
// bytes it writes, as the plan states them. The changes of each SQLite
// database are priced together by priceDatabase.
func (s *quotaMVCCService) priceRestore(ctx context.Context, plan *service.RestoreRevisionResult) (restorePrice, error) {
	price := restorePrice{charge: make(map[string]int64, len(plan.Changes)), freed: make(map[string]int64)}
	var dbs []string
	byDB := make(map[string][]service.RestoreKeyChange)
	for _, c := range plan.Changes {
		db, ok := sqlitevfs.DatabaseOfKey([]byte(c.Key))
		if !ok {
			price.charge[c.Key] += c.ValueBytes
			continue
		}
		if _, seen := byDB[db]; !seen {
			dbs = append(dbs, db)
		}
		byDB[db] = append(byDB[db], c)
	}
	for _, db := range dbs {
		changes := byDB[db]
		charge, freed, err := s.priceDatabase(ctx, db, plan.Revision, changes)
		var tooLarge *service.RestoreScopeTooLargeError
		if errors.As(err, &tooLarge) {
			return price, err
		}
		if err != nil {
			// A database the pricing cannot read is charged its whole
			// image and credited nothing: over-charging is the direction
			// that never lets a restore past the limit.
			for _, c := range changes {
				price.charge[c.Key] = c.ValueBytes
			}
			continue
		}
		maps.Copy(price.charge, charge)
		if freed > 0 {
			price.freed[db] = freed
		}
	}
	return price, nil
}

// priceDatabase prices the restore of SQLite database db to revision rev,
// whose plan changes are changes (its meta record and the pages of its image
// at rev). It mirrors what the database's restore commits: with no meta at
// rev the database is removed whole; otherwise the meta record is rewritten,
// a page is rewritten only when its content now differs from its content at
// rev (an absent page reads as zeros), and the pages past rev's page count
// are removed. With a different page size at rev every current page is
// removed and every page of the image is charged.
//
// It returns the bytes each change writes, by key, and the bytes the restore
// frees: the pages it removes and the values its rewrites replace, so that
// once the restore commits the tenant's usage moves by exactly the change in
// the database's stored bytes.
func (s *quotaMVCCService) priceDatabase(ctx context.Context, db string, rev int64, changes []service.RestoreKeyChange) (map[string]int64, int64, error) {
	metaKey, err := sqlitevfs.MetaKey(db)
	if err != nil {
		return nil, 0, err
	}
	target, targetFound, err := s.restoreMeta(ctx, string(metaKey), rev)
	if err != nil {
		return nil, 0, err
	}
	current, currentFound, err := s.restoreMeta(ctx, string(metaKey), 0)
	if err != nil {
		return nil, 0, err
	}
	// The apply refuses a database whose current metadata declares more
	// keys than one restore may span; pricing refuses it first, before it
	// reads a page, so a forged page count cannot make it walk billions.
	for _, m := range []struct {
		meta  sqlitevfs.Meta
		found bool
	}{{current, currentFound}, {target, targetFound}} {
		if m.found && int64(m.meta.PageCount)+1 > int64(service.MaxRestoreKeys) {
			return nil, 0, &service.RestoreScopeTooLargeError{
				Limit: service.MaxRestoreKeys,
				Scope: fmt.Sprintf("sqlite database %q", db),
			}
		}
	}
	charge := make(map[string]int64, len(changes))
	if !targetFound && currentFound && removalPlan(changes) {
		// The database did not exist at rev: its restore deletes its
		// metadata, which removes the database, and writes nothing. The
		// plan is no image (it names no page and reverts to no
		// revision), so this is decided before the image check.
		for _, c := range changes {
			charge[c.Key] = 0
		}
		meta, _, err := s.valueAt(ctx, string(metaKey), 0)
		if err != nil {
			return nil, 0, err
		}
		pages, err := s.pageBytes(ctx, db, 1, current.PageCount)
		if err != nil {
			return nil, 0, err
		}
		return charge, int64(len(meta)) + pages, nil
	}
	if !imagePlan(changes, rev, target.PageCount) {
		// Not the image a database restore commits (the plan restores the
		// database's keys one by one): each change is charged as stated
		// and nothing is credited.
		for _, c := range changes {
			charge[c.Key] = c.ValueBytes
		}
		return charge, 0, nil
	}
	var freed int64
	if currentFound {
		meta, _, err := s.valueAt(ctx, string(metaKey), 0)
		if err != nil {
			return nil, 0, err
		}
		freed = int64(len(meta))
	}
	if !targetFound {
		// The database did not exist at rev: its restore removes it and
		// writes nothing.
		for _, c := range changes {
			charge[c.Key] = 0
		}
		if !currentFound {
			return charge, 0, nil
		}
		pages, err := s.pageBytes(ctx, db, 1, current.PageCount)
		if err != nil {
			return nil, 0, err
		}
		return charge, freed + pages, nil
	}
	resized := currentFound && current.PageSize != target.PageSize
	for _, c := range changes {
		if c.Key == string(metaKey) || resized {
			charge[c.Key] = c.ValueBytes
			continue
		}
		replaced, rewritten, err := s.pageRewrite(ctx, c.Key, rev, int(target.PageSize))
		if err != nil {
			return nil, 0, err
		}
		if rewritten {
			charge[c.Key] = c.ValueBytes
			freed += replaced
		} else {
			charge[c.Key] = 0
		}
	}
	if !currentFound {
		return charge, freed, nil
	}
	from := target.PageCount + 1
	if resized {
		from = 1
	}
	removed, err := s.pageBytes(ctx, db, from, current.PageCount)
	if err != nil {
		return nil, 0, err
	}
	return charge, freed + removed, nil
}

// imagePlan reports whether changes are the image of a database at rev
// with pages pages, as a database restore plans it: the meta record and
// one revert per page, every one to rev.
// removalPlan reports whether changes only delete keys: the plan of a
// database restored to a revision before it was created.
func removalPlan(changes []service.RestoreKeyChange) bool {
	if len(changes) == 0 {
		return false
	}
	for _, c := range changes {
		if c.Action != service.RestoreActionDelete {
			return false
		}
	}
	return true
}

func imagePlan(changes []service.RestoreKeyChange, rev int64, pages uint32) bool {
	if int64(len(changes)) != int64(pages)+1 {
		return false
	}
	for _, c := range changes {
		if c.Action != service.RestoreActionRevert || c.ToRevision != rev {
			return false
		}
	}
	return true
}

// restoreMeta reads db's meta record at rev, or the current one for rev 0.
// A meta record that is absent reports found false.
func (s *quotaMVCCService) restoreMeta(ctx context.Context, key string, rev int64) (sqlitevfs.Meta, bool, error) {
	value, found, err := s.valueAt(ctx, key, rev)
	if err != nil || !found {
		return sqlitevfs.Meta{}, false, err
	}
	var meta sqlitevfs.Meta
	if err := meta.UnmarshalBinary(value); err != nil {
		return sqlitevfs.Meta{}, false, err
	}
	return meta, true, nil
}

// pageRewrite reports whether the restore rewrites the page under key: it
// does when the page holds now something other than what it held at rev,
// reading an absent page as pageSize zero bytes, as the restore does. replaced
// is the length of the value a rewrite replaces (zero for an absent page).
func (s *quotaMVCCService) pageRewrite(ctx context.Context, key string, rev int64, pageSize int) (replaced int64, rewritten bool, err error) {
	want, found, err := s.valueAt(ctx, key, rev)
	if err != nil {
		return 0, false, err
	}
	if !found {
		want = make([]byte, pageSize)
	}
	have, found, err := s.valueAt(ctx, key, 0)
	if err != nil {
		return 0, false, err
	}
	if found {
		replaced = int64(len(have))
	} else {
		have = make([]byte, pageSize)
	}
	if bytes.Equal(have, want) {
		return 0, false, nil
	}
	return replaced, true, nil
}

// pageBytes returns the stored bytes of db's pages from..to, both inclusive;
// an absent page holds none.
func (s *quotaMVCCService) pageBytes(ctx context.Context, db string, from, to uint32) (int64, error) {
	var n int64
	if from == 0 || from > to {
		return 0, nil
	}
	for pgno := from; ; pgno++ {
		key, err := sqlitevfs.PageKey(db, pgno)
		if err != nil {
			return 0, err
		}
		value, _, err := s.valueAt(ctx, string(key), 0)
		if err != nil {
			return 0, err
		}
		n += int64(len(value))
		if pgno == to {
			break
		}
	}
	return n, nil
}

// valueAt reads key at revision rev, or its current value for rev 0. A key
// that does not exist reports found false and no error.
func (s *quotaMVCCService) valueAt(ctx context.Context, key string, rev int64) ([]byte, bool, error) {
	var (
		kv  *service.KeyValue
		err error
	)
	if rev > 0 {
		kv, err = s.mvcc.GetAtRevision(ctx, key, rev)
	} else {
		kv, err = s.mvcc.GetRevision(ctx, key)
	}
	var notFound interface{ KeyNotFound() string }
	// A key with no version at rev (one created after it) reads as a
	// missing revision, not a missing key: both mean it is absent there.
	var noRevision *service.RevisionNotFoundError
	switch {
	case errors.As(err, &notFound), errors.As(err, &noRevision):
		return nil, false, nil
	case err != nil:
		return nil, false, err
	case kv == nil:
		return nil, false, nil
	}
	return kv.Value, true, nil
}

// restoreDryRunOf returns a copy of req with DryRun set, used to price a
// restore before it is applied. A copy is taken rather than the caller's
// request mutated, so pricing never alters the request the caller passed in.
func restoreDryRunOf(req *service.RestoreRevisionRequest) *service.RestoreRevisionRequest {
	if req == nil {
		return nil
	}
	dry := *req
	dry.DryRun = true
	return &dry
}

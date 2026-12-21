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

package sqlitevfs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// RestoreLockTTL is the lease of the writer lock a guarded restore takes on
// each database it rewrites.
const RestoreLockTTL = 30 * time.Second

// LockResolver returns the lock service a guarded restore takes each
// rewritten database's writer lock through.
type LockResolver func() (LockServiceLocker, error)

// GuardedMVCC is an MVCC service over a store that holds SQLite databases.
// Its single-key writes refuse SQLite page and meta keys (RefuseKey): only a
// Store, through the transaction service or a prefix move, writes a
// database. Its RestoreToRevision restores each SQLite database the plan
// touches as one image through a Store, under the database's writer lock,
// with a generation bump, so an open connection never reads a half-restored
// database; every other key goes through the wrapped service.
type GuardedMVCC struct {
	service.MVCCKVServicer
	kv    ServiceKV
	txn   ServiceTxn
	locks LockResolver
}

// NewGuardedMVCC returns mvcc guarded for SQLite databases. kv and txn are
// the services a restore reads and rewrites the databases through (nil
// refuses a restore that touches a SQLite database); locks resolves the
// writer-lock service.
func NewGuardedMVCC(mvcc service.MVCCKVServicer, kv ServiceKV, txn ServiceTxn, locks LockResolver) *GuardedMVCC {
	return &GuardedMVCC{MVCCKVServicer: mvcc, kv: kv, txn: txn, locks: locks}
}

// GuardMVCC guards a composer's MVCC service for SQLite databases (see
// GuardedMVCC), reading and rewriting databases through mvcc itself and txn.
// A nil or already guarded mvcc is returned as is.
func GuardMVCC(mvcc service.MVCCKVServicer, txn service.TransactionServicer, locks LockResolver) service.MVCCKVServicer {
	if mvcc == nil {
		return nil
	}
	if _, ok := mvcc.(*GuardedMVCC); ok {
		return mvcc
	}
	kv, _ := mvcc.(ServiceKV)
	stxn, _ := txn.(ServiceTxn)
	return NewGuardedMVCC(mvcc, kv, stxn, locks)
}

// RestoreToRevision restores through Restore, rewriting databases through
// the guard's own services.
func (g *GuardedMVCC) RestoreToRevision(ctx context.Context, req *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	return g.Restore(ctx, req, g.kv, g.txn)
}

// Restore is RestoreToRevision with the services the rewritten Stores commit
// through: a caller that admits SQLite writes passes its gated ones.
func (g *GuardedMVCC) Restore(ctx context.Context, req *service.RestoreRevisionRequest, commitKV ServiceKV, commitTxn ServiceTxn) (*service.RestoreRevisionResult, error) {
	if req == nil {
		return g.MVCCKVServicer.RestoreToRevision(ctx, req)
	}
	if req.DryRun {
		plan, err := g.MVCCKVServicer.RestoreToRevision(ctx, req)
		if err != nil || plan == nil {
			return plan, err
		}
		dbs := restoredDatabases(plan.Changes)
		if len(dbs) == 0 {
			return plan, nil
		}
		changes, _, err := g.imageChanges(ctx, plan.Changes, dbs, req.Revision)
		if err != nil {
			return nil, err
		}
		priced := *plan
		priced.Changes = changes
		return &priced, nil
	}
	if g.kv == nil || g.txn == nil || commitKV == nil || commitTxn == nil {
		return g.restoreWithoutDatabases(ctx, req)
	}
	observed, err := g.kv.CurrentRevision(ctx)
	if err != nil {
		return nil, fmt.Errorf("sqlitevfs restore: current revision: %w", err)
	}
	planReq := *req
	planReq.DryRun = true
	plan, err := g.MVCCKVServicer.RestoreToRevision(ctx, &planReq)
	if err != nil || plan == nil {
		return plan, err
	}
	dbs := restoredDatabases(plan.Changes)
	if len(dbs) == 0 {
		// The plan holds no SQLite change, but a SQLite write may have
		// landed since it was computed: delegate only the keys the plan
		// inspected, so the inner restore never recomputes a plan that
		// restores a database's pages key by key.
		result := &service.RestoreRevisionResult{Revision: plan.Revision, Changes: plan.Changes, Skipped: plan.Skipped}
		if err := g.restoreOtherKeys(ctx, req, plan.Changes, nil, result); err != nil {
			return nil, err
		}
		result.Conflicted = len(result.Conflicts)
		return result, nil
	}
	changes, plain, err := g.imageChanges(ctx, plan.Changes, dbs, req.Revision)
	if err != nil {
		return nil, err
	}
	dbs = sqliteDatabases(changes, plain)
	result := &service.RestoreRevisionResult{
		Revision: plan.Revision,
		Changes:  changes,
		Skipped:  plan.Skipped,
	}
	// Every SQLite restore prerequisite resolves before the first write:
	// a failure here returns with nothing written, so a plain error stays
	// truthful and the caller's quota may release the whole restore.
	backend, err := NewServiceBackend(commitKV, commitTxn)
	if err != nil {
		return nil, fmt.Errorf("sqlitevfs restore: %w", err)
	}
	if g.locks == nil {
		return nil, errors.New("sqlitevfs restore: no lock service for the writer lock")
	}
	lockSvc, err := g.locks()
	if err != nil {
		return nil, fmt.Errorf("sqlitevfs restore: lock service: %w", err)
	}
	holder, err := restoreHolder()
	if err != nil {
		return nil, err
	}
	writer, err := NewLockServiceWriter(lockSvc, holder, RestoreLockTTL)
	if err != nil {
		return nil, fmt.Errorf("sqlitevfs restore: writer lock: %w", err)
	}
	// changes, not plan.Changes: they hold the database changes as priced,
	// so a partial failure names what the caller reserved for them.
	if err := g.restoreOtherKeys(ctx, req, changes, plain, result); err != nil {
		return nil, err
	}
	conflicted := make(map[string]bool)
	for i, db := range dbs {
		store, err := NewStore(backend, db, WithWriterLock(writer))
		switch {
		case err != nil:
		case req.Force:
			_, err = store.RestoreToRevision(ctx, req.Revision)
		default:
			_, err = store.RestoreToRevisionFrom(ctx, req.Revision, observed)
		}
		if err == nil {
			continue
		}
		if !req.Force && (errors.Is(err, ErrSnapshotChanged) || errors.Is(err, ErrBusy)) {
			conflicted[db] = true
			continue
		}
		// The databases before this one committed (or were conflicted and
		// wrote nothing) and this one's outcome is unknown: only the
		// changes of conflicted databases and of databases not yet
		// attempted are proven unwritten.
		return nil, &service.RestorePartialError{
			Err:       fmt.Errorf("sqlitevfs restore: restore database %q to revision %d: %w", db, req.Revision, err),
			Unwritten: unwrittenChanges(changes, dbs[i+1:], conflicted),
		}
	}
	for _, c := range changes {
		db, ok := DatabaseOfKey([]byte(c.Key))
		switch {
		case !ok, plain[db]:
		case conflicted[db]:
			result.Conflicts = append(result.Conflicts, c)
		default:
			result.Applied++
		}
	}
	result.Conflicted = len(result.Conflicts)
	return result, nil
}

// restoreWithoutDatabases restores through the wrapped service when the
// guard has no services to rewrite a database through, refusing a plan
// that touches one: restoring its pages key by key would let an open
// connection read a half-restored database.
func (g *GuardedMVCC) restoreWithoutDatabases(ctx context.Context, req *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	planReq := *req
	planReq.DryRun = true
	plan, err := g.MVCCKVServicer.RestoreToRevision(ctx, &planReq)
	if err != nil || plan == nil {
		return plan, err
	}
	if dbs := restoredDatabases(plan.Changes); len(dbs) > 0 {
		return nil, fmt.Errorf("sqlitevfs restore: database %q: %w", dbs[0], ErrRestoreUnsupported)
	}
	result := &service.RestoreRevisionResult{Revision: plan.Revision, Changes: plan.Changes, Skipped: plan.Skipped}
	if err := g.restoreOtherKeys(ctx, req, plan.Changes, nil, result); err != nil {
		return nil, err
	}
	result.Conflicted = len(result.Conflicts)
	return result, nil
}

// restoreOtherKeys restores, through the wrapped service, exactly the keys
// outside sqlite/ that the plan's changes name, and adds the outcome to
// result. It never hands the inner restore a prefix: a prefix would be
// planned afresh and could pick up SQLite keys written after the plan.
//
// The other keys are restored before any database, so a failure here
// leaves every database change of changes unwritten. A failure the inner
// restore reports as a *service.RestoreApplyError came after some of the
// other keys committed, and which ones the error does not say: it returns
// as a *service.RestorePartialError naming only the database changes
// unwritten, so a quota wrapper keeps the charge of every other key and
// never refunds bytes that committed. Any other inner error came before
// the first write and returns unchanged.
func (g *GuardedMVCC) restoreOtherKeys(ctx context.Context, req *service.RestoreRevisionRequest, changes []service.RestoreKeyChange, plain map[string]bool, result *service.RestoreRevisionResult) error {
	var other []service.RestoreKeyChange
	var keys []string
	for _, c := range changes {
		// Keys under a sqlite/ name with no database (plain) are
		// ordinary keys.
		if db, ok := DatabaseOfKey([]byte(c.Key)); !ok || plain[db] {
			other = append(other, c)
			keys = append(keys, c.Key)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	if !req.Force && g.kv != nil && g.txn != nil {
		return g.casOtherKeys(ctx, req.Revision, changes, other, plain, result)
	}
	keysReq := *req
	keysReq.Prefix = ""
	keysReq.Keys = keys
	keysReq.DryRun = false
	applied, err := g.MVCCKVServicer.RestoreToRevision(ctx, &keysReq)
	if err != nil {
		var apply *service.RestoreApplyError
		if errors.As(err, &apply) {
			return &service.RestorePartialError{
				Err:       fmt.Errorf("sqlitevfs restore: restore keys outside sqlite/: %w", err),
				Unwritten: unwrittenChanges(changes, sqliteDatabases(changes, plain), nil),
			}
		}
		return err
	}
	if applied != nil {
		result.Applied += applied.Applied
		result.Conflicts = append(result.Conflicts, applied.Conflicts...)
	}
	return nil
}

// casOtherKeys applies each change to a key outside the page-store layout
// against the FromRevision the restore plan observed, as the inner service's
// compare-and-swap apply does: a key written since the plan is a conflict,
// never overwritten. Delegating the keys to the inner service instead would
// plan them again and swap against the newer revision.
func (g *GuardedMVCC) casOtherKeys(ctx context.Context, rev int64, changes, other []service.RestoreKeyChange, plain map[string]bool, result *service.RestoreRevisionResult) error {
	backend, err := NewServiceBackend(g.kv, g.txn)
	if err != nil {
		return fmt.Errorf("sqlitevfs restore: %w", err)
	}
	// Every value is read before the first write: a read failure returns
	// with nothing written.
	ops := make([]service.Op, len(other))
	for i, c := range other {
		key := []byte(c.Key)
		if c.Action == service.RestoreActionDelete {
			ops[i] = service.Op{Type: service.OpDelete, Key: key}
			continue
		}
		value, found, err := backend.GetAt(ctx, key, rev)
		if err != nil {
			return fmt.Errorf("sqlitevfs restore: key %q at revision %d: %w", c.Key, rev, err)
		}
		if !found {
			return fmt.Errorf("sqlitevfs restore: key %q has no value at revision %d", c.Key, rev)
		}
		ops[i] = service.Op{Type: service.OpPut, Key: key, Value: value}
	}
	for i, c := range other {
		guard := service.Compare{Key: []byte(c.Key), Target: service.CompareModRevision, Result: service.CompareEqual, ModRevision: c.FromRevision}
		resp, err := g.txn.Execute(ctx, []service.Compare{guard}, []service.Op{ops[i]}, nil)
		if err != nil {
			// This key's outcome is unknown; the keys after it and every
			// database change are proven unwritten.
			return &service.RestorePartialError{
				Err:       fmt.Errorf("sqlitevfs restore: restore key %q: %w", c.Key, err),
				Unwritten: append(append([]service.RestoreKeyChange(nil), other[i+1:]...), unwrittenChanges(changes, sqliteDatabases(changes, plain), nil)...),
			}
		}
		if resp == nil || !resp.Succeeded {
			result.Conflicts = append(result.Conflicts, c)
			continue
		}
		result.Applied++
	}
	return nil
}

// ErrRestoreUnsupported refuses a restore that touches a SQLite database on
// an MVCC service with no transaction service to rewrite it through.
var ErrRestoreUnsupported = errors.New("restoring a SQLite database needs a transaction service")

// restoreHolder returns a fresh writer-lock holder id for one restore.
func restoreHolder() (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("sqlitevfs restore: holder id: %w", err)
	}
	return "sqlite-restore-" + hex.EncodeToString(raw[:]), nil
}

// restoredDatabases returns, in first-seen order, each SQLite database a
// restore plan touches.
func restoredDatabases(changes []service.RestoreKeyChange) []string {
	var dbs []string
	seen := make(map[string]struct{})
	for _, c := range changes {
		db, ok := DatabaseOfKey([]byte(c.Key))
		if !ok {
			continue
		}
		if _, dup := seen[db]; dup {
			continue
		}
		seen[db] = struct{}{}
		dbs = append(dbs, db)
	}
	return dbs
}

// sqliteDatabases lists the databases the changes restore, leaving out the
// sqlite/ names that hold no database (plain): their keys are ordinary.
func sqliteDatabases(changes []service.RestoreKeyChange, plain map[string]bool) []string {
	dbs := restoredDatabases(changes)
	out := dbs[:0]
	for _, db := range dbs {
		if !plain[db] {
			out = append(out, db)
		}
	}
	return out
}

// unwrittenChanges returns the SQLite changes of a restore plan that a
// failed restore proved it never wrote: those of the databases it had not
// yet attempted and of the databases it found conflicted. Non-SQLite keys,
// already applied before the databases, are never in the result.
func unwrittenChanges(changes []service.RestoreKeyChange, notAttempted []string, conflicted map[string]bool) []service.RestoreKeyChange {
	skip := make(map[string]bool, len(notAttempted)+len(conflicted))
	for _, db := range notAttempted {
		skip[db] = true
	}
	for db := range conflicted {
		skip[db] = true
	}
	var out []service.RestoreKeyChange
	for _, c := range changes {
		if db, ok := DatabaseOfKey([]byte(c.Key)); ok && skip[db] {
			out = append(out, c)
		}
	}
	return out
}

// imageChanges replaces the plan's per-key changes of each database in dbs
// with what restoring that database whole to rev does, which its metadata
// record at rev and now decides:
//   - present at rev: every key of its image at rev is written, a revert
//     when the database exists now and a recreate when it does not;
//   - absent at rev, present now: the restore removes the database, one
//     delete of its metadata record that writes no bytes;
//   - absent at both: the restore writes nothing and lists no change.
//
// A name under sqlite/ whose meta key exists at neither revision is no
// database: its keys were written as ordinary keys, so its changes pass
// through as planned and its name is returned in plain, for the apply to
// restore those keys as ordinary keys.
func (g *GuardedMVCC) imageChanges(ctx context.Context, changes []service.RestoreKeyChange, dbs []string, rev int64) ([]service.RestoreKeyChange, map[string]bool, error) {
	if g.kv == nil || g.txn == nil {
		return nil, nil, fmt.Errorf("sqlitevfs restore: database %q: %w", dbs[0], ErrRestoreUnsupported)
	}
	backend, err := NewServiceBackend(g.kv, g.txn)
	if err != nil {
		return nil, nil, fmt.Errorf("sqlitevfs restore: %w", err)
	}
	now, err := backend.Revision(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("sqlitevfs restore: current revision: %w", err)
	}
	plain := make(map[string]bool)
	out := make([]service.RestoreKeyChange, 0, len(changes))
	for _, c := range changes {
		if _, ok := DatabaseOfKey([]byte(c.Key)); !ok {
			out = append(out, c)
		}
	}
	for _, db := range dbs {
		store, err := NewStore(backend, db)
		if err != nil {
			return nil, nil, fmt.Errorf("sqlitevfs restore: database %q: %w", db, err)
		}
		_, atTarget, err := backend.GetAt(ctx, store.metaKey, rev)
		if err != nil {
			return nil, nil, fmt.Errorf("sqlitevfs restore: meta of %q at revision %d: %w", db, rev, err)
		}
		_, current, err := backend.GetAt(ctx, store.metaKey, now)
		if err != nil {
			return nil, nil, fmt.Errorf("sqlitevfs restore: meta of %q at revision %d: %w", db, now, err)
		}
		var image []ImageKey
		action := service.RestoreActionRevert
		switch {
		case !atTarget && !current:
			plain[db] = true
			for _, c := range changes {
				if name, ok := DatabaseOfKey([]byte(c.Key)); ok && name == db {
					out = append(out, c)
				}
			}
			continue
		case !atTarget:
			action = service.RestoreActionDelete
			image = []ImageKey{{Key: string(store.metaKey)}}
		default:
			if !current {
				action = service.RestoreActionRecreate
			}
			if image, err = store.ImageAt(ctx, rev); err != nil {
				return nil, nil, fmt.Errorf("sqlitevfs restore: image of %q at revision %d: %w", db, rev, err)
			}
		}
		// Several databases, each under the cap, may not together exceed
		// it: the whole plan is bounded before anything is committed or
		// reserved.
		if len(out)+len(image) > service.MaxRestoreKeys {
			return nil, nil, &service.RestoreScopeTooLargeError{Limit: service.MaxRestoreKeys, Scope: "restore plan"}
		}
		for _, k := range image {
			c := service.RestoreKeyChange{Key: k.Key, Action: action, ToRevision: rev, ValueBytes: k.Bytes}
			if action == service.RestoreActionDelete {
				// A delete restores no version (and its image key
				// carries no bytes: it writes none).
				c.ToRevision = 0
			}
			out = append(out, c)
		}
	}
	return out, plain, nil
}

// MovePrefix forwards to the wrapped service's prefix move: a move is how a
// staged Store publishes, so it is not refused here.
func (g *GuardedMVCC) MovePrefix(ctx context.Context, req *service.MovePrefixRequest) (int64, error) {
	mover, ok := g.MVCCKVServicer.(service.PrefixMover)
	if !ok {
		return 0, &service.PrefixMoveUnsupportedError{}
	}
	return mover.MovePrefix(ctx, req)
}

// KeepsRevisionHistory forwards to the wrapped service.
func (g *GuardedMVCC) KeepsRevisionHistory() bool {
	r, ok := g.MVCCKVServicer.(service.RevisionHistoryReporter)
	return !ok || r.KeepsRevisionHistory()
}

// HasLeader forwards to the wrapped service.
func (g *GuardedMVCC) HasLeader() bool {
	return service.ReportsLeader(g.MVCCKVServicer)
}

// ReservesZeroNamespace forwards to the wrapped service.
func (g *GuardedMVCC) ReservesZeroNamespace() bool {
	return service.ReservesZeroNamespace(g.MVCCKVServicer)
}

// CompactionPolicy forwards to the wrapped service.
func (g *GuardedMVCC) CompactionPolicy(ctx context.Context) (*compaction.Policy, error) {
	h, ok := g.MVCCKVServicer.(service.CompactionPolicyHolder)
	if !ok {
		return nil, nil
	}
	return h.CompactionPolicy(ctx)
}

// SetCompactionPolicy forwards to the wrapped service.
func (g *GuardedMVCC) SetCompactionPolicy(ctx context.Context, policy *compaction.Policy) error {
	h, ok := g.MVCCKVServicer.(service.CompactionPolicyHolder)
	if !ok {
		return &service.CompactionPolicyUnavailableError{}
	}
	return h.SetCompactionPolicy(ctx, policy)
}

func (g *GuardedMVCC) Put(ctx context.Context, key string, value []byte) error {
	if err := RefuseKey([]byte(key)); err != nil {
		return err
	}
	return g.MVCCKVServicer.Put(ctx, key, value)
}

func (g *GuardedMVCC) PutWithMode(ctx context.Context, key string, value []byte, mode writemode.Mode) error {
	if err := RefuseKey([]byte(key)); err != nil {
		return err
	}
	return g.MVCCKVServicer.PutWithMode(ctx, key, value, mode)
}

func (g *GuardedMVCC) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := RefuseKey([]byte(key)); err != nil {
		return false, err
	}
	return g.MVCCKVServicer.PutIfAbsent(ctx, key, value)
}

func (g *GuardedMVCC) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if err := RefuseKey([]byte(key)); err != nil {
		return false, err
	}
	return g.MVCCKVServicer.CompareAndSwap(ctx, key, expected, next)
}

func (g *GuardedMVCC) Delete(ctx context.Context, key string) error {
	if err := RefuseKey([]byte(key)); err != nil {
		return err
	}
	return g.MVCCKVServicer.Delete(ctx, key)
}

func (g *GuardedMVCC) DeleteWithMode(ctx context.Context, key string, mode writemode.Mode) error {
	if err := RefuseKey([]byte(key)); err != nil {
		return err
	}
	return g.MVCCKVServicer.DeleteWithMode(ctx, key, mode)
}

func (g *GuardedMVCC) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if err := RefuseKey([]byte(key)); err != nil {
		return false, err
	}
	return g.MVCCKVServicer.CompareAndDelete(ctx, key, expected)
}

func (g *GuardedMVCC) PutWithLease(ctx context.Context, key string, value []byte, leaseID int64) (*service.KeyValue, error) {
	if err := RefuseKey([]byte(key)); err != nil {
		return nil, err
	}
	return g.MVCCKVServicer.PutWithLease(ctx, key, value, leaseID)
}

func (g *GuardedMVCC) PutWithLeaseAndMode(ctx context.Context, key string, value []byte, leaseID int64, mode writemode.Mode) (*service.KeyValue, error) {
	if err := RefuseKey([]byte(key)); err != nil {
		return nil, err
	}
	return g.MVCCKVServicer.PutWithLeaseAndMode(ctx, key, value, leaseID, mode)
}

// PutEntity refuses an entity whose key is a SQLite key, else delegates.
func (g *GuardedMVCC) PutEntity(ctx context.Context, req *service.PutEntityRequest) (*service.PutEntityResponse, error) {
	if req != nil {
		if err := RefuseEntityKey(req.EntityType, req.ID); err != nil {
			return nil, err
		}
	}
	return g.MVCCKVServicer.PutEntity(ctx, req)
}

// DeleteEntity refuses an entity whose key is a SQLite key, else delegates.
func (g *GuardedMVCC) DeleteEntity(ctx context.Context, req *service.DeleteEntityRequest) (*service.DeleteEntityResponse, error) {
	if req != nil {
		if err := RefuseEntityKey(req.EntityType, req.ID); err != nil {
			return nil, err
		}
	}
	return g.MVCCKVServicer.DeleteEntity(ctx, req)
}

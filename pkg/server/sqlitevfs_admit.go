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

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// sqliteAdmission holds the checkers and the usage recorder the SQLite VFS
// creation gate (row #926, o1) uses for every tenant: ents for the
// quota.FeatureSQLiteVFS entitlement, lim for the
// quota.ResourceSQLiteDatabases cap, usage for that resource's count.
type sqliteAdmission struct {
	ents  quota.EntitlementChecker
	lim   quota.Checker
	usage service.QuotaUsageRecorder
}

// newSQLiteAdmission builds the gate's checkers over the tenant service: its
// entitlements, a quota.Service over its quotas whose sqlite_databases
// counter reads the persisted usage, and its usage recorder. nil when
// tenantSvc is not all three.
func newSQLiteAdmission(tenantSvc tenant.TenantServicer) *sqliteAdmission {
	if tenantSvc == nil {
		return nil
	}
	ents, ok := tenantSvc.(quota.EntitlementChecker)
	if !ok {
		return nil
	}
	provider, ok := tenantSvc.(quota.QuotaProvider)
	if !ok {
		// Without a provider the gate is not built, and creation, the
		// entitlement and the key guard all go unchecked.
		provider = tenantRecordQuotas{svc: tenantSvc}
	}
	usage, ok := tenantSvc.(service.QuotaUsageRecorder)
	if !ok {
		return nil
	}
	lim, err := quota.NewService(provider, nil)
	if err != nil {
		return nil
	}
	lim.RegisterCounter(quota.ResourceSQLiteDatabases, func(ctx context.Context, tenantID string) (int64, error) {
		return tenantSvc.GetQuotaUsage(ctx, tenantID, quota.ResourceSQLiteDatabases)
	})
	return &sqliteAdmission{ents: ents, lim: lim, usage: usage}
}

// heldQuotas returns the limits the tenant of info is held to: by svc's own
// resolution, or, for a service that has none, the limits of the record and
// the registered default of each one it leaves out.
func heldQuotas(svc tenant.TenantServicer, info *tenant.TenantInfo) *quota.Quotas {
	if r, ok := svc.(interface {
		ResolveQuotas(info *tenant.TenantInfo) *quota.Quotas
	}); ok {
		return r.ResolveQuotas(info)
	}
	if info == nil {
		return quota.ResolveQuotas(nil, nil)
	}
	return quota.ResolveQuotas(info.Quotas, nil)
}

// tenantRecordQuotas is the quota.QuotaProvider of a tenant service that is
// not one itself.
type tenantRecordQuotas struct {
	svc tenant.TenantServicer
}

// Quotas implements quota.QuotaProvider.
func (p tenantRecordQuotas) Quotas(ctx context.Context, tenantID string) (*quota.Quotas, error) {
	info, err := p.svc.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return heldQuotas(p.svc, info), nil
}

// sqliteAdmitGate is the creation gate of one tenant's scope. The page store
// lives in the application (docs/sqlite-vfs/architecture.md), so the server
// never constructs a Store for a caller; it gates the write that creates a
// database where it lands: a commit (TransactionServicer.Execute) or a
// staged publish (MovePrefix) that puts sqlite/<db>/meta while it has no
// live value is admitted by sqlitevfs.Admit first, and a refusal writes
// nothing. Once applied, the create counts +1 in the tenant's
// sqlite_databases usage and a delete of a live meta record (a dropped
// database) counts -1. The admission read and the write are not atomic, so
// the cap is the soft bound sqlitevfs.Admit documents; the count itself
// follows the state each write applied over (record).
type sqliteAdmitGate struct {
	adm      *sqliteAdmission
	tenantID string
	backend  sqlitevfs.Backend
	// kv reads a meta record's create revision, the fence of an admission
	// waived because the database exists.
	kv sqlitevfs.ServiceKV
	// beforeApply, when set (tests), runs between admission and apply.
	beforeApply func()
	// beforeRetry, when set (tests), runs after a fenced attempt failed
	// with the fence held and before the unfenced failure-branch attempt.
	beforeRetry func()
}

// errSQLiteMetaLease refuses a put of a database's meta record that carries
// a lease. The lease's expiry would delete the record past the drop
// accounting (sqliteDropRelease, the gate's settle), leaving the database's
// slot counted with no database behind it.
var errSQLiteMetaLease = &service.CommandRejectedError{Message: "sqlitevfs admission: a database's meta record cannot carry a lease"}

// errSQLiteUncountedWrite refuses a write the gate cannot account exactly: a
// put or delete inside a nested transaction, or a ranged delete, that reaches
// the SQLite keyspace. admit and record see only the top-level ops and the
// keys they name, so a nested branch's meta put would skip admission, the
// quota reservation and the lease refusal, and a ranged delete over several
// meta records would drop databases record never counts. The VFS itself
// writes neither shape; only a client transaction does.
var errSQLiteUncountedWrite = &service.CommandRejectedError{Message: "sqlitevfs admission: nested transaction writes and ranged deletes cannot reach the SQLite keyspace"}

// sqliteKeyRoot is the prefix of every key the SQLite VFS stores, and
// sqliteKeyRootEnd the first key past them.
var (
	sqliteKeyRoot    = []byte("sqlite/")
	sqliteKeyRootEnd = []byte("sqlite0")
)

// refuseUncountedSQLiteWrites returns errSQLiteUncountedWrite when an op set
// holds a nested transaction writing a key of the SQLite keyspace, or a ranged
// delete whose range overlaps it and does not exclude it.
func refuseUncountedSQLiteWrites(opSets ...[]service.Op) error {
	for _, ops := range opSets {
		for _, op := range ops {
			switch {
			case op.Type == service.OpTxn && op.Txn != nil:
				if nestedWritesSQLite(op.Txn.Success) || nestedWritesSQLite(op.Txn.Failure) {
					return errSQLiteUncountedWrite
				}
			case op.Type == service.OpDelete && (len(op.RangeEnd) != 0 || op.OpenEnd):
				// A delete excluding SQLite leaves every key a database
				// owns in place (Op.ExcludeSQLite), so nothing it removes
				// is the gate's to count.
				if !op.ExcludeSQLite && writesSQLite(op) {
					return errSQLiteUncountedWrite
				}
			}
		}
	}
	return nil
}

// nestedWritesSQLite reports whether a nested branch, at any depth, puts or
// deletes a key of the SQLite keyspace.
func nestedWritesSQLite(ops []service.Op) bool {
	for _, op := range ops {
		switch op.Type {
		case service.OpTxn:
			if op.Txn != nil && (nestedWritesSQLite(op.Txn.Success) || nestedWritesSQLite(op.Txn.Failure)) {
				return true
			}
		case service.OpPut, service.OpDelete:
			if writesSQLite(op) {
				return true
			}
		}
	}
	return false
}

// writesSQLite reports whether a put or delete reaches the SQLite keyspace:
// its key is in it, or, for a ranged delete, [Key, RangeEnd) overlaps it. A
// range end of a single zero byte is read as every key from Key on (the etcd
// convention), and an inverted range end as naming Key alone.
func writesSQLite(op service.Op) bool {
	if bytes.HasPrefix(op.Key, sqliteKeyRoot) {
		return true
	}
	if op.Type != service.OpDelete || (len(op.RangeEnd) == 0 && !op.OpenEnd) {
		return false
	}
	if bytes.Compare(op.Key, sqliteKeyRootEnd) >= 0 {
		return false
	}
	if op.OpenEnd || (len(op.RangeEnd) == 1 && op.RangeEnd[0] == 0) {
		return true
	}
	return bytes.Compare(op.RangeEnd, sqliteKeyRoot) > 0 && bytes.Compare(op.RangeEnd, op.Key) > 0
}

// metaDatabase returns the database whose meta record key is, if it is one.
func metaDatabase(key []byte) (string, bool) {
	db, ok := sqlitevfs.DatabaseOfKey(key)
	if !ok {
		return "", false
	}
	metaKey, err := sqlitevfs.MetaKey(db)
	if err != nil || !bytes.Equal(metaKey, key) {
		return "", false
	}
	return db, true
}

// opMetaDatabase returns the database whose meta record a single-key put or
// delete names. A ranged delete names no record: the ones reaching the SQLite
// keyspace are refused (refuseUncountedSQLiteWrites) or exclude it
// (Op.ExcludeSQLite), leaving every database's keys in place even when the
// range starts at a live meta key, so none drops a database.
func opMetaDatabase(op service.Op) (string, bool) {
	if op.Type == service.OpDelete && (len(op.RangeEnd) != 0 || op.OpenEnd) {
		return "", false
	}
	return metaDatabase(op.Key)
}

// admit admits every meta put of opSets and returns, for each database whose
// meta record any op of opSets names, whether it was live before.
func (g *sqliteAdmitGate) admit(ctx context.Context, opSets ...[]service.Op) (map[string]bool, []service.Compare, error) {
	var live map[string]bool
	var fence []service.Compare
	fenced := make(map[string]struct{})
	created := make(map[string]int64)
	for _, ops := range opSets {
		// Only one branch applies, so each branch's creations are counted
		// on their own, and together: one transaction creating two
		// databases needs room for two.
		var creates []string
		admitted := make(map[string]struct{})
		for _, op := range ops {
			if op.Type != service.OpPut && op.Type != service.OpDelete {
				continue
			}
			db, ok := opMetaDatabase(op)
			if !ok {
				continue
			}
			if op.Type == service.OpPut && op.LeaseID != 0 {
				// A lease's expiry deletes the meta record outside every
				// gated path, so the drop is never counted and the
				// database's slot is never released.
				return nil, nil, errSQLiteMetaLease
			}
			if live == nil {
				live = make(map[string]bool)
			}
			if _, known := live[db]; !known {
				found, createRev, err := g.metaLive(ctx, op.Key)
				if err != nil {
					return nil, nil, err
				}
				live[db] = found
				created[db] = createRev
			}
			if op.Type != service.OpPut {
				continue
			}
			if live[db] {
				// The database exists, so this put creates nothing and
				// skips admission. That waiver holds only while the meta
				// record read here is the one apply sees: a delete (and
				// an unadmitted re-create) between this read and apply
				// would turn the put into a creation nobody admitted. The
				// fence pins the record's create revision at apply.
				if _, done := fenced[db]; !done && created[db] != 0 {
					fenced[db] = struct{}{}
					fence = append(fence, service.Compare{
						Key:            append([]byte(nil), op.Key...),
						Target:         service.CompareCreateRevision,
						Result:         service.CompareEqual,
						CreateRevision: created[db],
					})
				}
				continue
			}
			if _, dup := admitted[db]; dup {
				continue
			}
			if err := sqlitevfs.Admit(ctx, g.backend, g.tenantID, db, g.adm.ents, g.adm.lim); err != nil {
				return nil, nil, err
			}
			admitted[db] = struct{}{}
			creates = append(creates, db)
		}
		if len(creates) > 1 && !tenantid.IsSystem(g.tenantID) {
			if err := g.adm.lim.CheckN(ctx, g.tenantID, quota.ResourceSQLiteDatabases, int64(len(creates))); err != nil {
				return nil, nil, err
			}
		}
	}
	return live, fence, nil
}

// metaLive reports whether key has a live value at the newest revision, and
// its create revision (0 when unknown: no fence is then built on it).
func (g *sqliteAdmitGate) metaLive(ctx context.Context, key []byte) (bool, int64, error) {
	if g.kv == nil {
		rev, err := g.backend.Revision(ctx)
		if err != nil {
			return false, 0, err
		}
		_, found, err := g.backend.GetAt(ctx, key, rev)
		return found, 0, err
	}
	rev, err := g.kv.CurrentRevision(ctx)
	if err != nil {
		return false, 0, err
	}
	if rev <= 0 {
		return false, 0, nil
	}
	kv, err := g.kv.GetAtRevision(ctx, string(key), rev)
	if err != nil {
		var notFound *service.KeyNotFoundError
		var noRevision *service.RevisionNotFoundError
		if errors.As(err, &notFound) || errors.As(err, &noRevision) {
			return false, 0, nil
		}
		return false, 0, err
	}
	if kv == nil {
		return false, 0, nil
	}
	return true, kv.CreateRevision, nil
}

// record settles the tenant's sqlite_databases usage after the applied ops
// committed at revision rev: reserve already counted the creations, so record
// gives back the reserved creations the applied branch did not make and the
// databases it dropped, in one decrement, or counts the creations reserve did
// not foresee. The system tenant records nothing. The write is already
// committed when record runs, so a recorder error is a
// *sqliteCommittedUsageError, never an unapplied write.
//
// The transitions are derived from the state the write actually applied
// over, not from admit's earlier read: every write advances the revision, so
// the state at rev-1 is the state just before it, and two concurrent drops of
// one database count it once (see liveBefore).
func (g *sqliteAdmitGate) record(ctx context.Context, live map[string]bool, reserved int64, applied []service.Op, rev int64) error {
	if len(live) == 0 || g.adm.usage == nil || tenantid.IsSystem(g.tenantID) {
		return nil
	}
	live = g.liveBefore(ctx, live, applied, rev)
	var created, dropped int64
	for _, op := range applied {
		db, ok := opMetaDatabase(op)
		if !ok {
			continue
		}
		switch {
		case op.Type == service.OpPut && !live[db]:
			live[db] = true
			created++
		case op.Type == service.OpDelete && live[db]:
			// run refused every ranged delete reaching the SQLite
			// keyspace (refuseUncountedSQLiteWrites) and opMetaDatabase
			// skips the SQLite-excluding ones, so a delete naming a meta
			// key here removes that one record alone.
			live[db] = false
			dropped++
		}
	}
	// The reservation already counts the creations; settle the difference.
	// A commit never creates more than reserve counted, so only the unused
	// part of the reservation and the drops are given back.
	release := dropped + reserved - created
	switch {
	case release > 0:
		if _, err := g.adm.usage.DecrementQuotaUsage(ctx, g.tenantID, quota.ResourceSQLiteDatabases, release); err != nil {
			return &sqliteCommittedUsageError{Created: created, Dropped: dropped, Err: err}
		}
	case release < 0:
		// A database admit saw live was dropped before this write applied,
		// so its put created it again without a reservation: count it.
		if _, err := g.adm.usage.IncrementQuotaUsage(ctx, g.tenantID, quota.ResourceSQLiteDatabases, -release); err != nil {
			return &sqliteCommittedUsageError{Created: created, Dropped: dropped, Err: err}
		}
	}
	return nil
}

// liveBefore returns, for each database whose meta record applied names,
// whether it was live just before the write that committed at rev applied:
// the state at rev-1, read in one pass. A database it cannot read there (no
// revision, or a read error such as a compacted revision) keeps what admit
// read, the soft bound sqlitevfs.Admit documents.
func (g *sqliteAdmitGate) liveBefore(ctx context.Context, live map[string]bool, applied []service.Op, rev int64) map[string]bool {
	out := make(map[string]bool, len(live))
	for db, found := range live {
		out[db] = found
	}
	if rev <= 1 {
		return out
	}
	read := make(map[string]struct{})
	for _, op := range applied {
		db, ok := opMetaDatabase(op)
		if !ok {
			continue
		}
		if _, done := read[db]; done {
			continue
		}
		read[db] = struct{}{}
		_, found, err := g.backend.GetAt(ctx, op.Key, rev-1)
		if err != nil {
			continue
		}
		out[db] = found
	}
	return out
}

// reserve counts the databases the transaction may create in the tenant's
// sqlite_databases usage before it commits, so the cap holds against
// concurrent creates: the tenant service increments under its cap, and a
// create that finds no room is refused before anything is written. It
// reserves for the branch creating the most; record gives back what the
// applied branch did not use.
func (g *sqliteAdmitGate) reserve(ctx context.Context, live map[string]bool, opSets ...[]service.Op) (int64, error) {
	if len(live) == 0 || g.adm.usage == nil || tenantid.IsSystem(g.tenantID) {
		return 0, nil
	}
	var n int64
	for _, ops := range opSets {
		if c := countCreates(live, ops); c > n {
			n = c
		}
	}
	if n == 0 {
		return 0, nil
	}
	if _, err := g.adm.usage.IncrementQuotaUsage(ctx, g.tenantID, quota.ResourceSQLiteDatabases, n); err != nil {
		return 0, err
	}
	return n, nil
}

// unreserve gives back a reservation whose write was proven not stored
// (service.ErrNotStored) or never proposed.
func (g *sqliteAdmitGate) unreserve(ctx context.Context, reserved int64) error {
	if reserved == 0 {
		return nil
	}
	if _, err := g.adm.usage.DecrementQuotaUsage(ctx, g.tenantID, quota.ResourceSQLiteDatabases, reserved); err != nil {
		return fmt.Errorf("sqlite admission: releasing %d reserved database(s) failed: %w", reserved, err)
	}
	return nil
}

// run validates compares, admits successOps and failureOps, reserves their
// creations, runs exec and settles the reservation against the applied
// branch. A request the transaction service refuses before proposing (an
// empty compare key) is refused here first, so it never holds a slot.
func (g *sqliteAdmitGate) run(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op, exec func(compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error)) (*service.TransactionResponse, error) {
	for _, c := range compares {
		if len(c.Key) == 0 {
			return nil, refusedBeforeWrite(ErrEmptyCompareKey)
		}
	}
	if err := refuseUncountedSQLiteWrites(successOps, failureOps); err != nil {
		return nil, refusedBeforeWrite(err)
	}
	for attempt := 1; ; attempt++ {
		live, fence, err := g.admit(ctx, successOps, failureOps)
		if err != nil {
			return nil, refusedBeforeWrite(err)
		}
		reserved, err := g.reserve(ctx, live, successOps, failureOps)
		if err != nil {
			return nil, refusedBeforeWrite(err)
		}
		if g.beforeApply != nil {
			g.beforeApply()
		}
		if len(fence) == 0 {
			resp, err := exec(compares, successOps, failureOps)
			return g.settle(ctx, live, reserved, resp, err, successOps, failureOps)
		}
		// The success branch carries the fence. The failure branch cannot:
		// a fence that broke would run it while the caller's compares hold.
		// So this first attempt has none, and writes nothing unless the
		// caller's compares and the fence all hold.
		fenced := append(append(make([]service.Compare, 0, len(compares)+len(fence)), compares...), fence...)
		resp, err := exec(fenced, successOps, nil)
		if err != nil || resp == nil || resp.Succeeded {
			return g.settle(ctx, live, reserved, resp, err, successOps, nil)
		}
		held, err := g.fenceHolds(ctx, fence)
		if err != nil {
			return nil, errors.Join(refusedBeforeWrite(err), g.unreserve(ctx, reserved))
		}
		if !held {
			// A database admission was waived for was deleted or re-created
			// since: admit again, against what is there now.
			if err := g.unreserve(ctx, reserved); err != nil {
				return nil, err
			}
			if attempt >= sqliteAdmitAttempts {
				return nil, refusedBeforeWrite(&service.CommandConflictError{Message: fmt.Sprintf(
					"sqlitevfs admission: a database's meta record changed during each of %d attempts", attempt)})
			}
			continue
		}
		// A create revision never comes back once changed, so the fence
		// held at the first attempt too: the caller's compares failed.
		if len(failureOps) == 0 {
			return g.settle(ctx, live, reserved, resp, nil, successOps, nil)
		}
		// The failure branch runs without the fence, so a meta put in it
		// that was waived admission passes the entitlement check instead:
		// a database deleted meanwhile is re-created only by an entitled
		// tenant. A failure branch that puts no meta record creates no
		// database and needs no entitlement.
		if putsMeta(failureOps) {
			if err := g.entitled(ctx); err != nil {
				return nil, errors.Join(refusedBeforeWrite(err), g.unreserve(ctx, reserved))
			}
		}
		if g.beforeRetry != nil {
			g.beforeRetry()
		}
		// This attempt writes no success branch: the fence is not in it,
		// so the caller's compares turning true since would run the
		// success branch unfenced. A success here wrote nothing, and the
		// write is admitted again against what is there now.
		resp, err = exec(compares, nil, failureOps)
		if err == nil && resp != nil && resp.Succeeded {
			if err := g.unreserve(ctx, reserved); err != nil {
				return nil, err
			}
			if attempt >= sqliteAdmitAttempts {
				return nil, refusedBeforeWrite(&service.CommandConflictError{Message: fmt.Sprintf(
					"sqlitevfs admission: the transaction's compares changed during each of %d attempts", attempt)})
			}
			continue
		}
		return g.settle(ctx, live, reserved, resp, err, successOps, failureOps)
	}
}

// sqliteAdmitAttempts bounds how often a gated write is admitted again after
// a database it was waived admission for changed before apply.
const sqliteAdmitAttempts = 8

// fenceHolds reports whether every meta record of fence still has the create
// revision admission read.
func (g *sqliteAdmitGate) fenceHolds(ctx context.Context, fence []service.Compare) (bool, error) {
	for _, c := range fence {
		found, createRev, err := g.metaLive(ctx, c.Key)
		if err != nil {
			return false, err
		}
		if !found || createRev != c.CreateRevision {
			return false, nil
		}
	}
	return true, nil
}

// entitled checks the tenant's sqlite-vfs entitlement; the system tenant
// needs none.
func (g *sqliteAdmitGate) entitled(ctx context.Context) error {
	if tenantid.IsSystem(g.tenantID) {
		return nil
	}
	if g.adm.ents == nil {
		return sqlitevfs.ErrNilAdmissionChecker
	}
	return g.adm.ents.CheckFeature(ctx, g.tenantID, quota.FeatureSQLiteVFS)
}

// settle ends a gated write: only a write proven not stored gives its
// reservation back; an applied one records its usage.
func (g *sqliteAdmitGate) settle(ctx context.Context, live map[string]bool, reserved int64, resp *service.TransactionResponse, err error, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
	if err != nil {
		// A commit can apply and then fail to answer, and releasing then
		// would let another create pass the cap. An unknown outcome keeps
		// the reservation, an over-count until a drop settles it.
		if errors.Is(err, service.ErrNotStored) {
			return resp, errors.Join(err, g.unreserve(ctx, reserved))
		}
		return resp, err
	}
	if resp == nil {
		// Nothing was proposed.
		return nil, g.unreserve(ctx, reserved)
	}
	applied := failureOps
	if resp.Succeeded {
		applied = successOps
	}
	if resp.DeletedCounted && len(resp.Responses) == len(applied) {
		// A delete that removed nothing drops no database, and an entry
		// of such deletes alone stays at the revision before it.
		kept := make([]service.Op, 0, len(applied))
		for i, op := range applied {
			if op.Type == service.OpDelete && resp.Responses[i].Deleted == 0 {
				continue
			}
			kept = append(kept, op)
		}
		applied = kept
	}
	return resp, g.record(ctx, live, reserved, applied, resp.Revision)
}

// countCreates is the number of distinct databases ops creates: meta-record
// puts of databases not live.
func countCreates(live map[string]bool, ops []service.Op) int64 {
	seen := make(map[string]struct{})
	for _, op := range ops {
		if op.Type != service.OpPut {
			continue
		}
		db, ok := metaDatabase(op.Key)
		if !ok || live[db] {
			continue
		}
		seen[db] = struct{}{}
	}
	return int64(len(seen))
}

// putsMeta reports whether ops puts a database's meta record: only such a
// put can create a database.
func putsMeta(ops []service.Op) bool {
	for _, op := range ops {
		if op.Type != service.OpPut {
			continue
		}
		if _, ok := metaDatabase(op.Key); ok {
			return true
		}
	}
	return false
}

// sqliteCommittedUsageError is a failure to settle the sqlite_databases
// usage of a transaction that was applied. It is no unapplied write: the
// storage-byte quota wrapper keeps the bytes charged.
type sqliteCommittedUsageError struct {
	Created, Dropped int64
	Err              error
}

func (e *sqliteCommittedUsageError) Error() string {
	return fmt.Sprintf("sqlite admission: committed (%d created, %d dropped), but settling sqlite_databases usage failed: %v", e.Created, e.Dropped, e.Err)
}

func (e *sqliteCommittedUsageError) Unwrap() error { return e.Err }

// sqliteAdmissionRefusedError is a refusal the SQLite gate returns before
// the write is proposed: entitlement, the sqlite_databases cap, the usage
// reservation or a malformed request. Nothing is stored, so it matches
// service.ErrNotStored and the storage-byte quota outside the gate gives
// the write's reservation back. Err stays reachable through Unwrap, so a
// transport still maps quota.EntitlementError and quota.ExceededError.
type sqliteAdmissionRefusedError struct {
	Err error
}

func (e *sqliteAdmissionRefusedError) Error() string { return e.Err.Error() }

func (e *sqliteAdmissionRefusedError) Unwrap() error { return e.Err }

// Is reports the refusal as proven not stored.
func (e *sqliteAdmissionRefusedError) Is(target error) bool { return target == service.ErrNotStored }

// refusedBeforeWrite marks err, a refusal raised before anything was
// proposed, as not stored.
func refusedBeforeWrite(err error) error {
	return &sqliteAdmissionRefusedError{Err: err}
}

// sqliteAdmitTxn is the transaction service of a gated scope.
type sqliteAdmitTxn struct {
	service.TransactionServicer
	gate *sqliteAdmitGate
}

// The lock service finds the base transaction service, and with it the
// fencing-token feature gate (go-qrdb#1088), through the gate.
var _ service.TransactionUnwrapper = (*sqliteAdmitTxn)(nil)

// Unwrap returns the transaction service the gate decorates.
func (t *sqliteAdmitTxn) Unwrap() service.TransactionServicer {
	return t.TransactionServicer
}

// Execute gates the creating write of a SQLite database, then forwards.
func (s *sqliteAdmitTxn) Execute(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
	return s.gate.run(ctx, compares, successOps, failureOps, func(compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
		return s.TransactionServicer.Execute(ctx, compares, successOps, failureOps)
	})
}

// ExecuteWithMode is Execute with a write durability.
func (s *sqliteAdmitTxn) ExecuteWithMode(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op, mode writemode.Mode) (*service.TransactionResponse, error) {
	return s.gate.run(ctx, compares, successOps, failureOps, func(compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
		return s.TransactionServicer.ExecuteWithMode(ctx, compares, successOps, failureOps, mode)
	})
}

// sqliteGatedKV is a ServiceKV whose prefix moves pass the admission gate.
type sqliteGatedKV struct {
	sqlitevfs.ServiceKV
	mover service.PrefixMover
}

// MovePrefix moves through the gated mover.
func (k sqliteGatedKV) MovePrefix(ctx context.Context, req *service.MovePrefixRequest) (int64, error) {
	return k.mover.MovePrefix(ctx, req)
}

// sqliteGatedServiceTxn is a ServiceTxn that admits and counts the SQLite
// databases its transactions create or delete.
type sqliteGatedServiceTxn struct {
	inner sqlitevfs.ServiceTxn
	gate  *sqliteAdmitGate
}

// Execute admits the transaction's meta-record writes, runs it and records
// the databases the applied branch created or deleted.
func (s sqliteGatedServiceTxn) Execute(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
	return s.gate.run(ctx, compares, successOps, failureOps, func(compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
		return s.inner.Execute(ctx, compares, successOps, failureOps)
	})
}

// withSQLiteAdmission returns svcs with the SQLite creation gate on its
// transaction service and its MVCC MovePrefix, and its KV and batch services
// refusing SQLite keys. svcs is returned as it is when adm is nil; the gate is
// left off when it is already on or its services cannot back a page store
// (no SQLite restore hook, see withSQLiteRestoreHook).
func withSQLiteAdmission(svcs *DatabaseServices, tenantID string, adm *sqliteAdmission) *DatabaseServices {
	if adm == nil || svcs == nil {
		return svcs
	}
	svcs = withSQLiteKeyGuard(svcs)
	if svcs.Transaction == nil {
		return svcs
	}
	mvcc, ok := svcs.MVCC.(*sqliteRestoreMVCC)
	if !ok || mvcc.gate != nil {
		return svcs
	}
	backend, err := sqlitevfs.NewServiceBackend(mvcc.kv, mvcc.txn)
	if err != nil {
		return svcs
	}
	gate := &sqliteAdmitGate{adm: adm, tenantID: tenantID, backend: backend, kv: mvcc.kv}
	gated := *mvcc
	gated.gate = gate
	out := *svcs
	out.MVCC = &gated
	out.Transaction = &sqliteAdmitTxn{TransactionServicer: svcs.Transaction, gate: gate}
	return &out
}

// withSQLiteKeyGuard returns svcs with its KV and batch services, and the
// transaction service's entity transactions, refusing writes to the keys of
// a SQLite database, which only the gated transaction service's plain
// Execute writes.
func withSQLiteKeyGuard(svcs *DatabaseServices) *DatabaseServices {
	out := *svcs
	out.KV = sqlitevfs.GuardKV(svcs.KV)
	out.Batch = sqlitevfs.GuardBatch(svcs.Batch)
	out.Transaction = sqlitevfs.GuardTxn(svcs.Transaction)
	return &out
}

// sqliteDropRelease is the service.DatabaseDropHook that gives back the
// sqlite_databases slots of a dropped qrdb database: the SQLite databases
// live in the qrdb database's keyspace, so dropping it drops them, and no
// meta-record delete ever passes the admission gate to count them -1.
type sqliteDropRelease struct {
	adm *sqliteAdmission
	// mvcc resolves the gated MVCC service of a tenant's database.
	mvcc func(tenantID, db string) (service.MVCCKVServicer, error)
}

var _ service.DatabaseDropHook = sqliteDropRelease{}

// PrepareDrop resolves name's SQLite gate while the database still
// resolves; the step it returns counts the SQLite databases name holds once
// the drop has fenced it, and returns the decrement to run once the drop
// succeeded. A database that cannot be resolved, or whose fenced count
// fails, releases nothing: the count stays an over-count, the soft bound
// sqlitevfs.Admit documents, and the drop itself is never refused for it.
// No count taken before the fence stands in for a failed fenced count: a
// meta delete landing between the two has already given its slot back
// through the gate, and releasing it again would under-count.
func (d sqliteDropRelease) PrepareDrop(_ context.Context, tenantID, name string) service.DropFencedStep {
	if d.adm == nil || d.adm.usage == nil || d.mvcc == nil || tenantid.IsSystem(tenantID) {
		return nil
	}
	mvcc, err := d.mvcc(tenantID, name)
	if err != nil {
		return nil
	}
	gate := sqliteGateOf(mvcc)
	if gate == nil {
		return nil
	}
	usage := d.adm.usage
	return func(ctx context.Context) func(context.Context) {
		// The database is fenced: no create or delete of a meta record
		// lands after this count, so a deletion that already gave its
		// slot back is not counted again (and none can race it).
		n, err := sqlitevfs.CountDatabases(ctx, gate.backend)
		if err != nil || n == 0 {
			return nil
		}
		return func(ctx context.Context) {
			// The drop is committed; like the other quota releases of a drop, a
			// recorder error leaves an over-count rather than failing the drop.
			_, _ = usage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceSQLiteDatabases, n)
		}
	}
}

// sqliteGateOf returns the admission gate of a resolved MVCC service, looking
// through the storage-byte quota wrapper; nil when it has none.
func sqliteGateOf(mvcc service.MVCCKVServicer) *sqliteAdmitGate {
	for mvcc != nil {
		switch m := mvcc.(type) {
		case *sqliteRestoreMVCC:
			return m.gate
		case *quotaMVCCService:
			mvcc = m.mvcc
		default:
			return nil
		}
	}
	return nil
}

// The MVCC service's own writes refuse SQLite keys; the SQLite VFS writes
// them through the transaction service and MovePrefix instead.

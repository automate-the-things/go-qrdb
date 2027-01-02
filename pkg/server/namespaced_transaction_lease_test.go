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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// leaseCountingTxn counts the transactions forwarded to it.
type leaseCountingTxn struct {
	service.TransactionServicer
	calls int
}

func (c *leaseCountingTxn) Execute(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
	c.calls++
	return &service.TransactionResponse{}, nil
}

func (c *leaseCountingTxn) ExecuteWithMode(ctx context.Context, cmps []service.Compare, s, f []service.Op, _ writemode.Mode) (*service.TransactionResponse, error) {
	return c.Execute(ctx, cmps, s, f)
}

// TestNamespacedTransaction_NoLeaseOwnershipRefuses proves a namespace
// without lease ownership refuses every leased put, nested ones included,
// before anything is forwarded, proven not stored; and a negative lease ID,
// which no grant returns, is refused the same way.
func TestNamespacedTransaction_NoLeaseOwnershipRefuses(t *testing.T) {
	ctx := context.Background()
	put := func(id int64) service.Op {
		return service.Op{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: id}
	}
	nested := service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Failure: []service.Op{put(5)}}}
	inner := &leaseCountingTxn{}
	unowned := newNamespacedTransactionService(inner, "acme/app/")
	var notFound *service.LeaseNotFoundError
	if _, err := unowned.Execute(ctx, nil, []service.Op{nested}, nil); !errors.As(err, &notFound) || !errors.Is(err, service.ErrNotStored) {
		t.Fatalf("no lease ownership: Execute = %v, want *service.LeaseNotFoundError marked not stored", err)
	}
	owned := newNamespacedTransactionService(inner, "acme/app/")
	owned.leases = newNamespacedLeaseService(newSharedLessor(), nil, "acme/app/")
	if _, err := owned.ExecuteWithMode(ctx, nil, nil, []service.Op{put(-3)}, writemode.Mode(0)); !errors.As(err, &notFound) || notFound.LeaseID != -3 {
		t.Fatalf("negative lease: ExecuteWithMode = %v, want *service.LeaseNotFoundError", err)
	}
	if inner.calls != 0 {
		t.Fatalf("a refused transaction was forwarded %d times", inner.calls)
	}
}

// readingLessor answers TimeToLive for a lease it does not have as the
// replicated LeaseService does: the lessor's not-found inside a read failure.
type readingLessor struct{ *sharedLessor }

func (l readingLessor) TimeToLive(ctx context.Context, id int64) (*lease.Lease, error) {
	got, err := l.sharedLessor.TimeToLive(ctx, id)
	var notFound *service.LeaseNotFoundError
	if errors.As(err, &notFound) {
		return nil, &service.ReadError{Err: &lease.NotFoundError{ID: id}}
	}
	return got, err
}

// TestNamespacedTransaction_RevokedLeaseIsNotFound proves that a put naming
// a lease its database owned but has since revoked is not refused before the
// proposal -- the apply refuses it on the branch that runs -- while
// requireOwned, for a plain leased put, answers *service.LeaseNotFoundError,
// the error every transport answers as the lease not found, not the
// lessor's read failure.
func TestNamespacedTransaction_RevokedLeaseIsNotFound(t *testing.T) {
	ctx := context.Background()
	shared := newSharedLessor()
	lessor := readingLessor{shared}
	leases := newNamespacedLeaseService(lessor, historyMVCC{shared}, "acme/app/")
	granted, err := leases.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if err := leases.Revoke(ctx, granted.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	inner := &leaseCountingTxn{}
	txn := newNamespacedTransactionService(inner, "acme/app/")
	txn.leases = leases
	put := []service.Op{{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: granted.ID}}
	if _, err := txn.Execute(ctx, nil, put, nil); err != nil {
		t.Fatalf("Execute = %v, want it forwarded for the apply to judge", err)
	}
	if inner.calls != 1 {
		t.Fatalf("the transaction was forwarded %d times, want 1", inner.calls)
	}
	var notFound *service.LeaseNotFoundError
	if err := leases.requireOwned(ctx, granted.ID); !errors.As(err, &notFound) {
		t.Fatalf("requireOwned = %v, want *service.LeaseNotFoundError", err)
	}
}

// historyMVCC is the MVCC view of a state machine that keeps revision history
// and says so.
type historyMVCC struct{ *sharedLessor }

func (historyMVCC) KeepsRevisionHistory() bool { return true }

// historylessMVCC is the MVCC view of a KV state machine that keeps no
// revision history, which applies no nested transaction.
type historylessMVCC struct{ *sharedLessor }

func (historylessMVCC) KeepsRevisionHistory() bool { return false }

// leaseRecordingTxn records the branches forwarded to it.
type leaseRecordingTxn struct {
	service.TransactionServicer
	success, failure []service.Op
	calls            int
}

func (r *leaseRecordingTxn) Execute(_ context.Context, _ []service.Compare, s, f []service.Op) (*service.TransactionResponse, error) {
	r.calls++
	r.success, r.failure = s, f
	return &service.TransactionResponse{Succeeded: true, Responses: make([]service.OpResponse, len(s))}, nil
}

func (r *leaseRecordingTxn) ExecuteWithMode(ctx context.Context, cmps []service.Compare, s, f []service.Op, _ writemode.Mode) (*service.TransactionResponse, error) {
	return r.Execute(ctx, cmps, s, f)
}

// TestNamespacedTransaction_HistorylessStateMachineDecidesLeasesFirst proves
// that over a state machine without revision history, which cannot apply
// the nested lease guard, and over a view that does not say whether its state
// machine keeps one (no service.RevisionHistoryReporter), a transaction is
// forwarded unguarded: a put naming
// the namespace's own lease goes as written, and one naming another
// namespace's lease, or a revoked one, in either branch or nested, is
// refused before anything is forwarded, proven not stored.
func TestNamespacedTransaction_HistorylessStateMachineDecidesLeasesFirst(t *testing.T) {
	historyless, silent := newSharedLessor(), newSharedLessor()
	if _, ok := any(silent).(service.RevisionHistoryReporter); ok {
		t.Fatal("sharedLessor reports its revision history, want a view that does not")
	}
	for name, view := range map[string]struct {
		lessor *sharedLessor
		mvcc   service.MVCCKVServicer
	}{
		"no history":  {historyless, historylessMVCC{historyless}},
		"no reporter": {silent, silent},
	} {
		t.Run(name, func(t *testing.T) { testLeasesDecidedFirst(t, view.lessor, view.mvcc) })
	}
}

// testLeasesDecidedFirst runs
// TestNamespacedTransaction_HistorylessStateMachineDecidesLeasesFirst's checks
// over mvcc, a view of the store behind shared.
func testLeasesDecidedFirst(t *testing.T, shared *sharedLessor, mvcc service.MVCCKVServicer) {
	t.Helper()
	ctx := t.Context()
	acme := newNamespacedLeaseService(shared, mvcc, "acme/app/")
	globex := newNamespacedLeaseService(shared, mvcc, "globex/app/")
	if acme.guardsInEntry() {
		t.Fatal("guardsInEntry = true, want false")
	}
	own, err := acme.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant(acme): %v", err)
	}
	foreign, err := globex.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant(globex): %v", err)
	}
	revoked, err := acme.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant(acme, revoked): %v", err)
	}
	if err := acme.Revoke(ctx, revoked.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	inner := &leaseRecordingTxn{}
	txn := newNamespacedTransactionService(inner, "acme/app/")
	txn.leases = acme
	put := func(id int64) service.Op {
		return service.Op{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: id}
	}
	resp, err := txn.Execute(ctx, nil, []service.Op{put(own.ID)}, nil)
	if err != nil || !resp.Succeeded {
		t.Fatalf("own lease: resp=%+v err=%v, want success", resp, err)
	}
	if len(inner.success) != 1 || inner.success[0].Type != service.OpPut || inner.success[0].LeaseID != own.ID {
		t.Fatalf("own lease: forwarded %+v, want the put alone, unguarded", inner.success)
	}
	for name, id := range map[string]int64{"foreign": foreign.ID, "revoked": revoked.ID} {
		nested := service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Failure: []service.Op{put(id)}}}
		var notFound *service.LeaseNotFoundError
		if _, err := txn.Execute(ctx, nil, nil, []service.Op{nested}); !errors.As(err, &notFound) || notFound.LeaseID != id || !errors.Is(err, service.ErrNotStored) {
			t.Fatalf("%s lease in a nested unselected branch: err=%v, want *service.LeaseNotFoundError for %d not stored", name, err, id)
		}
	}
	if inner.calls != 1 {
		t.Fatalf("forwarded %d transactions, want only the owned one", inner.calls)
	}
}

// TestTransaction_RevokedLeaseOnlyFailsItsBranch proves, through the
// registered services, that a revoked lease named only in the branch that
// does not run fails nothing, and named in the branch that runs refuses the
// transaction with *service.LeaseNotFoundError.
func TestTransaction_RevokedLeaseOnlyFailsItsBranch(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			ctx := t.Context()
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			leases, err := reg.LeaseService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("LeaseService: %v", err)
			}
			id := grantLease(t, reg)
			if err := leases.Revoke(ctx, id); err != nil {
				t.Fatalf("Revoke: %v", err)
			}
			leased := []service.Op{{Type: service.OpPut, Key: []byte("revoked-leased"), Value: []byte("v"), LeaseID: id}}
			plain := []service.Op{{Type: service.OpPut, Key: []byte("revoked-plain"), Value: []byte("v")}}
			resp, err := txn.Execute(ctx, nil, plain, leased)
			if err != nil || !resp.Succeeded {
				t.Fatalf("revoked lease in the unselected branch: resp=%+v err=%v, want success", resp, err)
			}
			var notFound *service.LeaseNotFoundError
			if _, err := txn.Execute(ctx, nil, leased, plain); !errors.As(err, &notFound) {
				t.Fatalf("revoked lease in the selected branch: err=%v, want *service.LeaseNotFoundError", err)
			}
			acct, _ := newTestAccountant(t, nil)
			q := newQuotaTransactionService(txn, acct, lockTenantA, 1<<20)
			if _, err := q.Execute(ctx, nil, leased, plain); !errors.As(err, &notFound) || !errors.Is(err, service.ErrNotStored) {
				t.Fatalf("quota: revoked lease in the selected branch: err=%v, want *service.LeaseNotFoundError not stored", err)
			}
			if got := acct.Usage(lockTenantA); got != 0 {
				t.Fatalf("usage after the apply refused a revoked lease = %d, want 0", got)
			}
		})
	}
}

// TestTransaction_ForeignLeaseOnlyFailsItsBranch proves, through the
// registered services, that a lease another database holds -- granted
// before the proposal or between any check and the apply alike, since the
// ownership is decided in the applying entry -- fails a transaction only on
// the branch that runs, nested branches included, as the lease not found,
// proven not stored so the quota gives its reservation back; and that the
// owner's leased put applies, bound to its lease, answering one response per
// op it sent.
func TestTransaction_ForeignLeaseOnlyFailsItsBranch(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			ctx := t.Context()
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			mvcc, err := reg.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			foreignLeases, err := reg.LeaseService(lockTenantB, lockTestDB)
			if err != nil {
				t.Fatalf("LeaseService(B): %v", err)
			}
			foreign, err := foreignLeases.Grant(ctx, 60)
			if err != nil {
				t.Fatalf("Grant(B): %v", err)
			}
			own := grantLease(t, reg)
			ownLeases, err := reg.LeaseService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("LeaseService(A): %v", err)
			}
			// On a dedicated shard each database has its own lessor, so B's
			// lease ID may name a lease of A's own; foreign means A's lease
			// service does not find it.
			_, ttlErr := ownLeases.TimeToLive(ctx, foreign.ID)
			foreignHere := ttlErr != nil
			leased := func(key string, id int64) []service.Op {
				return []service.Op{{Type: service.OpPut, Key: []byte(key), Value: []byte("v"), LeaseID: id}}
			}
			plain := leased("foreign-plain", 0)
			nestedForeign := []service.Op{{Type: service.OpTxn, Txn: &service.TxnOp{Success: leased("foreign-nested", foreign.ID)}}}

			ownNested := []service.Op{{Type: service.OpTxn, Txn: &service.TxnOp{Success: leased("own-nested", own)}}}
			var resp *service.TransactionResponse
			if foreignHere {
				testForeignLease(t, txn, mvcc, foreign.ID, plain, leased, nestedForeign)
			}
			resp, err = txn.Execute(ctx, nil, append(leased("own-top", own), ownNested...), nil)
			if err != nil || !resp.Succeeded || len(resp.Responses) != 2 || resp.Responses[1].Txn == nil || len(resp.Responses[1].Txn.Responses) != 1 {
				t.Fatalf("owner's leased puts: resp=%+v err=%v, want two responses, the nested one with one", resp, err)
			}
			for _, key := range []string{"own-top", "own-nested"} {
				kv, err := mvcc.GetRevision(ctx, key)
				if err != nil || kv.LeaseID != own {
					t.Fatalf("%s: kv=%+v err=%v, want it stored under lease %d", key, kv, err, own)
				}
			}
		})
	}
}

// testForeignLease runs TestTransaction_ForeignLeaseOnlyFailsItsBranch's
// checks of a lease another database holds.
func testForeignLease(t *testing.T, txn service.TransactionServicer, mvcc service.MVCCKVServicer, foreign int64, plain []service.Op, leased func(string, int64) []service.Op, nestedForeign []service.Op) {
	t.Helper()
	ctx := t.Context()
	resp, err := txn.Execute(ctx, nil, plain, leased("foreign-else", foreign))
	if err != nil || !resp.Succeeded || len(resp.Responses) != 1 {
		t.Fatalf("foreign lease in the unselected branch: resp=%+v err=%v, want success with one response", resp, err)
	}
	for what, success := range map[string][]service.Op{"top-level": leased("foreign-then", foreign), "nested": append(leased("foreign-sibling", 0), nestedForeign...)} {
		var notFound *service.LeaseNotFoundError
		_, err := txn.Execute(ctx, nil, success, nil)
		if !errors.As(err, &notFound) || notFound.LeaseID != foreign || !errors.Is(err, service.ErrNotStored) {
			t.Fatalf("%s foreign lease in the selected branch: err=%v, want *service.LeaseNotFoundError{%d} not stored", what, err, foreign)
		}
	}
	for _, key := range []string{"foreign-then", "foreign-sibling", "foreign-nested", "foreign-else"} {
		if _, err := mvcc.GetRevision(ctx, key); err == nil {
			t.Fatalf("%s was stored", key)
		}
	}

	acct, _ := newTestAccountant(t, nil)
	q := newQuotaTransactionService(txn, acct, lockTenantA, 1<<20)
	if _, err := q.Execute(ctx, nil, leased("foreign-quota", foreign), nil); err == nil {
		t.Fatal("the quota wrapper admitted a foreign lease")
	}
	if got := acct.Usage(lockTenantA); got != 0 {
		t.Fatalf("usage after a refused foreign lease = %d, want 0", got)
	}
}

// txnLeaseHost is a host over a real MVCC engine that counts the proposals,
// answers the etcd-txn feature inactive while inactive is set, and runs
// before once, after a call has decided to propose and before its entry
// applies.
type txnLeaseHost struct {
	service.Host
	inactive  bool
	proposals int
	before    func()
}

func (h *txnLeaseHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return !h.inactive || f != featuregate.EtcdTxn
}

func (h *txnLeaseHost) proposing() {
	h.proposals++
	if before := h.before; before != nil {
		h.before = nil
		before()
	}
}

func (h *txnLeaseHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	h.proposing()
	return h.Host.SyncPropose(ctx, shardID, cmd)
}

func (h *txnLeaseHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	h.proposing()
	return h.Host.ProposeWithMode(ctx, shardID, cmd, mode)
}

var _ service.FeatureGatedHost = (*txnLeaseHost)(nil)

// txnLeaseScene is a database two tenants share by key prefix, over a
// txnLeaseHost.
type txnLeaseScene struct {
	host *txnLeaseHost
	reg  service.Registry
	// raw is the database's own MVCC service, under every namespace.
	raw  service.MVCCKVServicer
	txn  service.TransactionServicer
	mvcc service.MVCCKVServicer
}

func newTxnLeaseScene(t *testing.T) *txnLeaseScene {
	t.Helper()
	hub := watch.NewHub()
	eng, err := engine.NewMVCCEngine(memory.NewStorage(), engine.WithMVCCLessor(lease.NewLessor()), engine.WithMVCCWatchHub(hub))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	local := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = local.Close() })
	host := &txnLeaseHost{Host: local}
	raw := service.NewMVCCKVService(host, shard.ShardKV)
	dbReg := NewDatabaseServiceRegistry(lockTestDB)
	dbReg.Register(lockTestDB, &DatabaseServices{
		Name:        lockTestDB,
		ShardID:     shard.ShardKV,
		KV:          service.NewKVService(host, shard.ShardKV),
		MVCC:        raw,
		Batch:       service.NewBatchService(host, shard.ShardKV),
		Transaction: service.NewTransactionService(host, shard.ShardKV),
		Lease:       service.NewLeaseService(host, shard.ShardKV),
		Watch:       service.NewWatchService(hub),
	})
	s := &txnLeaseScene{host: host, raw: raw, reg: NewRESTServiceRegistry(dbReg, nil, tenantid.System,
		WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationPrefix}))}
	if s.txn, err = s.reg.TransactionService(lockTenantA, lockTestDB); err != nil {
		t.Fatalf("TransactionService: %v", err)
	}
	if s.mvcc, err = s.reg.MVCCService(lockTenantA, lockTestDB); err != nil {
		t.Fatalf("MVCCService: %v", err)
	}
	return s
}

// leases is tenantID's lease service.
func (s *txnLeaseScene) leases(t *testing.T, tenantID string) service.LeaseServicer {
	t.Helper()
	leases, err := s.reg.LeaseService(tenantID, lockTestDB)
	if err != nil {
		t.Fatalf("LeaseService(%s): %v", tenantID, err)
	}
	return leases
}

// refused fails t unless success/failure is refused because of lease id,
// proven not stored.
func (s *txnLeaseScene) refused(t *testing.T, what string, id int64, success, failure []service.Op) {
	t.Helper()
	var notFound *service.LeaseNotFoundError
	_, err := s.txn.Execute(t.Context(), nil, success, failure)
	if !errors.As(err, &notFound) || notFound.LeaseID != id || !errors.Is(err, service.ErrNotStored) {
		t.Fatalf("%s: err = %v, want *service.LeaseNotFoundError{%d} not stored", what, err, id)
	}
}

// stored fails t unless key is stored under lease id.
func (s *txnLeaseScene) stored(t *testing.T, key string, id int64) {
	t.Helper()
	kv, err := s.mvcc.GetRevision(t.Context(), key)
	if err != nil || kv.LeaseID != id {
		t.Fatalf("%s: kv = %+v err = %v, want it stored under lease %d", key, kv, err, id)
	}
}

// absent fails t if key is stored.
func (s *txnLeaseScene) absent(t *testing.T, key string) {
	t.Helper()
	var notFound *service.KeyNotFoundError
	if kv, err := s.mvcc.GetRevision(t.Context(), key); !errors.As(err, &notFound) {
		t.Fatalf("%s: kv = %+v err = %v, want *service.KeyNotFoundError", key, kv, err)
	}
}

func leasedPut(key string, id int64) service.Op {
	return service.Op{Type: service.OpPut, Key: []byte(key), Value: []byte(key), LeaseID: id}
}

func nestedCompareTxn(cmps []service.Compare, success, failure []service.Op) service.Op {
	return service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Compares: cmps, Success: success, Failure: failure}}
}

// TestNamespacedTransaction_FeatureInactiveDecidesLeasesFirst proves that
// while the cluster has not activated etcd-txn, whose format the guard needs,
// a put naming the database's own lease applies in either branch, and one
// naming a foreign or a revoked lease is refused before anything is
// proposed, even in the branch that would not run; once the feature is
// active the same transaction is decided by the entry and applies.
func TestNamespacedTransaction_FeatureInactiveDecidesLeasesFirst(t *testing.T) {
	s := newTxnLeaseScene(t)
	ctx := t.Context()
	own := grantLease(t, s.reg)
	foreign, err := s.leases(t, lockTenantB).Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant(B): %v", err)
	}
	revoked := grantLease(t, s.reg)
	if err := s.leases(t, lockTenantA).Revoke(ctx, revoked); err != nil {
		t.Fatalf("Revoke: %v", err)
	}

	s.host.inactive = true
	resp, err := s.txn.Execute(ctx, nil, []service.Op{leasedPut("then", own)}, []service.Op{leasedPut("else", own)})
	if err != nil || !resp.Succeeded || len(resp.Responses) != 1 {
		t.Fatalf("own lease: resp = %+v err = %v, want success with one response", resp, err)
	}
	s.stored(t, "then", own)
	plain := []service.Op{leasedPut("plain", 0)}
	before := s.host.proposals
	for what, id := range map[string]int64{"foreign lease": foreign.ID, "revoked lease": revoked} {
		s.refused(t, what+", branch that runs", id, []service.Op{leasedPut("refused", id)}, nil)
		s.refused(t, what+", branch that does not run", id, plain, []service.Op{leasedPut("refused", id)})
	}
	if got := s.host.proposals - before; got != 0 {
		t.Fatalf("refused transactions made %d proposals, want 0", got)
	}
	s.absent(t, "plain")

	s.host.inactive = false
	if resp, err := s.txn.Execute(ctx, nil, plain, []service.Op{leasedPut("refused", foreign.ID)}); err != nil || !resp.Succeeded {
		t.Fatalf("active, foreign lease in the branch that does not run: resp = %+v err = %v, want success", resp, err)
	}
	s.absent(t, "refused")
}

// TestTransaction_LeaseDecidedAtTheEntrysPosition proves that a leased put is
// judged by what holds when its entry applies: a lease revoked, or no longer
// recorded as the database's own, between the call and the apply refuses the
// transaction whole on the branch that runs and fails nothing on the other.
func TestTransaction_LeaseDecidedAtTheEntrysPosition(t *testing.T) {
	changes := map[string]func(*testing.T, *txnLeaseScene, int64){
		"revoked": func(t *testing.T, s *txnLeaseScene, id int64) {
			if err := s.leases(t, lockTenantA).Revoke(t.Context(), id); err != nil {
				t.Errorf("Revoke: %v", err)
			}
		},
		// The lease lives on, so only the ownership can refuse the put.
		"no longer owned": func(t *testing.T, s *txnLeaseScene, id int64) {
			keys, err := s.raw.ListAll(t.Context(), "")
			if err != nil {
				t.Errorf("ListAll: %v", err)
			}
			deleted := 0
			for _, key := range keys {
				if kv, err := s.raw.GetRevision(t.Context(), key); err != nil || kv.LeaseID != id {
					continue
				}
				if err := s.raw.Delete(t.Context(), key); err != nil {
					t.Errorf("Delete %q: %v", key, err)
				}
				deleted++
			}
			if deleted != 1 {
				t.Errorf("deleted %d keys under lease %d, want its ownership record alone", deleted, id)
			}
		},
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			s := newTxnLeaseScene(t)
			for _, branch := range []string{"runs", "does not run"} {
				id := grantLease(t, s.reg)
				changed := false
				s.host.before = func() {
					changed = true
					change(t, s, id)
				}
				leased := []service.Op{leasedPut("sibling", 0), leasedPut("leased", id)}
				if branch == "runs" {
					s.refused(t, branch, id, leased, nil)
				} else if resp, err := s.txn.Execute(t.Context(), nil, []service.Op{leasedPut("plain", 0)}, leased); err != nil || !resp.Succeeded {
					t.Fatalf("branch that %s: resp = %+v err = %v, want success", branch, resp, err)
				}
				if !changed {
					t.Fatalf("branch that %s: refused before the lease changed", branch)
				}
				s.absent(t, "sibling")
				s.absent(t, "leased")
			}
			s.stored(t, "plain", 0)
		})
	}
}

// TestTransaction_GuardAnswersAreRemoved proves that a caller reads one
// response per operation it sent, in its order, whichever branch runs and at
// every level, however many leases the branches name.
func TestTransaction_GuardAnswersAreRemoved(t *testing.T) {
	s := newTxnLeaseScene(t)
	ctx := t.Context()
	one, two := grantLease(t, s.reg), grantLease(t, s.reg)
	for _, key := range []string{"a", "b", "c"} {
		if err := s.mvcc.Put(ctx, key, []byte(key)); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}
	get := func(key string) service.Op { return service.Op{Type: service.OpGet, Key: []byte(key)} }
	fails := []service.Compare{{Key: []byte("a"), Target: service.CompareLease, Result: service.CompareEqual, Lease: one}}
	inner := nestedCompareTxn(fails, []service.Op{leasedPut("unrun", two)}, []service.Op{get("c"), leasedPut("inner", one), leasedPut("inner-2", two)})
	middle := nestedCompareTxn(nil, []service.Op{leasedPut("middle", two), get("b"), inner}, []service.Op{leasedPut("unrun", one)})
	ops := []service.Op{get("a"), leasedPut("top", one), leasedPut("top-2", two), middle, get("c")}

	read := func(t *testing.T, r service.OpResponse, key string) {
		t.Helper()
		if len(r.Kvs) != 1 || string(r.Kvs[0].Value) != key {
			t.Fatalf("response = %+v, want the read of %s", r, key)
		}
	}
	level := func(t *testing.T, r *service.TransactionResponse, succeeded bool, n int) []service.OpResponse {
		t.Helper()
		if r == nil || r.Succeeded != succeeded || len(r.Responses) != n {
			t.Fatalf("transaction response = %+v, want Succeeded %v with %d responses", r, succeeded, n)
		}
		return r.Responses
	}
	for name, tc := range map[string]struct {
		cmps             []service.Compare
		success, failure []service.Op
	}{
		"success branch": {nil, ops, []service.Op{leasedPut("unrun", one)}},
		"failure branch": {fails, []service.Op{leasedPut("unrun", one)}, ops},
	} {
		t.Run(name, func(t *testing.T) {
			resp, err := s.txn.Execute(t.Context(), tc.cmps, tc.success, tc.failure)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			top := level(t, resp, tc.cmps == nil, 5)
			read(t, top[0], "a")
			read(t, top[4], "c")
			mid := level(t, top[3].Txn, true, 3)
			read(t, mid[1], "b")
			read(t, level(t, mid[2].Txn, false, 3)[0], "c")
			for key, id := range map[string]int64{"top": one, "top-2": two, "middle": two, "inner": one, "inner-2": two} {
				s.stored(t, key, id)
			}
			s.absent(t, "unrun")
		})
	}
}

// TestNamespacedTransaction_GuardAtTheDepthBoundIsRefusedFirst proves that a
// guard counts towards protocol.MaxTxnDepth before the proposal: a
// transaction nested that many levels deep applies without a lease, is
// refused with nothing proposed when its deepest branch names one, and
// applies with it at one level less.
func TestNamespacedTransaction_GuardAtTheDepthBoundIsRefusedFirst(t *testing.T) {
	s := newTxnLeaseScene(t)
	own := grantLease(t, s.reg)
	levels := func(n int, op service.Op) []service.Op {
		ops := []service.Op{op}
		for range n {
			ops = []service.Op{nestedCompareTxn(nil, ops, nil)}
		}
		return ops
	}
	for _, tc := range []struct {
		key    string
		levels int
		lease  int64
	}{{"unleased", protocol.MaxTxnDepth, 0}, {"below", protocol.MaxTxnDepth - 1, own}} {
		if _, err := s.txn.Execute(t.Context(), nil, levels(tc.levels, leasedPut(tc.key, tc.lease)), nil); err != nil {
			t.Fatalf("%s, %d levels: %v", tc.key, tc.levels, err)
		}
		s.stored(t, tc.key, tc.lease)
	}
	before := s.host.proposals
	var encode *service.EncodeRequestError
	_, err := s.txn.Execute(t.Context(), nil, levels(protocol.MaxTxnDepth, leasedPut("deep", own)), nil)
	if !errors.As(err, &encode) || !errors.Is(err, service.ErrNotStored) {
		t.Fatalf("leased at the bound: err = %v, want *service.EncodeRequestError not stored", err)
	}
	if got := s.host.proposals - before; got != 0 {
		t.Fatalf("leased at the bound: %d proposals, want 0", got)
	}
	s.absent(t, "deep")
}

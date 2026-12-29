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

//go:build qrdb_vlog

package service

import (
	"context"
	"errors"
	"sync"
	"testing"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog/vlogtest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

const watchedOrigin = "log.example.com/2026"

// newCosignerService returns a log service whose watches are in store; nil
// signers are the software provider.
func newCosignerService(t *testing.T, store vlog.WatchStore, signers vlog.HeadSignerProvider) LogService {
	t.Helper()
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &mockHost{}, shardID: 1},
		Databases: noDatabases(t),
		Signers:   signers,
		Watches:   store,
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	return svc
}

func createWatch(t *testing.T, svc LogService, log *vlogtest.Log) vlog.Watch {
	t.Helper()
	w, err := svc.CreateWatch(acmeCtx(), &CreateWatchRequest{Watch: log.Watch(vlog.WatchCosigner{Name: "node.example.com"})})
	if err != nil {
		t.Fatalf("CreateWatch: %v", err)
	}
	return *w
}

// cosignRequest asks for the checkpoint of size with the proof from old.
func cosignRequest(t *testing.T, log *vlogtest.Log, old, size uint64) *CosignRequest {
	t.Helper()
	req := &CosignRequest{Checkpoint: log.Checkpoint(t, size), OldSize: old}
	if old > 0 {
		req.Consistency = log.Consistency(t, old, size)
	}
	return req
}

// TestCosigner_RefusesWhatDoesNotExtendItsLast grows a watched log, and has
// the node refuse a fork and a smaller tree, and answer its own size to a
// caller that names another.
func TestCosigner_RefusesWhatDoesNotExtendItsLast(t *testing.T) {
	svc := newCosignerService(t, kvstore.NewMemoryKVStore(), nil)
	log := vlogtest.NewLog(t, watchedOrigin, "a", "b", "c", "d")
	fork := log.WithEntries("a", "x", "c", "d", "e")
	w := createWatch(t, svc, log)
	for _, step := range [][2]uint64{{0, 2}, {2, 3}} {
		req := cosignRequest(t, log, step[0], step[1])
		got, err := svc.Cosign(acmeCtx(), req)
		if err != nil {
			t.Fatalf("Cosign %v: %v", step, err)
		}
		vlogtest.VerifyCosigned(t, w, req.Checkpoint, got.Signatures)
	}
	var not *vlog.CheckpointNotExtendingError
	if got, err := svc.Cosign(acmeCtx(), cosignRequest(t, fork, 3, 5)); !errors.As(err, &not) || got != nil {
		t.Fatalf("Cosign of a fork = %v, %v; want CheckpointNotExtendingError", got, err)
	}
	var stale *vlog.StaleCheckpointError
	if got, err := svc.Cosign(acmeCtx(), cosignRequest(t, log, 0, 2)); !errors.As(err, &stale) || stale.Size != 3 || got != nil {
		t.Fatalf("Cosign of a smaller tree = %v, %v; want StaleCheckpointError with 3", got, err)
	}
	list, err := svc.ListWatches(acmeCtx(), &ListWatchesRequest{})
	if err != nil || len(list) != 1 || list[0].Size != 3 {
		t.Fatalf("ListWatches = %+v, %v; want the log at 3", list, err)
	}
}

// TestCosigner_TwoAtOnceSignOneHistory hands two histories of a log to the
// node at once, from the same size: one is cosigned, and only its history can
// be extended after that.
func TestCosigner_TwoAtOnceSignOneHistory(t *testing.T) {
	store := &gateStore{AtomicKVStore: kvstore.NewMemoryKVStore()}
	svc := newCosignerService(t, store, nil)
	log := vlogtest.NewLog(t, watchedOrigin, "a", "b", "c")
	createWatch(t, svc, log)
	histories := []*vlogtest.Log{log, log.WithEntries("a", "x", "y")}

	// Both calls reach the conditional write before either is let through,
	// so both have read the same record.
	var arrived sync.WaitGroup
	arrived.Add(len(histories))
	reached := make(chan struct{})
	go func() { arrived.Wait(); close(reached) }()
	calls := 0
	var mu sync.Mutex
	store.before = func() {
		mu.Lock()
		i := calls
		calls++
		mu.Unlock()
		if i < len(histories) {
			arrived.Done()
			<-reached
		}
	}

	errs := make([]error, len(histories))
	var wg sync.WaitGroup
	for i, h := range histories {
		req := cosignRequest(t, h, 0, 3)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = svc.Cosign(acmeCtx(), req)
		}()
	}
	wg.Wait()
	winner := 0
	if errs[0] != nil {
		winner = 1
	}
	var stale *vlog.StaleCheckpointError
	if errs[winner] != nil || !errors.As(errs[1-winner], &stale) || stale.Size != 3 {
		t.Fatalf("errors = %v, want one cosigned and one StaleCheckpointError with 3", errs)
	}
	var not *vlog.CheckpointNotExtendingError
	if _, err := svc.Cosign(acmeCtx(), cosignRequest(t, histories[1-winner], 3, 3)); !errors.As(err, &not) {
		t.Fatalf("Cosign of the losing history = %v, want CheckpointNotExtendingError", err)
	}
	if _, err := svc.Cosign(acmeCtx(), cosignRequest(t, histories[winner], 3, 3)); err != nil {
		t.Fatalf("Cosign of the winning history again: %v", err)
	}
}

// gateStore runs before ahead of each conditional write, and fails the write
// with err when it is set.
type gateStore struct {
	kvstore.AtomicKVStore
	before func()
	err    error
}

func (g *gateStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if g.before != nil {
		g.before()
	}
	if g.err != nil {
		return false, g.err
	}
	return g.AtomicKVStore.CompareAndSwap(ctx, key, expected, next)
}

// signCounter counts the signatures its provider's keys make.
type signCounter struct {
	vlog.HeadSignerProvider
	mu    sync.Mutex
	signs int
}

type countedSigner struct {
	vlog.HeadSigner
	counter *signCounter
}

func (c *signCounter) HeadSigner(ctx context.Context, req vlog.HeadSignerRequest) (vlog.HeadSigner, error) {
	inner, err := c.HeadSignerProvider.HeadSigner(ctx, req)
	return countedSigner{HeadSigner: inner, counter: c}, err
}

func (s countedSigner) Sign(ctx context.Context, msg []byte) ([]byte, error) {
	s.counter.mu.Lock()
	s.counter.signs++
	s.counter.mu.Unlock()
	return s.HeadSigner.Sign(ctx, msg)
}

func (c *signCounter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.signs
}

// TestCosigner_AnswersOnlyAfterItsRecordIsCommitted shows that no signature is
// made while the record's write is not committed, and none when it fails.
func TestCosigner_AnswersOnlyAfterItsRecordIsCommitted(t *testing.T) {
	store := &gateStore{AtomicKVStore: kvstore.NewMemoryKVStore()}
	signers := &signCounter{HeadSignerProvider: vlog.NewSoftwareHeadSignerProvider(vlog.WatchKeyReader(store))}
	svc := newCosignerService(t, store, signers)
	log := vlogtest.NewLog(t, watchedOrigin, "a", "b")
	w := createWatch(t, svc, log)

	refused := errors.New("no quorum")
	store.err = refused
	if got, err := svc.Cosign(acmeCtx(), cosignRequest(t, log, 0, 1)); !errors.Is(err, refused) || got != nil {
		t.Fatalf("Cosign without a committed record = %v, %v; want the write's error", got, err)
	}
	if n := signers.count(); n != 0 {
		t.Fatalf("%d signatures made for a record that was not committed", n)
	}
	store.err = nil

	writing, release := make(chan struct{}), make(chan struct{})
	store.before = func() { close(writing); <-release }
	req := cosignRequest(t, log, 0, 2)
	type answer struct {
		resp *CosignResponse
		err  error
	}
	answered := make(chan answer, 1)
	go func() {
		resp, err := svc.Cosign(acmeCtx(), req)
		answered <- answer{resp, err}
	}()
	<-writing
	select {
	case a := <-answered:
		t.Fatalf("answered %v, %v before the record was written", a.resp, a.err)
	default:
	}
	if n := signers.count(); n != 0 {
		t.Fatalf("%d signatures made before the record was written", n)
	}
	close(release)
	a := <-answered
	if a.err != nil {
		t.Fatalf("Cosign: %v", a.err)
	}
	vlogtest.VerifyCosigned(t, w, req.Checkpoint, a.resp.Signatures)
}

// raftWatchStore is the watch store over one member's KV service, as the
// lifecycle's adapter is.
type raftWatchStore struct{ *KVService }

func (s raftWatchStore) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := s.KVService.Get(ctx, key)
	var absent *KeyNotFoundError
	if errors.As(err, &absent) {
		return nil, nil
	}
	return value, err
}

func (s raftWatchStore) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	pairs, err := s.KVService.Scan(ctx, prefix)
	if err != nil {
		return err
	}
	for k, v := range pairs {
		if err := fn(k, v); err != nil {
			return err
		}
	}
	return nil
}

// TestCosigner_RemembersAcrossALeaderChange cosigns through the leader of a
// group of three, moves the leadership, and has the new leader's node refuse
// a fork of what the first one signed and extend it with the same key.
func TestCosigner_RemembersAcrossALeaderChange(t *testing.T) {
	const shardID = uint64(9031)
	c := raftharness.NewCluster(t, 3)
	startImportLeaderClusterShard(t, c, shardID)
	node := func(i int) LogService {
		kv := NewKVService(alwaysEnabledHost{raftbackend.New(c.Hosts[i])}, shardID).(*KVService)
		return newCosignerService(t, raftWatchStore{kv}, nil)
	}
	leader, replica := waitForLeaderExcept(t, c.Hosts, shardID, nil)
	log := vlogtest.NewLog(t, watchedOrigin, "a", "b", "c", "d")
	first := node(leader)
	w := createWatch(t, first, log)
	if _, err := first.Cosign(acmeCtx(), cosignRequest(t, log, 0, 3)); err != nil {
		t.Fatalf("Cosign at the first leader: %v", err)
	}

	if err := c.Hosts[leader].RequestLeaderTransfer(context.Background(), shardID, replica%3+1); err != nil {
		t.Fatalf("RequestLeaderTransfer: %v", err)
	}
	next, _ := waitForLeaderExcept(t, c.Hosts, shardID, map[uint64]bool{replica: true})
	second := node(next)
	var stale *vlog.StaleCheckpointError
	if _, err := second.Cosign(acmeCtx(), cosignRequest(t, log, 0, 4)); !errors.As(err, &stale) || stale.Size != 3 {
		t.Fatalf("Cosign from 0 at the second leader = %v, want StaleCheckpointError with 3", err)
	}
	var not *vlog.CheckpointNotExtendingError
	if _, err := second.Cosign(acmeCtx(), cosignRequest(t, log.WithEntries("a", "x", "c", "d"), 3, 4)); !errors.As(err, &not) {
		t.Fatalf("Cosign of a fork at the second leader = %v, want CheckpointNotExtendingError", err)
	}
	req := cosignRequest(t, log, 3, 4)
	got, err := second.Cosign(acmeCtx(), req)
	if err != nil {
		t.Fatalf("Cosign at the second leader: %v", err)
	}
	vlogtest.VerifyCosigned(t, w, req.Checkpoint, got.Signatures)
}

// TestCosigner_KeepsTenantsApart refuses a caller that names another tenant,
// and finds none of another tenant's watches.
func TestCosigner_KeepsTenantsApart(t *testing.T) {
	svc := newCosignerService(t, kvstore.NewMemoryKVStore(), nil)
	log := vlogtest.NewLog(t, watchedOrigin, "a")
	createWatch(t, svc, log)
	globex := tenant.WithTenantID(context.Background(), "globex")

	req := cosignRequest(t, log, 0, 1)
	var absent *vlog.WatchNotFoundError
	if _, err := svc.Cosign(globex, req); !errors.As(err, &absent) {
		t.Fatalf("Cosign by another tenant = %v, want WatchNotFoundError", err)
	}
	if err := svc.DeleteWatch(globex, &DeleteWatchRequest{Origin: log.Origin}); !errors.As(err, &absent) {
		t.Fatalf("DeleteWatch by another tenant = %v, want WatchNotFoundError", err)
	}
	req.TenantID = "acme"
	_, cosignErr := svc.Cosign(globex, req)
	_, createErr := svc.CreateWatch(globex, &CreateWatchRequest{TenantID: "acme", Watch: log.Watch(vlog.WatchCosigner{Name: "n"})})
	_, listErr := svc.ListWatches(globex, &ListWatchesRequest{TenantID: "acme"})
	deleteErr := svc.DeleteWatch(globex, &DeleteWatchRequest{TenantID: "acme", Origin: log.Origin})
	for verb, err := range map[string]error{"Cosign": cosignErr, "CreateWatch": createErr, "ListWatches": listErr, "DeleteWatch": deleteErr} {
		if err == nil || errors.As(err, &absent) {
			t.Errorf("%s in another tenant = %v, want a tenant refusal", verb, err)
		}
	}
	if list, err := svc.ListWatches(acmeCtx(), &ListWatchesRequest{}); err != nil || len(list) != 1 || list[0].Signed {
		t.Fatalf("ListWatches = %+v, %v; want the watch untouched", list, err)
	}
	if err := svc.DeleteWatch(acmeCtx(), &DeleteWatchRequest{Origin: log.Origin}); err != nil {
		t.Fatalf("DeleteWatch: %v", err)
	}
}

// TestCosigner_NeedsAWatchStore refuses each verb on a node without one.
// TestCosigner_NamesAnUnreadableWatchToItsTenantOnly lists the readable watch
// beside the record that cannot be read, tells another tenant nothing of
// either, and removes the record by the name the list gave it.
func TestCosigner_NamesAnUnreadableWatchToItsTenantOnly(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := newCosignerService(t, store, nil)
	createWatch(t, svc, vlogtest.NewLog(t, watchedOrigin, "a"))
	var damaged string
	if err := store.Scan(context.Background(), "", func(key string, _ []byte) error { damaged = key; return nil }); err != nil || damaged == "" {
		t.Fatalf("Scan = %q, %v; want the watch record", damaged, err)
	}
	createWatch(t, svc, vlogtest.NewLog(t, "other.example.com", "a"))
	if err := store.Put(context.Background(), damaged, []byte("{")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	globex := tenant.WithTenantID(context.Background(), "globex")
	if list, err := svc.ListWatches(globex, &ListWatchesRequest{}); err != nil || len(list) != 0 {
		t.Fatalf("ListWatches by another tenant = %+v, %v; want none", list, err)
	}
	list, err := svc.ListWatches(acmeCtx(), &ListWatchesRequest{})
	if err != nil || len(list) != 2 || list[0].Unreadable == nil || list[1].Origin != "other.example.com" {
		t.Fatalf("ListWatches = %+v, %v; want the unreadable record and the other watch", list, err)
	}
	record := list[0].Unreadable.Record
	var absent *vlog.WatchNotFoundError
	if err := svc.DeleteWatch(globex, &DeleteWatchRequest{Origin: record}); !errors.As(err, &absent) {
		t.Fatalf("DeleteWatch by another tenant = %v, want WatchNotFoundError", err)
	}
	if err := svc.DeleteWatch(acmeCtx(), &DeleteWatchRequest{Origin: record}); err != nil {
		t.Fatalf("DeleteWatch: %v", err)
	}
	if list, err := svc.ListWatches(acmeCtx(), &ListWatchesRequest{}); err != nil || len(list) != 1 || list[0].Unreadable != nil {
		t.Fatalf("ListWatches after the delete = %+v, %v; want the other watch only", list, err)
	}
}

func TestCosigner_NeedsAWatchStore(t *testing.T) {
	svc := newCosignerService(t, nil, nil)
	var missing *SubsystemNotConfiguredError
	if _, err := svc.Cosign(acmeCtx(), &CosignRequest{}); !errors.As(err, &missing) {
		t.Fatalf("Cosign = %v, want SubsystemNotConfiguredError", err)
	}
}

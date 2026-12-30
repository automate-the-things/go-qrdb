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

package volume

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

func newTestReporter(t *testing.T, nodeID string, opts ...ReporterOption) (*Reporter, *fakeMVCC, *fakeLeases) {
	t.Helper()
	leases := newFakeLeases()
	mvcc := newFakeMVCC(leases)
	r, err := NewReporter(mvcc, leases, nodeID, opts...)
	if err != nil {
		t.Fatalf("NewReporter: %v", err)
	}
	return r, mvcc, leases
}

func TestNewReporter_RequiresDependencies(t *testing.T) {
	leases := newFakeLeases()
	mvcc := newFakeMVCC(leases)

	if _, err := NewReporter(nil, leases, "node-1"); err == nil {
		t.Fatal("NewReporter(nil mvcc) should fail")
	}
	if _, err := NewReporter(mvcc, nil, "node-1"); err == nil {
		t.Fatal("NewReporter(nil leases) should fail")
	}
	if _, err := NewReporter(mvcc, leases, ""); err == nil {
		t.Fatal("NewReporter(empty node id) should fail")
	}
}

func TestReporter_ReportWritesLeaseAttachedRecord(t *testing.T) {
	r, mvcc, leases := newTestReporter(t, "node-1")
	ctx := context.Background()

	report := NodeReport{Pools: map[string]PoolOnNode{
		"fast": {Mapped: true, Health: Health{State: StateReady}},
	}}
	if err := r.Report(ctx, report); err != nil {
		t.Fatalf("Report: %v", err)
	}

	raw, err := mvcc.Get(ctx, NodeReportKey("node-1"))
	if err != nil || raw == nil {
		t.Fatalf("Get after Report: raw=%v err=%v", raw, err)
	}
	var got NodeReport
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.NodeID != "node-1" {
		t.Fatalf("Report did not stamp NodeID, got %+v", got)
	}
	if got.ReportedAt.IsZero() {
		t.Fatal("Report did not stamp ReportedAt")
	}
	if len(leases.keys) != 1 {
		t.Fatalf("leases.keys = %v, want exactly one lease covering the record", leases.keys)
	}
}

func TestReporter_ReportRejectsForeignNodeID(t *testing.T) {
	r, _, _ := newTestReporter(t, "node-1")
	err := r.Report(context.Background(), NodeReport{NodeID: "node-2"})
	if err == nil {
		t.Fatal("Report(foreign node id) should fail")
	}
}

func TestReporter_SecondReportReusesTheLease(t *testing.T) {
	r, _, leases := newTestReporter(t, "node-1")
	ctx := context.Background()

	if err := r.Report(ctx, readyReport("node-1", "fast", StateReady)); err != nil {
		t.Fatalf("Report (first): %v", err)
	}
	firstLease := r.leaseID
	if err := r.Report(ctx, readyReport("node-1", "fast", StateReady)); err != nil {
		t.Fatalf("Report (second): %v", err)
	}
	if r.leaseID != firstLease {
		t.Fatalf("second Report granted a new lease (%d != %d); want KeepAlive on the same one", r.leaseID, firstLease)
	}
	if _, err := leases.KeepAlive(ctx, firstLease); err != nil {
		t.Fatalf("the lease from the first Report should still be alive: %v", err)
	}
}

func TestReporter_SelfHealsAfterLeaseLost(t *testing.T) {
	r, _, leases := newTestReporter(t, "node-1")
	ctx := context.Background()

	if err := r.Report(ctx, readyReport("node-1", "fast", StateReady)); err != nil {
		t.Fatalf("Report (first): %v", err)
	}
	lost := r.leaseID
	leases.expire(lost) // simulate the engine sweeping the lease away

	if err := r.Report(ctx, readyReport("node-1", "fast", StateReady)); err != nil {
		t.Fatalf("Report after lease loss should self-heal, got: %v", err)
	}
	if r.leaseID == lost {
		t.Fatal("Report after lease loss should have granted a fresh lease")
	}
}

func TestReporter_ReportPropagatesGrantFailure(t *testing.T) {
	r, _, leases := newTestReporter(t, "node-1")
	wantErr := errors.New("grant unavailable")
	leases.setFailGrant(wantErr)
	if err := r.Report(context.Background(), readyReport("node-1", "fast", StateReady)); !errors.Is(err, wantErr) {
		t.Fatalf("Report error = %v, want %v", err, wantErr)
	}
}

func TestReporter_StartPublishesThenRefreshes(t *testing.T) {
	r, mvcc, _ := newTestReporter(t, "node-1", WithReporterLeaseTTL(50*time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	calls := 0
	build := func() NodeReport {
		calls++
		return NodeReport{Pools: map[string]PoolOnNode{"fast": {Mapped: true}}}
	}
	if err := r.Start(ctx, build); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = r.Close() }()

	if calls != 1 {
		t.Fatalf("Start should publish once synchronously before returning, calls=%d", calls)
	}
	if raw, err := mvcc.Get(context.Background(), NodeReportKey("node-1")); err != nil || raw == nil {
		t.Fatalf("Start did not publish an initial report: raw=%v err=%v", raw, err)
	}
}

func TestReporter_StartNotIdempotent(t *testing.T) {
	r, _, _ := newTestReporter(t, "node-1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	build := func() NodeReport { return NodeReport{} }
	if err := r.Start(ctx, build); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = r.Close() }()

	if err := r.Start(ctx, build); err == nil {
		t.Fatal("a second Start should fail")
	}
}

func TestReporter_CloseRevokesAndDeletesTheRecord(t *testing.T) {
	r, mvcc, _ := newTestReporter(t, "node-1")
	ctx := context.Background()
	if err := r.Report(ctx, readyReport("node-1", "fast", StateReady)); err != nil {
		t.Fatalf("Report: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	raw, err := mvcc.Get(ctx, NodeReportKey("node-1"))
	if err != nil {
		t.Fatalf("Get after Close: %v", err)
	}
	if raw != nil {
		t.Fatal("Close should revoke the lease and delete the published report")
	}
	// Idempotent.
	if err := r.Close(); err != nil {
		t.Fatalf("Close (second): %v", err)
	}
}

func TestReporter_CloseBeforeAnyReportIsANoOp(t *testing.T) {
	r, _, _ := newTestReporter(t, "node-1")
	if err := r.Close(); err != nil {
		t.Fatalf("Close (never reported): %v", err)
	}
}

func TestReporter_WithReporterLeaseTTL(t *testing.T) {
	leases := newFakeLeases()
	mvcc := newFakeMVCC(leases)
	r, err := NewReporter(mvcc, leases, "node-1", WithReporterLeaseTTL(30*time.Second))
	if err != nil {
		t.Fatalf("NewReporter: %v", err)
	}
	if r.ttl != 30*time.Second {
		t.Fatalf("ttl = %v, want 30s", r.ttl)
	}

	r2, err := NewReporter(mvcc, leases, "node-2", WithReporterLeaseTTL(-1))
	if err != nil {
		t.Fatalf("NewReporter: %v", err)
	}
	if r2.ttl != DefaultLeaseTTL {
		t.Fatalf("ttl after WithReporterLeaseTTL(-1) = %v, want default %v", r2.ttl, DefaultLeaseTTL)
	}
}

func TestReporter_WithReporterInterval(t *testing.T) {
	r, _, _ := newTestReporter(t, "node-1", WithReporterInterval(time.Second))
	if r.interval != time.Second {
		t.Fatalf("interval = %v, want 1s", r.interval)
	}

	r2, _, _ := newTestReporter(t, "node-2", WithReporterInterval(0))
	if r2.interval != DefaultReportInterval {
		t.Fatalf("interval after WithReporterInterval(0) = %v, want default %v", r2.interval, DefaultReportInterval)
	}
}

// TestReporter_StartRetriesAFailedInitialReport pins the boot-time case: the
// first publish fails (no system-shard leader yet), Start still succeeds, and
// the refresh loop publishes the report once the failure clears. A Reporter
// that gave up here left its node out of every raft placement.
func TestReporter_StartRetriesAFailedInitialReport(t *testing.T) {
	r, mvcc, leases := newTestReporter(t, "node-1", WithReporterInterval(10*time.Millisecond))
	leases.setFailGrant(errors.New("not leader for shard 1, leader unknown"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	build := func() NodeReport {
		return NodeReport{Pools: map[string]PoolOnNode{"fast": {Mapped: true}}}
	}
	if err := r.Start(ctx, build); err != nil {
		t.Fatalf("Start with a failing initial report = %v, want nil", err)
	}
	defer func() { _ = r.Close() }()

	if raw, err := mvcc.Get(context.Background(), NodeReportKey("node-1")); err != nil || raw != nil {
		t.Fatalf("report published while Grant fails: raw=%v err=%v", raw, err)
	}

	leases.setFailGrant(nil)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		raw, err := mvcc.Get(context.Background(), NodeReportKey("node-1"))
		assert.NoErrorf(c, err, "refresh loop never published the report after the failure cleared: raw=%v", raw)
		assert.NotNilf(c, raw, "refresh loop never published the report after the failure cleared: err=%v", err)
	}, 5*time.Second, 5*time.Millisecond)
}

// TestReporter_NoPoolsWritesOnce pins that a node naming no volume pool
// leaves an idle store alone: one unleased report at the start, which also
// replaces what the node reported before a restart, and then no write, lease
// grant or keepalive however many intervals pass.
func TestReporter_NoPoolsWritesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, mvcc, leases := newTestReporter(t, "node-1")
		ctx := context.Background()
		putTestNodeReport(t, mvcc.fakeKV, readyReport("node-1", "fast", StateReady))

		if err := r.Start(ctx, func() NodeReport { return NodeReport{} }); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { require.NoError(t, r.Close()) }()
		time.Sleep(10*DefaultReportInterval + time.Millisecond)
		synctest.Wait()

		if got := mvcc.writes.Load(); got != 1 {
			t.Fatalf("store writes over ten idle intervals = %d, want only the initial report", got)
		}
		if n := grantedLeases(leases); n != 0 {
			t.Fatalf("granted %d lease(s) for a report without pools; its expiry would write", n)
		}
		var got NodeReport
		require.NoError(t, json.Unmarshal(mustGet(t, mvcc.fakeKV, NodeReportKey("node-1")), &got))
		if got.NodeID != "node-1" || len(got.Pools) != 0 {
			t.Fatalf("report = %+v, want node-1's earlier pools replaced by none", got)
		}
	})
}

// TestReporter_NoPoolsRetriesAFailedWrite: only a report that landed ends the
// writes; a failed one is retried on the next interval.
func TestReporter_NoPoolsRetriesAFailedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, mvcc, _ := newTestReporter(t, "node-1")
		mvcc.setFailPut(errors.New("not leader for shard 1, leader unknown"))

		if err := r.Start(context.Background(), func() NodeReport { return NodeReport{} }); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { require.NoError(t, r.Close()) }()
		time.Sleep(DefaultReportInterval + time.Millisecond)
		synctest.Wait()
		if got := mvcc.writes.Load(); got != 2 {
			t.Fatalf("writes while Put fails = %d, want the initial one and one retry", got)
		}

		mvcc.setFailPut(nil)
		time.Sleep(3 * DefaultReportInterval)
		synctest.Wait()
		if got := mvcc.writes.Load(); got != 3 {
			t.Fatalf("writes after the failure cleared = %d, want exactly one more", got)
		}
	})
}

// stuckMVCC accepts no write: Put and PutWithLease block until ctx ends, as a
// proposal does while the shard has no leader.
type stuckMVCC struct{ *fakeMVCC }

func (stuckMVCC) Put(ctx context.Context, _ string, _ []byte) error {
	<-ctx.Done()
	return ctx.Err()
}

func (stuckMVCC) PutWithLease(ctx context.Context, _ string, _ []byte, _ int64) (*kv.KeyValue, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestReporter_StartIsBoundedWhileTheStoreIsStuck gives Start a ctx without a
// deadline and a store that never answers: it returns after the lease TTL.
func TestReporter_StartIsBoundedWhileTheStoreIsStuck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, mvcc, leases := newTestReporter(t, "node-1")
		r, err := NewReporter(stuckMVCC{mvcc}, leases, "node-1")
		if err != nil {
			t.Fatalf("NewReporter: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		begin := time.Now()
		if err := r.Start(ctx, func() NodeReport { return NodeReport{} }); err != nil {
			t.Fatalf("Start: %v", err)
		}
		if waited := time.Since(begin); waited != DefaultLeaseTTL {
			t.Fatalf("Start returned after %v, want the lease TTL %v", waited, DefaultLeaseTTL)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// TestReporter_PoolsRefreshEveryInterval pins that a node naming a pool keeps
// refreshing: every interval rewrites the report, a state change shows within
// one, and a report that names pools again after naming none is written and
// leased again.
func TestReporter_PoolsRefreshEveryInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, mvcc, _ := newTestReporter(t, "node-1")
		var report atomic.Pointer[NodeReport]
		set := func(rep NodeReport) { report.Store(&rep) }
		stored := func() NodeReport {
			var got NodeReport
			require.NoError(t, json.Unmarshal(mustGet(t, mvcc.fakeKV, NodeReportKey("node-1")), &got))
			return got
		}

		set(readyReport("node-1", "fast", StateReady))
		if err := r.Start(context.Background(), func() NodeReport { return *report.Load() }); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { require.NoError(t, r.Close()) }()
		time.Sleep(3*DefaultReportInterval + time.Millisecond)
		synctest.Wait()
		if got := mvcc.writes.Load(); got != 4 {
			t.Fatalf("writes = %d, want the initial report and three refreshes", got)
		}
		if age := time.Since(stored().ReportedAt); age > DefaultReportInterval {
			t.Fatalf("stored report is %v old, want it refreshed within the interval", age)
		}

		set(readyReport("node-1", "fast", StateLocked))
		time.Sleep(DefaultReportInterval)
		synctest.Wait()
		if got := stored().Pools["fast"].Health.State; got != StateLocked {
			t.Fatalf("state one interval after the change = %q, want %q", got, StateLocked)
		}

		set(NodeReport{})
		time.Sleep(3 * DefaultReportInterval)
		synctest.Wait()
		if got := mvcc.writes.Load(); got != 6 || len(stored().Pools) != 0 {
			t.Fatalf("writes = %d, stored = %+v; want one write that drops the pools", got, stored())
		}

		set(readyReport("node-1", "fast", StateReady))
		time.Sleep(2 * DefaultReportInterval)
		synctest.Wait()
		if got := mvcc.writes.Load(); got != 8 || stored().Pools["fast"].Health.State != StateReady {
			t.Fatalf("writes = %d, stored = %+v; want the refresh resumed", got, stored())
		}

		// Naming none a second time must be written again.
		set(NodeReport{})
		time.Sleep(2 * DefaultReportInterval)
		synctest.Wait()
		if got := mvcc.writes.Load(); got != 9 || len(stored().Pools) != 0 {
			t.Fatalf("writes = %d, stored = %+v; want the pools dropped again", got, stored())
		}
	})
}

func TestReporter_WithReporterLogger(t *testing.T) {
	leases := newFakeLeases()
	mvcc := newFakeMVCC(leases)
	r, err := NewReporter(mvcc, leases, "node-1", WithReporterLogger(nil))
	if err != nil {
		t.Fatalf("NewReporter: %v", err)
	}
	if r.logger == nil {
		t.Fatal("WithReporterLogger(nil) left the logger nil")
	}
}

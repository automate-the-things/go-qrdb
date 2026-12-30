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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// reunsealKV is an in-memory clusterseal.KV.
type reunsealKV struct {
	mu sync.Mutex
	m  map[string][]byte
}

func (k *reunsealKV) Get(_ context.Context, key string) ([]byte, bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	v, ok := k.m[key]
	return v, ok, nil
}
func (k *reunsealKV) PutIfAbsent(_ context.Context, key string, v []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if _, ok := k.m[key]; ok {
		return false, nil
	}
	k.m[key] = v
	return true, nil
}
func (k *reunsealKV) CompareAndSwap(_ context.Context, key string, exp, next []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if string(k.m[key]) != string(exp) {
		return false, nil
	}
	k.m[key] = next
	return true, nil
}
func (k *reunsealKV) Put(_ context.Context, key string, v []byte) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.m[key] = v
	return nil
}
func (k *reunsealKV) Scan(_ context.Context, prefix string) (map[string][]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := map[string][]byte{}
	for key, v := range k.m {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			out[key] = v
		}
	}
	return out, nil
}

// ScanStale reads the same map: this single-process store has no quorum,
// so its local copy is always current.
func (k *reunsealKV) ScanStale(ctx context.Context, prefix string) (map[string][]byte, error) {
	return k.Scan(ctx, prefix)
}

// reunsealGate reports every feature activated.
type reunsealGate struct{}

func (reunsealGate) Activated(feature.Feature) bool { return true }
func (reunsealGate) ActivationsLoaded() bool        { return true }

// TestNodeUnseal_LeavesAClusterSealedTenantSealed (from the final review):
// a system-managed tenant sealed cluster-wide by its own record before a node
// seal stays sealed when the node is unsealed and its record cleared -- the
// node seal did not move it, so the node unseal must not unseal it; otherwise
// it would hold its key while its record says sealed, a record the tenant
// admin could then never clear.
func TestNodeUnseal_LeavesAClusterSealedTenantSealed(t *testing.T) {
	ctx := context.Background()
	reg := newEnforcerRegistry(t)
	sys := reg.SystemBarrier()
	if _, err := reg.RegisterTenant(ctx, "auto", seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "tenants/auto/root"}, seal.NewSystemBarrierStrategy(sys)); err != nil {
		t.Fatal(err)
	}
	if err := reg.InitializeTenant(ctx, "auto", seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	m, err := clusterseal.NewMonitor(clusterseal.Config{
		KV: &reunsealKV{m: map[string][]byte{}}, Enforcer: &SealEnforcer{Barriers: reg}, Self: "1",
		Members: func(context.Context) ([]string, error) { return []string{"1"}, nil }, Gate: reunsealGate{},
	})
	if err != nil {
		t.Fatal(err)
	}
	m.Run(cancelledCtx())
	if _, err := m.Seal(ctx, clusterseal.TenantBarrier("auto"), clusterseal.Principal{Name: "t-admin", Tenant: "auto"}); err != nil {
		t.Fatal(err)
	}
	tb, _ := reg.GetTenant("auto")
	t.Logf("after cluster tenant seal: auto sealed=%v", tb.IsSealed())
	if _, err := m.Seal(ctx, clusterseal.NodeBarrier(), clusterseal.Principal{Name: "op"}); err != nil {
		t.Fatal(err)
	}
	t.Logf("after cluster node seal: sys sealed=%v auto sealed=%v", sys.IsSealed(), tb.IsSealed())
	if err := sys.Unseal(ctx, seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Clear(ctx, clusterseal.NodeBarrier(), clusterseal.Principal{Name: "op"}); err != nil {
		t.Fatal(err)
	}
	m.Run(cancelledCtx())
	if !m.Refuses(clusterseal.TenantBarrier("auto")) {
		t.Fatal("precondition: the tenant's record no longer refuses it")
	}
	if !tb.IsSealed() {
		t.Fatal("a tenant whose cluster record is sealed holds its key again after the node unseal")
	}
	// The tenant's admin can still unseal it -- the step that clears its
	// record -- rather than finding it unsealed already.
	if err := reg.UnsealTenant(ctx, "auto", seal.Credentials{}); err != nil {
		t.Fatalf("the tenant admin's unseal: %v (already unsealed: %v)", err, errors.Is(err, seal.ErrAlreadyUnsealed))
	}
}

// cancelledCtx makes Monitor.Run make one read and return.
func cancelledCtx() context.Context {
	c, cancel := context.WithCancel(context.Background())
	cancel()
	return c
}

// errStreamGateClosed is the refusal the test gate answers once it closes.
var errStreamGateClosed = errors.New("stream gate closed")

// testStreamGate is the gate a seal closes before it ends streams, as the
// monitor does: the published record (or an expired lease) first, End* after.
type testStreamGate struct{ closed atomic.Bool }

func (g *testStreamGate) refuses() error {
	if g.closed.Load() {
		return errStreamGateClosed
	}
	return nil
}

// sealNow lands a seal exactly as the monitor does: close the gate, then end
// every stream.
func (g *testStreamGate) sealNow(streams *clusterseal.Streams, cause error) {
	g.closed.Store(true)
	streams.EndAll(cause)
}

// openSealedStream opens one stream kind through svc and returns a channel
// that closes when the stream ends.
type openSealedStream func(*sealedWatchService) (<-chan struct{}, error)

func sealedStreamKinds() map[string]openSealedStream {
	return map[string]openSealedStream{
		"Watch": func(s *sealedWatchService) (<-chan struct{}, error) {
			w, err := s.Watch(context.Background(), "k")
			if err != nil {
				return nil, err
			}
			done := make(chan struct{})
			go func() {
				for range w.Events() {
				}
				close(done)
			}()
			return done, nil
		},
		"WatchPrefix": func(s *sealedWatchService) (<-chan struct{}, error) {
			w, err := s.WatchPrefix(context.Background(), "k")
			if err != nil {
				return nil, err
			}
			done := make(chan struct{})
			go func() {
				for range w.Events() {
				}
				close(done)
			}()
			return done, nil
		},
		"WatchEntity": func(s *sealedWatchService) (<-chan struct{}, error) {
			ch, err := s.WatchEntity(context.Background(), &service.WatchEntityRequest{})
			if err != nil {
				return nil, err
			}
			done := make(chan struct{})
			go func() {
				for range ch {
				}
				close(done)
			}()
			return done, nil
		},
		"WatchEntityType": func(s *sealedWatchService) (<-chan struct{}, error) {
			ch, err := s.WatchEntityType(context.Background(), &service.WatchEntityTypeRequest{})
			if err != nil {
				return nil, err
			}
			done := make(chan struct{})
			go func() {
				for range ch {
				}
				close(done)
			}()
			return done, nil
		},
	}
}

// TestSealedWatchService_SealLandingMidOpenEndsTheStream: a seal that lands
// while a stream is opening -- after the request passed the gate, before the
// stream is registered -- must still end it. The seal is landed from inside
// the inner open, the narrowest point of that window.
func TestSealedWatchService_SealLandingMidOpenEndsTheStream(t *testing.T) {
	for name, open := range sealedStreamKinds() {
		t.Run(name, func(t *testing.T) {
			streams := clusterseal.NewStreams()
			gate := &testStreamGate{}
			cause := &clusterseal.SealedError{Barrier: clusterseal.TenantBarrier("acme")}
			inner := &queuedWatchService{onOpen: func() { gate.sealNow(streams, cause) }}
			done, err := open(newSealedWatchService(inner, streams, "acme", "orders", gate.refuses))
			if err != nil {
				// Refusing the open outright is as good as ending it.
				return
			}
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("a stream opened as the seal landed outlived the seal")
			}
			if streams.Len() != 0 {
				t.Fatalf("subscriptions = %d after the seal", streams.Len())
			}
		})
	}
}

// TestSealedWatchService_SealLandedBeforeTheSubscriptionRefusesTheOpen: a
// seal that has already closed the gate and ended every stream by the time
// the stream subscribes -- it passed resolution just before -- must not open:
// nothing would ever end it.
func TestSealedWatchService_SealLandedBeforeTheSubscriptionRefusesTheOpen(t *testing.T) {
	for name, open := range sealedStreamKinds() {
		t.Run(name, func(t *testing.T) {
			streams := clusterseal.NewStreams()
			gate := &testStreamGate{}
			gate.sealNow(streams, &clusterseal.SealStateUnconfirmedError{})
			inner := &queuedWatchService{}
			_, err := open(newSealedWatchService(inner, streams, "acme", "orders", gate.refuses))
			if !errors.Is(err, errStreamGateClosed) {
				t.Fatalf("open after the seal: err = %v, want the gate's refusal", err)
			}
			if streams.Len() != 0 {
				t.Fatalf("subscriptions = %d after a refused open", streams.Len())
			}
		})
	}
}

// stateProbe is a sealed-window probe that reports its seal state directly,
// as the embedded node's listener probe does while its restart release check
// has not admitted it: closed, and not confirmed sealed.
type stateProbe struct{ sealed, unconfirmed bool }

func (p *stateProbe) IsSealed() bool { return p.sealed }

func (p *stateProbe) SealState() (sealed, unconfirmed bool) { return p.sealed, p.unconfirmed }

// TestNodeRefusal_ProbeUnconfirmedWithoutClusterSeal: a node with no cluster
// seal whose probe reports (sealed, unconfirmed) -- an embedded node still
// waiting on its restart release check -- refuses every request with the
// retryable unconfirmed refusal, and serves once the probe opens.
func TestNodeRefusal_ProbeUnconfirmedWithoutClusterSeal(t *testing.T) {
	probe := &stateProbe{sealed: true, unconfirmed: true}
	s := &Server{opts: serverOptions{sealedWindowProbe: probe}}

	if _, ok := errors.AsType[*clusterseal.SealStateUnconfirmedError](s.nodeRefusal()); !ok {
		t.Fatalf("pending node: nodeRefusal = %v, want *clusterseal.SealStateUnconfirmedError", s.nodeRefusal())
	}
	r := newRESTRegistry(nil, nil, tenantid.System, withNodeRefusal(s.nodeRefusal))
	if _, ok := errors.AsType[*clusterseal.SealStateUnconfirmedError](r.StreamRefusal("acme", "default")); !ok {
		t.Fatalf("pending node: StreamRefusal = %v, want *clusterseal.SealStateUnconfirmedError", r.StreamRefusal("acme", "default"))
	}

	probe.sealed, probe.unconfirmed = false, false
	if err := s.nodeRefusal(); err != nil {
		t.Fatalf("admitted node: nodeRefusal = %v, want nil", err)
	}
	if err := r.StreamRefusal("acme", "default"); err != nil {
		t.Fatalf("admitted node: StreamRefusal = %v, want nil", err)
	}
}

// TestClusterSealRetryable: the errors of a system shard electing, as the
// system store reports them, are transient; everything else is final.
func TestClusterSealRetryable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		// The #654 failure, verbatim: a linearizable read timing out.
		{"read timeout", &service.ReadError{Err: quicraft.ErrTimeout}, true},
		{"proposal dropped", quicraft.ErrDropped, true},
		{"aborted by a leadership change", quicraft.ErrAborted, true},
		{"busy", quicraft.ErrBusy, true},
		{"raft not leader", quicraft.ErrNotLeader, true},
		{"shard not ready", quicraft.ErrShardNotReady, true},
		{"read index not ready", &service.ReadError{Err: quicraft.ErrReadIndexNotReady}, true},
		{"no leader known", &service.NotLeaderError{}, true},
		{"leader moved", &service.NotLeaderError{LeaderID: 3}, true},
		{"leader moved past the transport", &transport.NotLeaderError{LeaderID: 3}, true},
		{"nil", nil, false},
		{"sealed", seal.ErrSealed, false},
		{"epoch conflict", &clusterseal.SealEpochConflictError{Barrier: clusterseal.TenantBarrier("rt1")}, false},
		{"cancelled", context.Canceled, false},
		{"raft cancelled", quicraft.ErrCanceled, false},
		{"host closed", quicraft.ErrClosed, false},
		{"shard not found", quicraft.ErrShardNotFound, false},
		{"anything else", errors.New("permission denied"), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClusterSealRetryable(tc.err); got != tc.want {
				t.Fatalf("ClusterSealRetryable(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// lapseClock is a clusterseal.Clock that moves only when the test advances
// it; its After never fires, so the monitor polls only when Run is called.
type lapseClock struct{ now atomic.Int64 }

func (c *lapseClock) Now() time.Time                       { return time.Unix(0, c.now.Load()) }
func (c *lapseClock) After(time.Duration) <-chan time.Time { return nil }
func (c *lapseClock) advance(d time.Duration)              { c.now.Add(int64(d)) }

const lapseLease = 3 * time.Second

// newLapsingMonitor builds a monitor over an unsealed node barrier whose
// lease is renewed once, by one poll, at the clock's start.
func newLapsingMonitor(t *testing.T) (*clusterseal.Monitor, *lapseClock) {
	t.Helper()
	clock := &lapseClock{}
	clock.now.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	m, err := clusterseal.NewMonitor(clusterseal.Config{
		KV: &reunsealKV{m: map[string][]byte{}}, Enforcer: &SealEnforcer{Barriers: newEnforcerRegistry(t)}, Self: "1",
		Members: func(context.Context) ([]string, error) { return []string{"1"}, nil }, Gate: reunsealGate{},
		Lease: lapseLease, PollInterval: time.Second, Clock: clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	m.Run(cancelledCtx())
	return m, clock
}

// TestClusterSeal_LapsedLeaseIsUnconfirmedNotSealed: a node whose lease on
// the seal records lapses -- the system shard leaderless longer than the
// lease, its barrier unsealed throughout -- refuses as
// SEAL_STATE_UNCONFIRMED on every surface, never as SEALED (DS-1689).
func TestClusterSeal_LapsedLeaseIsUnconfirmedNotSealed(t *testing.T) {
	m, clock := newLapsingMonitor(t)
	probe := NodeSealProbe(boolProbe(false), m)
	srv := &Server{opts: serverOptions{clusterSeal: m, sealedWindowProbe: probe}}
	if sealed, unconfirmed := sealedwindow.Sample(probe); sealed || unconfirmed {
		t.Fatalf("fresh lease: SealState = (%v, %v), want serving", sealed, unconfirmed)
	}
	if err := srv.nodeRefusal(); err != nil {
		t.Fatalf("fresh lease: nodeRefusal = %v, want nil", err)
	}

	clock.advance(lapseLease + time.Second)

	// The status API reports the state as it is: the record unsealed, this
	// node cut off from it.
	if r := clusterseal.ReportOf(m, clusterseal.NodeBarrier()); r.Sealed || r.Local != clusterseal.LocalCutOff {
		t.Fatalf("lapsed lease: report sealed=%v local=%q, want unsealed and %q", r.Sealed, r.Local, clusterseal.LocalCutOff)
	}
	if sealed, unconfirmed := sealedwindow.Sample(probe); !sealed || !unconfirmed {
		t.Fatalf("lapsed lease: SealState = (%v, %v), want closed and unconfirmed", sealed, unconfirmed)
	}
	err := srv.nodeRefusal()
	if _, ok := errors.AsType[*clusterseal.SealStateUnconfirmedError](err); !ok {
		t.Fatalf("lapsed lease: nodeRefusal = %v, want *clusterseal.SealStateUnconfirmedError", err)
	}
	if _, ok := errors.AsType[*clusterseal.SealedError](err); ok {
		t.Fatalf("lapsed lease: nodeRefusal = %v, reported as sealed", err)
	}
	if reason, _, ok := replicaforward.Refusal(err); !ok || reason != replicaforward.ReasonSealStateUnconfirmed {
		t.Fatalf("lapsed lease: wire reason %q (ok %v), want %s", reason, ok, replicaforward.ReasonSealStateUnconfirmed)
	}
	if d := sealedwindow.Decide(sealedwindow.Request{Sealed: true, Unconfirmed: true}); d != sealedwindow.RefuseUnconfirmed {
		t.Fatalf("lapsed lease: gate decision %v, want RefuseUnconfirmed", d)
	}

	// A fresh poll renews the lease and the node serves again.
	m.Run(cancelledCtx())
	if sealed, _ := sealedwindow.Sample(probe); sealed {
		t.Fatal("renewed lease: the node still refuses")
	}
}

// TestNodeSealProbe_CarriesBarrierUnconfirmed: on a clustered node the
// sealed-window probe is the barrier's probe wrapped by NodeSealProbe. A
// barrier that reports closed only because the node cannot confirm its state
// (the release admission still pending) stays unconfirmed through the wrap, so
// every listener refuses with the retryable "not yet confirmed" refusal, not
// "sealed". A barrier that is really sealed still reads sealed, and a cluster
// seal that cannot confirm its state does not turn it into unconfirmed.
func TestNodeSealProbe_CarriesBarrierUnconfirmed(t *testing.T) {
	m, clock := newLapsingMonitor(t)

	pending := NodeSealProbe(&stateProbe{sealed: true, unconfirmed: true}, m)
	if sealed, unconfirmed := sealedwindow.Sample(pending); !sealed || !unconfirmed {
		t.Fatalf("release pending: SealState = (%v, %v), want closed and unconfirmed", sealed, unconfirmed)
	}
	srv := &Server{opts: serverOptions{clusterSeal: m, sealedWindowProbe: pending}}
	err := srv.nodeRefusal()
	if _, ok := errors.AsType[*clusterseal.SealStateUnconfirmedError](err); !ok {
		t.Fatalf("release pending: nodeRefusal = %v, want *clusterseal.SealStateUnconfirmedError", err)
	}

	sealedBarrier := NodeSealProbe(&stateProbe{sealed: true}, m)
	if sealed, unconfirmed := sealedwindow.Sample(sealedBarrier); !sealed || unconfirmed {
		t.Fatalf("sealed barrier: SealState = (%v, %v), want sealed", sealed, unconfirmed)
	}

	open := NodeSealProbe(&stateProbe{}, m)
	if sealed, unconfirmed := sealedwindow.Sample(open); sealed || unconfirmed {
		t.Fatalf("open barrier: SealState = (%v, %v), want serving", sealed, unconfirmed)
	}

	clock.advance(lapseLease + time.Second)
	if sealed, unconfirmed := sealedwindow.Sample(sealedBarrier); !sealed || unconfirmed {
		t.Fatalf("sealed barrier, lapsed lease: SealState = (%v, %v), want sealed", sealed, unconfirmed)
	}
	if sealed, unconfirmed := sealedwindow.Sample(pending); !sealed || !unconfirmed {
		t.Fatalf("release pending, lapsed lease: SealState = (%v, %v), want closed and unconfirmed", sealed, unconfirmed)
	}
}

// TestClusterSeal_LapsedLeaseOverSealedBarrierIsSealed: a sealed node
// barrier is SEALED whatever the lease says; the unconfirmed state never
// hides a seal the node can see.
func TestClusterSeal_LapsedLeaseOverSealedBarrierIsSealed(t *testing.T) {
	m, clock := newLapsingMonitor(t)
	clock.advance(lapseLease + time.Second)
	probe := NodeSealProbe(boolProbe(true), m)
	if sealed, unconfirmed := sealedwindow.Sample(probe); !sealed || unconfirmed {
		t.Fatalf("SealState = (%v, %v), want sealed and confirmed", sealed, unconfirmed)
	}
	srv := &Server{opts: serverOptions{clusterSeal: m, sealedWindowProbe: probe}}
	if _, ok := errors.AsType[*clusterseal.SealedError](srv.nodeRefusal()); !ok {
		t.Fatalf("nodeRefusal = %v, want *clusterseal.SealedError", srv.nodeRefusal())
	}
}

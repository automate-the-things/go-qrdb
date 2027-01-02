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

package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	qkv "github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// activationKV serves only what the feature gate reads and writes; any other
// KV call on it is a test failure (a nil embedded interface panics).
type activationKV struct {
	service.KVServicer
	keys []string
	// unbounded counts the reads made without a deadline.
	unbounded atomic.Int32
}

func (a *activationKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	return a.list(ctx, prefix)
}

// ListStale serves the same keys as ListAll: the fake has one replica, so its
// local (stale) read sees every write the linearizable read does.
func (a *activationKV) ListStale(ctx context.Context, prefix string) ([]string, error) {
	return a.list(ctx, prefix)
}

// list returns the keys under prefix and counts a read made without a deadline.
func (a *activationKV) list(ctx context.Context, prefix string) ([]string, error) {
	if _, ok := ctx.Deadline(); !ok {
		a.unbounded.Add(1)
	}
	var out []string
	for _, k := range a.keys {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	return out, nil
}

func (a *activationKV) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, nil
}

// leader reports the system shard's leader as known or not.
type leader struct {
	known atomic.Bool
	asked atomic.Int32
}

func (l *leader) LeaderID(uint64) (uint64, bool, error) {
	l.asked.Add(1)
	return 1, l.known.Load(), nil
}

type soloSystem struct{}

func (soloSystem) GroupMembership(uint64) (featuregate.GroupMembership, error) {
	return featuregate.GroupMembership{ConfigChangeID: 1, Replicas: map[uint64]string{1: "n1"}}, nil
}

func gatedNode(t *testing.T, kv service.KVServicer, opts ...embedded.Option) *Node {
	t.Helper()
	gate, err := featuregate.New(featuregate.Config{Self: featuregate.Self{ReplicaID: 1}, SystemShardID: 1, Members: soloSystem{}})
	require.NoError(t, err)
	tr, err := embedded.New(kv, struct{ service.AdminServicer }{}, opts...)
	require.NoError(t, err)
	client, err := sdk.NewClient(tr)
	require.NoError(t, err)
	n := &Node{featureGate: gate}
	// As node.go does when a clustered node takes its gate.
	n.releasePending.Store(true)
	n.featureClient.Store(client)
	return n
}

// A clustered node under a cluster that activated a feature its binary lacks
// never advertises: the background start gives up rather than join.
func TestNode_StartFeatureGateNeverAdvertisesUnderAnUnknownActivation(t *testing.T) {
	kv := &activationKV{keys: []string{featuregate.ActivationPrefix + "future-opcode"}}
	n := gatedNode(t, kv)
	l := &leader{}
	l.known.Store(true)

	n.startFeatureGate(l, kv)
	n.featureWG.Wait()
	assert.Nil(t, n.featureAdv.Load(), "the node advertised under an activation it cannot honour")
	var unsupported *featuregate.UnsupportedFeatureError
	assert.ErrorAs(t, n.featureGate.Refusal(), &unsupported, "the refusal must be kept for the node's health")
	n.bgCancel()
	require.NoError(t, n.stopFeatureGate())
}

// TestFeatureGateRefused_RestartReleaseGapIsTerminal: the start loop stops
// on a restart across a release gap as it does on an activated feature the
// binary lacks, however the start wraps it, and retries a store failure.
func TestFeatureGateRefused_RestartReleaseGapIsTerminal(t *testing.T) {
	gap := &release.GapError{Channel: "raft-membership", Local: "0.60.0-alpha", Peer: "0.58.0-alpha"}
	assert.True(t, featureGateRefused(gap))
	assert.True(t, featureGateRefused(fmt.Errorf("start: %w", gap)))
	assert.True(t, featureGateRefused(&featuregate.UnsupportedFeatureError{Feature: "future-opcode"}))
	assert.False(t, featureGateRefused(&featuregate.StoreError{Op: "list releases", Err: errors.New("no leader")}))
	assert.False(t, featureGateRefused(context.DeadlineExceeded))
}

// closingLeader is a leader whose host can be closed, as the quarantine of a
// refused node does.
type closingLeader struct {
	leader
	closed atomic.Int32
}

func (l *closingLeader) Close() error {
	l.closed.Add(1)
	return nil
}

// assertQuarantined checks that a node refused by the release check is off
// the data plane: no advertisement, the Raft host closed, every gated call
// refused, and the refusal kept.
func assertQuarantined(t *testing.T, n *Node, l *closingLeader, target any) {
	t.Helper()
	assert.Nil(t, n.featureAdv.Load(), "a refused node keeps no feature advertisement")
	assert.Nil(t, n.memberAdv.Load(), "a refused node keeps no member record")
	assert.Equal(t, int32(1), l.closed.Load(), "the refused node's Raft host must be closed")
	require.ErrorAs(t, n.Refusal(), target, "the node keeps the refusal")
	probe := n.refusalProbe(nil)
	assert.True(t, probe.IsSealed(), "every data-plane call must be refused")
	sealed, unconfirmed := probe.SealState()
	assert.True(t, sealed)
	assert.False(t, unconfirmed)
	n.bgCancel()
	require.NoError(t, n.stopFeatureGate())
	require.NoError(t, n.stopMemberRecord())
	require.NoError(t, n.stopFeatureGate(), "stopping again after the quarantine must stay safe")
}

func TestNode_RestartReleaseGapQuarantinesTheNode(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	kv := &releaseHistoryKV{keys: map[string]bool{featuregate.ReleasePrefix + "1/0.58.0-alpha": true}}
	n := gatedNode(t, kv, embedded.WithLeaseService(noLeases{}))
	require.NoError(t, n.Refusal(), "a node not yet checked is not refused")
	sealed, unconfirmed := n.refusalProbe(nil).SealState()
	assert.True(t, sealed, "a node not yet checked is closed")
	assert.True(t, unconfirmed, "a node not yet checked is closed with the retryable refusal")
	l := &closingLeader{}
	l.known.Store(true)

	n.startFeatureGate(l, kv)
	n.featureWG.Wait()
	var gap *release.GapError
	assertQuarantined(t, n, l, &gap)
}

// TestNode_DataPlaneClosedUntilReleaseAdmission (Codex round 25 P1, SPEC
// rolling upgrades clause (3)): a clustered node serves nothing -- neither
// its embedded caller client nor any listener -- until the restart release
// check admits it. While the check waits for a shard-KV leader both probes
// report the node sealed and unconfirmed (the retryable refusal) and a
// caller's Get is refused; once the check admits the node both open.
func TestNode_DataPlaneClosedUntilReleaseAdmission(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	kv := &releaseHistoryKV{keys: map[string]bool{featuregate.ReleasePrefix + "1/0.60.0-alpha": true}}
	n := gatedNode(t, kv, embedded.WithLeaseService(noLeases{}))
	require.Nil(t, n.barrier.Load(), "the node must be seal-disabled")
	l := &closingLeader{}
	n.startFeatureGate(l, kv)
	t.Cleanup(func() {
		n.bgCancel()
		require.NoError(t, n.stopFeatureGate())
	})
	require.Eventually(t, func() bool { return l.asked.Load() > 0 }, 2*time.Second, 5*time.Millisecond)

	for name, probe := range map[string]quarantineProbe{
		"embedded": n.embeddedSealProbe(nil),
		"listener": n.listenerSealProbe(nil, nil),
	} {
		sealed, unconfirmed := probe.SealState()
		assert.True(t, sealed, "%s: a node the release check has not admitted must be closed", name)
		assert.True(t, unconfirmed, "%s: the pending check is a retryable refusal", name)
		assert.True(t, probe.IsSealed(), "%s", name)
	}
	require.True(t, n.embeddedSealProbe(nil).IsSealed(), "the caller client must refuse before admission")
	tr, err := embedded.New(&releaseHistoryKV{keys: map[string]bool{}}, struct{ service.AdminServicer }{},
		embedded.WithSealProbe(n.embeddedSealProbe(nil)))
	require.NoError(t, err)
	_, err = tr.Get(context.Background(), "k")
	require.Error(t, err, "a caller's Get before release admission must be refused")

	l.known.Store(true)
	n.featureWG.Wait()
	require.NoError(t, n.Refusal(), "a same-release restart is admitted")
	for name, probe := range map[string]quarantineProbe{
		"embedded": n.embeddedSealProbe(nil),
		"listener": n.listenerSealProbe(nil, nil),
	} {
		sealed, unconfirmed := probe.SealState()
		assert.False(t, sealed, "%s: an admitted node serves", name)
		assert.False(t, unconfirmed, "%s", name)
		assert.False(t, probe.IsSealed(), "%s", name)
	}
	assert.Zero(t, l.closed.Load(), "an admitted node keeps its Raft host")
}

// quarantineSealDisabled runs the restart-release-gap check on a node with
// no barrier (seal disabled) and returns it quarantined.
func quarantineSealDisabled(t *testing.T) *Node {
	t.Helper()
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	kv := &releaseHistoryKV{keys: map[string]bool{featuregate.ReleasePrefix + "1/0.58.0-alpha": true}}
	n := gatedNode(t, kv, embedded.WithLeaseService(noLeases{}))
	require.Nil(t, n.barrier.Load(), "the node must be seal-disabled")
	for _, probe := range []quarantineProbe{n.embeddedSealProbe(nil), n.listenerSealProbe(nil, nil)} {
		sealed, unconfirmed := probe.SealState()
		assert.True(t, sealed && unconfirmed, "a node not yet checked is closed with the retryable refusal")
	}
	l := &closingLeader{}
	l.known.Store(true)
	n.startFeatureGate(l, kv)
	n.featureWG.Wait()
	var gap *release.GapError
	require.ErrorAs(t, n.Refusal(), &gap)
	t.Cleanup(func() {
		n.bgCancel()
		require.NoError(t, n.stopFeatureGate())
		require.NoError(t, n.stopMemberRecord())
	})
	return n
}

// F3 (#1628): a seal-disabled node's embedded client consults Node.Refusal,
// so a quarantined node refuses the caller's embedded calls.
func TestNode_QuarantineRefusesSealDisabledEmbeddedClient(t *testing.T) {
	n := quarantineSealDisabled(t)
	probe := n.embeddedSealProbe(nil)
	assert.True(t, probe.IsSealed(), "the embedded client must be refused")
	tr, err := embedded.New(&releaseHistoryKV{keys: map[string]bool{}}, struct{ service.AdminServicer }{},
		embedded.WithSealProbe(probe))
	require.NoError(t, err)
	_, err = tr.Get(context.Background(), "k")
	require.Error(t, err, "a quarantined node's embedded Get must be refused")
}

// TestNode_QuarantineEndsOpenStreams: no watch opens through the node's
// embedded client before the release check admits the node; one that got
// past that gate before the check quarantines the node ends with
// the release refusal as its terminal cause and then closes, so nothing
// written afterwards reaches it, and a watch opened afterwards is refused.
// The feature gate runs only on a clustered node (standalone has no release
// check), so there is no standalone variant.
func TestNode_QuarantineEndsOpenStreams(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	kv := &releaseHistoryKV{keys: map[string]bool{featuregate.ReleasePrefix + "1/0.58.0-alpha": true}}
	n := gatedNode(t, kv, embedded.WithLeaseService(noLeases{}))
	n.clusterSeal = clusterseal.NewDeferred()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	tr, err := embedded.New(&releaseHistoryKV{keys: map[string]bool{}}, struct{ service.AdminServicer }{},
		embedded.WithWatchService(service.NewWatchService(hub)),
		embedded.WithSealStreams(n.clusterSeal.Streams()),
		embedded.WithSealProbe(n.embeddedSealProbe(nil)))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = tr.Watch(ctx, "k", transport.WatchOptions{})
	require.Error(t, err, "no watch opens before the release check admits the node")
	// The pending gate already keeps every stream from opening before the
	// check; open it here to prove the quarantine still ends a stream that
	// got past it (defence in depth).
	n.releasePending.Store(false)
	ch, err := tr.Watch(ctx, "k", transport.WatchOptions{})
	require.NoError(t, err)
	put := func(rev int64) {
		hub.NotifyPut([]byte("k"), &qkv.KeyValue{Key: []byte("k"), Value: []byte("v"), CreateRevision: rev, ModRevision: rev}, nil)
	}
	put(1)
	select {
	case resp, ok := <-ch:
		require.True(t, ok, "the watch closed before its first event")
		require.False(t, resp.Canceled)
	case <-ctx.Done():
		t.Fatal("the watch delivered nothing before the quarantine")
	}

	l := &closingLeader{}
	l.known.Store(true)
	n.startFeatureGate(l, kv)
	n.featureWG.Wait()
	t.Cleanup(func() {
		n.bgCancel()
		require.NoError(t, n.stopFeatureGate())
		require.NoError(t, n.stopMemberRecord())
	})
	refusal := n.Refusal()
	var gap *release.GapError
	require.ErrorAs(t, refusal, &gap)
	put(2)

	var terminal *transport.WatchResponse
	for done := false; !done; {
		select {
		case resp, ok := <-ch:
			if !ok {
				done = true
				break
			}
			for _, ev := range resp.Events {
				require.NotEqual(t, int64(2), ev.Kv.ModRevision, "a write after the quarantine reached the watch")
			}
			if resp.Canceled {
				r := resp
				terminal = &r
			}
		case <-ctx.Done():
			t.Fatal("the watch was still open after the quarantine")
		}
	}
	require.NotNil(t, terminal, "the watch closed with no terminal frame")
	assert.Equal(t, refusal.Error(), terminal.CancelReason, "the watch must end with the release refusal")
	assert.Zero(t, n.clusterSeal.Streams().Len(), "the quarantine must end every subscription")

	_, err = tr.Watch(ctx, "k", transport.WatchOptions{})
	require.Error(t, err, "a watch opened after the quarantine must be refused")
}

// F3 (#1628): the probe the node hands its network listeners (REST, gRPC,
// QUIC, unix, MCP) reports sealed once the node is quarantined, seal
// enabled or not.
func TestNode_QuarantineRefusesOnEveryListener(t *testing.T) {
	n := quarantineSealDisabled(t)
	probe := n.listenerSealProbe(nil, nil)
	assert.True(t, probe.IsSealed(), "every listener must refuse a quarantined node's calls")
	sealed, unconfirmed := probe.SealState()
	assert.True(t, sealed)
	assert.False(t, unconfirmed)
}

func TestNode_UnsupportedFeatureQuarantinesTheNode(t *testing.T) {
	kv := &activationKV{keys: []string{featuregate.ActivationPrefix + "future-opcode"}}
	n := gatedNode(t, kv)
	l := &closingLeader{}
	l.known.Store(true)

	n.startFeatureGate(l, kv)
	n.featureWG.Wait()
	var unsupported *featuregate.UnsupportedFeatureError
	assertQuarantined(t, n, l, &unsupported)
}

// releaseHistoryKV is a store holding the release history whose state
// machine has no leases (the embedded transport is built without one).
type releaseHistoryKV struct {
	service.KVServicer
	mu      sync.Mutex
	keys    map[string]bool
	records map[string][]byte
}

func (k *releaseHistoryKV) Scan(_ context.Context, prefix string) (map[string][]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := make(map[string][]byte)
	for key, v := range k.records {
		if strings.HasPrefix(key, prefix) {
			out[key] = v
		}
	}
	return out, nil
}

func (k *releaseHistoryKV) list(prefix string) []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	var out []string
	for key := range k.keys {
		if strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
	}
	return out
}

func (k *releaseHistoryKV) ListAll(_ context.Context, prefix string) ([]string, error) {
	return k.list(prefix), nil
}

func (k *releaseHistoryKV) ListStale(_ context.Context, prefix string) ([]string, error) {
	return k.list(prefix), nil
}

func (k *releaseHistoryKV) PutIfAbsent(_ context.Context, key string, _ []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.keys[key] {
		return false, nil
	}
	k.keys[key] = true
	return true, nil
}

func (k *releaseHistoryKV) Delete(_ context.Context, key string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.keys, key)
	return nil
}

func (k *releaseHistoryKV) has(key string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.keys[key]
}

// noLeases is the lease service of a state machine without leases (the
// memory and disk state machines): a grant is refused as unsupported.
type noLeases struct{ service.LeaseServicer }

func (noLeases) Grant(context.Context, int64) (*lease.Lease, error) {
	return nil, &service.CapabilityUnsupportedError{Message: "leases need the MVCC state machine"}
}

// An embedded node whose state machine has no leases cannot advertise, so
// Gate.Start never runs; the restart release check still does: a recorded
// release gap is a terminal refusal, and an adjacent restart records the
// running release.
func TestNode_StartFeatureGateWithoutLeasesEnforcesTheRelease(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	cases := []struct {
		name    string
		last    string
		refused bool
	}{
		{name: "restart across a gap", last: "0.58.0-alpha", refused: true},
		{name: "restart on the next release", last: "0.59.0-alpha"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			last := featuregate.ReleasePrefix + "1/" + tc.last
			kv := &releaseHistoryKV{keys: map[string]bool{last: true}}
			n := gatedNode(t, kv, embedded.WithLeaseService(noLeases{}))
			l := &leader{}
			l.known.Store(true)

			n.startFeatureGate(l, kv)
			n.featureWG.Wait()
			assert.Nil(t, n.featureAdv.Load(), "a node without leases has no advertisement")
			var gap *release.GapError
			if tc.refused {
				require.ErrorAs(t, n.featureGate.Refusal(), &gap, "the gap refusal must be kept for the node's health")
				assert.False(t, kv.has(featuregate.ReleasePrefix+"1/0.60.0-alpha"), "a refused binary records no release")
			} else {
				require.NoError(t, n.featureGate.Refusal())
				assert.True(t, kv.has(featuregate.ReleasePrefix+"1/0.60.0-alpha"), "the running release is recorded")
				assert.False(t, kv.has(last), "the previous release is replaced")
			}
			n.bgCancel()
			require.NoError(t, n.stopFeatureGate())
		})
	}
}

// A node without leases admits a same-release joiner from its unleased record.
func TestNode_StartFeatureGateWithoutLeasesAdmitsASameReleaseCandidate(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	joiner, err := json.Marshal(cluster.Member{
		NodeID: 4, Address: "n4:7000", Features: featuregate.SupportedNames(), ReleaseVersion: "0.60.0-alpha",
	})
	require.NoError(t, err)
	kv := &releaseHistoryKV{
		keys:    map[string]bool{featuregate.ReleasePrefix + "1/0.59.0-alpha": true},
		records: map[string][]byte{featuregate.AdvertisementPrefix + "4": joiner},
	}
	n := gatedNode(t, kv, embedded.WithLeaseService(noLeases{}))
	l := &leader{}
	l.known.Store(true)

	n.startFeatureGate(l, kv)
	n.featureWG.Wait()
	require.NoError(t, n.featureGate.Refusal())
	binding, err := n.featureGate.AdmitReplicaAt(context.Background(), 1, "n4:7000")
	require.NoError(t, err)
	assert.Equal(t, []string{"0.60.0-alpha"}, binding.CandidateReleases)
	var unannounced *featuregate.UnannouncedCandidateError
	_, err = n.featureGate.AdmitReplicaAt(context.Background(), 1, "n9:7000")
	require.ErrorAs(t, err, &unannounced, "a candidate with no record must be refused")

	n.bgCancel()
	require.NoError(t, n.stopFeatureGate())
}

// Each start attempt reads under a deadline: a ReadIndex the leader drops is
// never answered, and an attempt without one would wait for it forever
// instead of retrying.
func TestNode_StartFeatureGateBoundsEachAttempt(t *testing.T) {
	kv := &activationKV{keys: []string{featuregate.ActivationPrefix + "future-opcode"}}
	n := gatedNode(t, kv)
	l := &leader{}
	l.known.Store(true)

	n.startFeatureGate(l, kv)
	n.featureWG.Wait()
	assert.Zero(t, kv.unbounded.Load(), "a start attempt read without a deadline")
	n.bgCancel()
	require.NoError(t, n.stopFeatureGate())
}

// While the system shard has no leader the start keeps waiting, and Close
// ends the wait.
func TestNode_StartFeatureGateWaitsForALeaderAndStopsOnClose(t *testing.T) {
	kv := &activationKV{}
	n := gatedNode(t, kv)
	l := &leader{}

	n.startFeatureGate(l, kv)
	require.Eventually(t, func() bool { return l.asked.Load() > 0 }, 2*time.Second, 5*time.Millisecond)
	n.bgCancel()
	require.NoError(t, n.stopFeatureGate())
	assert.Nil(t, n.featureAdv.Load())
}

// A node with no gate -- a host with no transport -- starts nothing.
func TestNode_StartFeatureGateWithoutAGate(t *testing.T) {
	n := &Node{}
	n.startFeatureGate(&leader{}, &activationKV{})
	require.NoError(t, n.stopFeatureGate())
}

// The feature client needs a started node: over an empty one it refuses
// with the typed client-creation error rather than connecting.
func TestNewConnectedEmbeddedClient_RefusesAnEmptyNode(t *testing.T) {
	var create *ClientCreateError
	if c, err := newConnectedEmbeddedClient(context.Background(), &lifecycle.Node{}, nil); c != nil || !errors.As(err, &create) {
		t.Fatalf("client over an empty node = %v, %v; want *ClientCreateError", c, err)
	}
}

// TestAwaitFounderAdmission holds only the boot of a founder alone in its
// members, until its release check ends or its caller gives up, and returns
// how the wait ended.
func TestAwaitFounderAdmission(t *testing.T) {
	alone := map[uint64]string{1: "127.0.0.1:1"}
	waits := func(members map[uint64]string, join bool) bool {
		done := make(chan struct{})
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			assert.NoError(t, (&Node{}).awaitFounderAdmission(context.Background(), members, join, done))
		}()
		defer func() { close(done); <-returned }()
		select {
		case <-returned:
			return false
		case <-time.After(200 * time.Millisecond):
			return true
		}
	}
	if !waits(alone, false) {
		t.Error("a founder alone in its members was handed out with its release check pending")
	}
	if waits(alone, true) {
		t.Error("a joining node waited for its release check")
	}
	if waits(map[uint64]string{1: "127.0.0.1:1", 2: "127.0.0.1:2"}, false) {
		t.Error("a founder with peers still to start waited for its release check")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	err := (&Node{}).awaitFounderAdmission(ctx, alone, false, make(chan struct{}))
	require.ErrorIs(t, err, context.Canceled, "a cancelled wait must not hand the founder out")
	if waited := time.Since(start); waited >= founderAdmissionBudget {
		t.Errorf("the wait outlived its cancelled caller by %v", waited)
	}
}

// TestAwaitFounderAdmission_ReturnsTheRefusal returns the refusal of a release
// check that ended by refusing the founder.
func TestAwaitFounderAdmission_ReturnsTheRefusal(t *testing.T) {
	n := &Node{}
	refused := &featuregate.UnsupportedFeatureError{}
	n.refusal.Store(&nodeRefusal{err: refused})
	done := make(chan struct{})
	close(done)
	err := n.awaitFounderAdmission(context.Background(), map[uint64]string{1: "127.0.0.1:1"}, false, done)
	var unsupported *featuregate.UnsupportedFeatureError
	require.ErrorAs(t, err, &unsupported)
}

// TestAwaitFounderAdmission_EndsWithItsBudget refuses to hand the founder out
// once founderAdmissionBudget has passed, and no earlier, when its release
// check does not end.
func TestAwaitFounderAdmission_EndsWithItsBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := (&Node{}).awaitFounderAdmission(context.Background(), map[uint64]string{1: "127.0.0.1:1"}, false, make(chan struct{}))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		if waited := time.Since(start); waited != founderAdmissionBudget {
			t.Errorf("a founder whose release check does not end waited %v, want %v", waited, founderAdmissionBudget)
		}
	})
}

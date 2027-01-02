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

package featuregate

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/joinattest"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

// readBlocker names the reads of an admission, each with its number among the
// reads of that name, and holds those of hold until their context ends, as a
// store does that has lost its leader. Reads that run together start in any
// order, so a read is known by its name and not by its place.
type readBlocker struct {
	mu      sync.Mutex
	hold    []string
	names   []string
	started map[string]int
	blocked []string
	running int
}

// readID is the name of the nth read called name.
func readID(name string, nth int) string { return fmt.Sprintf("%s #%d", name, nth) }

func (b *readBlocker) read(ctx context.Context, name string) error {
	b.mu.Lock()
	b.started[name]++
	id := readID(name, b.started[name])
	b.names = append(b.names, id)
	held := slices.Contains(b.hold, id)
	if held {
		b.blocked = append(b.blocked, id)
	}
	b.running++
	b.mu.Unlock()
	if held {
		<-ctx.Done()
	}
	b.mu.Lock()
	b.running--
	b.mu.Unlock()
	return ctx.Err()
}

// arm forgets the reads made so far and holds those of hold.
func (b *readBlocker) arm(hold ...string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hold, b.names, b.started, b.blocked = hold, nil, map[string]int{}, nil
}

// state returns the reads made since arm, those of them that were held, and
// how many are still running.
func (b *readBlocker) state() (names, blocked []string, running int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.names), slices.Clone(b.blocked), b.running
}

// blockingKV is a midAdmissionKV whose reads pass a readBlocker.
type blockingKV struct {
	*midAdmissionKV
	b *readBlocker
}

func (k blockingKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	if err := k.b.read(ctx, prefix); err != nil {
		return nil, err
	}
	return k.midAdmissionKV.ListAll(ctx, prefix)
}

func (k blockingKV) ListStale(ctx context.Context, prefix string) ([]string, error) {
	if err := k.b.read(ctx, prefix); err != nil {
		return nil, err
	}
	return k.midAdmissionKV.ListStale(ctx, prefix)
}

func (k blockingKV) Get(ctx context.Context, key string) ([]byte, error) {
	if err := k.b.read(ctx, key); err != nil {
		return nil, err
	}
	return k.midAdmissionKV.Get(ctx, key)
}

// The names blockingAdverts gives the reads of the two advertisement stores.
const (
	firstAdverts  = "first advertisements"
	secondAdverts = "second advertisements"
)

// blockingAdverts is a leaseStore whose lists pass a readBlocker.
type blockingAdverts struct {
	*leaseStore
	name string
	b    *readBlocker
}

func (s blockingAdverts) ListMembers(ctx context.Context) ([]cluster.Member, error) {
	if err := s.b.read(ctx, s.name); err != nil {
		return nil, err
	}
	return s.leaseStore.ListMembers(ctx)
}

// blockingGate is a three-node 0.59 cluster with no decided feature and two
// advertisement stores, whose reads pass the returned readBlocker, and
// candidate n5, which advertises every feature.
func blockingGate(t *testing.T) (*Gate, *midAdmissionKV, *readBlocker) {
	t.Helper()
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	b := &readBlocker{}
	b.arm()
	mem := &midAdmissionKV{memKV: newMemKV()}
	first, second := newLeaseStore(), newLeaseStore()
	allOnRelease(t, mem, "0.59.0-alpha")
	g := newGate(t, threeNodes())
	require.NoError(t, g.StartAdmission(context.Background(), blockingKV{midAdmissionKV: mem, b: b},
		blockingAdverts{leaseStore: first, name: firstAdverts, b: b},
		blockingAdverts{leaseStore: second, name: secondAdverts, b: b}))
	second.advertiseRelease(t, 5, "n5:7000", "0.59.0-alpha")
	return g, mem, b
}

// blockingCluster is a blockingGate that holds the reads of hold. VectorEngine
// is decided activated and RangeDelete's decision is open, both with no
// activation record; TenantUndo is decided during the ledger check, so the
// ledger is checked twice. The candidate was told of what binds it.
func blockingCluster(t *testing.T, hold ...string) (*Gate, *readBlocker) {
	t.Helper()
	g, mem, b := blockingGate(t)
	writeDecision(t, mem, DecisionRecord{Feature: VectorEngine, State: DecisionActivated, ReplicaID: 1})
	writeDecision(t, mem, DecisionRecord{Feature: RangeDelete, State: DecisionOpen, ReplicaID: 1})
	markTold(t, mem, 5, VectorEngine, TenantUndo)
	mem.arm(ToldPrefix, func() { decideTenantUndo(t, mem.memKV, DecisionActivated) })
	b.arm(hold...)
	return g, b
}

// blockingAdmission admits n5 to a blockingCluster that holds the reads of
// hold. It returns the names of the admission's reads, how long it took and
// its error.
func blockingAdmission(t *testing.T, ctx context.Context, shard uint64, hold ...string) (names []string, took time.Duration, err error) {
	t.Helper()
	g, b := blockingCluster(t, hold...)
	start := time.Now()
	binding, err := g.AdmitReplicaAt(ctx, shard, "n5:7000")
	took = time.Since(start)
	if err != nil {
		assert.Zero(t, binding, "a refusal carries no binding")
	}
	names, blocked, running := b.state()
	assert.ElementsMatch(t, hold, blocked, "the admission reached the reads to hold")
	assert.Zero(t, running, "the admission left a read behind")
	return names, took, err
}

// TestAdmitReplicaAt_EveryReadEndsWithTheCallersContext: whichever read of
// the admission blocks, the admission is refused when the add's context ends
// and not admitReadTimeout after the read began.
func TestAdmitReplicaAt_EveryReadEndsWithTheCallersContext(t *testing.T) {
	const deadline = admitReadTimeout / 4
	for _, shard := range []uint64{systemShard, dedicatedShard} {
		synctest.Test(t, func(t *testing.T) {
			all, _, err := blockingAdmission(t, context.Background(), shard)
			require.NoError(t, err)
			assert.Contains(t, all, readID(ToldPrefix, 2), "shard %d: the late ledger check", shard)
			assert.NotContains(t, all, readID(ToldPrefix, 3), "shard %d", shard)
			for _, read := range all {
				ctx, cancel := context.WithTimeout(context.Background(), deadline)
				names, took, err := blockingAdmission(t, ctx, shard, read)
				cancel()
				assert.ErrorIs(t, err, context.DeadlineExceeded, "shard %d, %s", shard, read)
				assert.Equal(t, deadline, took, "shard %d, %s", shard, read)
				// A failed local list of the releases is tried again
				// linearizably, on the context that has ended.
				assert.Subset(t, append(all[:len(all):len(all)], readID(ReleasePrefix, 2)), names, "shard %d, %s", shard, read)
			}
		})
	}
}

// TestAdmitReplicaAt_ReadsThatRunTogetherEndWithTheCallersContext: the add's
// context ends while every read of one round blocks. The admission returns at
// once with the context's error, admits nothing and leaves no read running.
func TestAdmitReplicaAt_ReadsThatRunTogetherEndWithTheCallersContext(t *testing.T) {
	for name, round := range map[string][]string{
		"release check and activations": {readID(firstAdverts, 1), readID(secondAdverts, 1), readID(ActivationPrefix, 1)},
		"open decisions":                {readID(decisionKey(VectorEngine), 1), readID(decisionKey(RangeDelete), 1)},
		"ledger check": {readID(firstAdverts, 2), readID(secondAdverts, 2),
			readID(RecordedPrefix, 1), readID(ToldPrefix, 1)},
		"late open decisions": {readID(decisionKey(TenantUndo), 1), readID(decisionKey(RangeDelete), 2)},
		"late ledger check": {readID(firstAdverts, 3), readID(secondAdverts, 3),
			readID(RecordedPrefix, 2), readID(ToldPrefix, 2)},
	} {
		for _, shard := range []uint64{systemShard, dedicatedShard} {
			t.Run(fmt.Sprintf("%s/shard %d", name, shard), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					g, b := blockingCluster(t, round...)
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					type verdict struct {
						binding ConfigBinding
						err     error
					}
					done := make(chan verdict, 1)
					go func() {
						binding, err := g.AdmitReplicaAt(ctx, shard, "n5:7000")
						done <- verdict{binding, err}
					}()
					synctest.Wait()
					before, blocked, _ := b.state()
					require.ElementsMatch(t, round, blocked, "the reads of the round run together")

					cancel()
					synctest.Wait()
					select {
					case got := <-done:
						assert.ErrorIs(t, got.err, context.Canceled)
						assert.Zero(t, got.binding, "a refusal carries no binding")
					default:
						t.Error("the admission outlasts the context of its add")
					}
					after, _, running := b.state()
					assert.Zero(t, running, "a read outlasts the admission")
					assert.Equal(t, before, after, "a read began after the context had ended")
				})
			})
		}
	}
}

// TestAdmitReplicaAt_TheReadOfTheCandidatesFeaturesEndsWithTheCallersContext:
// with no feature decided the ledger check reads nothing, and the read of the
// candidate's features that is then made on its own ends with the add too.
func TestAdmitReplicaAt_TheReadOfTheCandidatesFeaturesEndsWithTheCallersContext(t *testing.T) {
	const deadline = admitReadTimeout / 4
	for _, shard := range []uint64{systemShard, dedicatedShard} {
		synctest.Test(t, func(t *testing.T) {
			g, _, b := blockingGate(t)
			held := readID(secondAdverts, 2)
			b.arm(held)
			ctx, cancel := context.WithTimeout(context.Background(), deadline)
			defer cancel()
			start := time.Now()
			binding, err := g.AdmitReplicaAt(ctx, shard, "n5:7000")
			assert.ErrorIs(t, err, context.DeadlineExceeded, "shard %d", shard)
			assert.Zero(t, binding, "shard %d", shard)
			assert.Equal(t, deadline, time.Since(start), "shard %d", shard)
			names, blocked, running := b.state()
			assert.Equal(t, []string{held}, blocked, "shard %d", shard)
			assert.NotContains(t, names, readID(ToldPrefix, 1), "shard %d", shard)
			assert.Zero(t, running, "shard %d", shard)
		})
	}
}

// TestAdmitReplicaAt_AReadStillEndsAfterItsOwnTimeout: a caller with no
// deadline waits admitReadTimeout for a blocked read and no longer.
func TestAdmitReplicaAt_AReadStillEndsAfterItsOwnTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all, _, err := blockingAdmission(t, context.Background(), dedicatedShard)
		require.NoError(t, err)
		for _, read := range all {
			_, took, err := blockingAdmission(t, context.Background(), dedicatedShard, read)
			assert.ErrorIs(t, err, context.DeadlineExceeded, read)
			assert.Equal(t, admitReadTimeout, took, read)
		}
	})
}

// TestAdmitReplicaAt_AnEndedContextNeverAdmits: an admission whose context
// has ended is refused even when every read succeeded, and for the node
// itself, which needs none.
func TestAdmitReplicaAt_AnEndedContextNeverAdmits(t *testing.T) {
	g, _ := countedCluster(t, supported[:1])
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, shard := range []uint64{systemShard, dedicatedShard} {
		for _, addr := range []string{"n5:7000", "n1:7000"} {
			_, err := g.AdmitReplicaAt(context.Background(), shard, addr)
			require.NoError(t, err, "shard %d, %s", shard, addr)
			binding, err := g.AdmitReplicaAt(ctx, shard, addr)
			assert.ErrorIs(t, err, context.Canceled, "shard %d, %s", shard, addr)
			assert.Zero(t, binding, "shard %d, %s", shard, addr)
		}
	}
}

// blockingVerifier answers no join before its context ends.
type blockingVerifier struct{}

func (blockingVerifier) VerifyJoin(ctx context.Context, _ joinattest.Candidate) (*joinattest.Evidence, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestAdmitReplicaAt_AttestationEndsWithTheCallersContext: the attestation is
// refused when the add's context ends, before its verifier's own timeout.
func TestAdmitReplicaAt_AttestationEndsWithTheCallersContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const deadline = joinattest.DefaultTimeout / 4
		g, _, _ := startAdmissionGate(t)
		attest, err := joinattest.New(blockingVerifier{}, time.Minute)
		require.NoError(t, err)
		g.attest = attest
		ctx, cancel := context.WithTimeout(context.Background(), deadline)
		defer cancel()
		start := time.Now()
		_, err = g.AdmitReplicaAt(ctx, dedicatedShard, "n3:7000")
		assert.ErrorIs(t, err, joinattest.ErrRefused)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, deadline, time.Since(start))
	})
}

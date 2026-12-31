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

// readBlocker numbers the reads of an admission and holds read number hold
// until its context ends, as a store does that has lost its leader.
type readBlocker struct {
	mu    sync.Mutex
	hold  int
	names []string
}

func (b *readBlocker) read(ctx context.Context, name string) error {
	b.mu.Lock()
	b.names = append(b.names, name)
	held := len(b.names) == b.hold
	b.mu.Unlock()
	if held {
		<-ctx.Done()
	}
	return ctx.Err()
}

// arm forgets the reads made so far and holds read number hold.
func (b *readBlocker) arm(hold int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hold, b.names = hold, nil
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

// advertisementRead is the name blockingAdverts gives its read.
const advertisementRead = "advertisements"

// blockingAdverts is a leaseStore whose lists pass a readBlocker.
type blockingAdverts struct {
	*leaseStore
	b *readBlocker
}

func (s blockingAdverts) ListMembers(ctx context.Context) ([]cluster.Member, error) {
	if err := s.b.read(ctx, advertisementRead); err != nil {
		return nil, err
	}
	return s.leaseStore.ListMembers(ctx)
}

// blockingAdmission admits n5 with read number hold held, on a cluster with
// VectorEngine activated that decides TenantUndo during the ledger check, so
// the ledger is checked twice. It returns the admission's error, the names of
// its reads and how long it took.
func blockingAdmission(t *testing.T, ctx context.Context, shard uint64, hold int) (names []string, took time.Duration, err error) {
	t.Helper()
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	b := &readBlocker{}
	mem := &midAdmissionKV{memKV: newMemKV()}
	kv, store := blockingKV{midAdmissionKV: mem, b: b}, newLeaseStore()
	allOnRelease(t, mem, "0.59.0-alpha")
	g := newGate(t, threeNodes())
	require.NoError(t, g.StartAdmission(context.Background(), kv, blockingAdverts{leaseStore: store, b: b}))
	store.advertiseRelease(t, 5, "n5:7000", "0.59.0-alpha")
	writeDecision(t, mem, DecisionRecord{Feature: VectorEngine, State: DecisionActivated, ReplicaID: 1})
	markTold(t, mem, 5, VectorEngine, TenantUndo)
	mem.arm(ToldPrefix, func() { decideTenantUndo(t, mem.memKV, DecisionActivated) })
	b.arm(hold)
	start := time.Now()
	binding, err := g.AdmitReplicaAt(ctx, shard, "n5:7000")
	if err != nil {
		assert.Zero(t, binding, "a refusal carries no binding")
	}
	return b.names, time.Since(start), err
}

// TestAdmitReplicaAt_EveryReadEndsWithTheCallersContext: whichever read of
// the admission blocks, the admission is refused when the add's context ends
// and not admitReadTimeout after the read began.
func TestAdmitReplicaAt_EveryReadEndsWithTheCallersContext(t *testing.T) {
	const deadline = admitReadTimeout / 4
	for _, shard := range []uint64{systemShard, dedicatedShard} {
		synctest.Test(t, func(t *testing.T) {
			all, _, err := blockingAdmission(t, context.Background(), shard, 0)
			require.NoError(t, err)
			ledgerChecks := 0
			for i, name := range all {
				if name == ToldPrefix {
					ledgerChecks++
				}
				ctx, cancel := context.WithTimeout(context.Background(), deadline)
				names, took, err := blockingAdmission(t, ctx, shard, i+1)
				cancel()
				assert.ErrorIs(t, err, context.DeadlineExceeded, "shard %d, read %d (%s)", shard, i+1, name)
				assert.Equal(t, deadline, took, "shard %d, read %d (%s)", shard, i+1, name)
				assert.Equal(t, all[:i+1], names[:i+1], "shard %d, read %d", shard, i+1)
			}
			assert.Equal(t, 2, ledgerChecks, "shard %d: the first ledger check and the late one", shard)
		})
	}
}

// TestAdmitReplicaAt_AReadStillEndsAfterItsOwnTimeout: a caller with no
// deadline waits admitReadTimeout for a blocked read and no longer.
func TestAdmitReplicaAt_AReadStillEndsAfterItsOwnTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, took, err := blockingAdmission(t, context.Background(), dedicatedShard, 1)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, admitReadTimeout, took)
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

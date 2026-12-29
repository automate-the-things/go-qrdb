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

//go:build !integration

package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// The second source of the cluster tests, which holds the same target as
// holdSource does and has a keeper of its own.
const (
	secondHoldSource = "fraud"
	secondHoldReason = sdk.HoldReason("investigation")
	secondHoldKeeper = "fraud-keeper"
)

var secondHoldID = sdk.HoldID{Kind: holdKind, Target: holdID.Target, Source: secondHoldSource}

// errNotSecondKeeper is the refusal of the second source's rule.
var errNotSecondKeeper = errors.New("not the fraud keeper")

// bootHoldCluster starts three members whose embedder registers one kind and
// two sources, and returns them with the hold service of each.
func bootHoldCluster(t *testing.T) ([]*Node, []*sdk.HoldService) {
	t.Helper()
	registry := sdk.NewHoldRegistry()
	registerHolds(t, registry)
	require.NoError(t, registry.RegisterSource(secondHoldSource, func(_ context.Context, id *sdk.Identity) error {
		if id.Subject != secondHoldKeeper {
			return errNotSecondKeeper
		}
		return nil
	}, secondHoldReason))

	ca, replicas := newFormationReplicas(t, 3)
	nodes, err := bootFormationClusterObserved(t, ca, replicas, func(self uint64) string {
		return peerIdentitySpecs(t, self, replicas)
	}, nil, nil, []NodeOption{WithHoldRegistry(registry)})
	require.NoError(t, err)
	awaitAgreedLeader(t, nodes)

	services := make([]*sdk.HoldService, len(nodes))
	for i, n := range nodes {
		services[i] = n.HoldService()
		require.NotNil(t, services[i], "member %d has no hold service", i+1)
	}
	return nodes, services
}

// holdTestContext bounds every wait of one test.
func holdTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), clusterFormationBudget)
	t.Cleanup(cancel)
	return ctx
}

// requireHoldChanged makes one change to a hold and requires that it changed
// something. A call that met an election is made again, as Place and Lift say
// is safe; the first may have been committed, so the repeated one need not
// report a change.
func requireHoldChanged(t *testing.T, ctx context.Context, change func() (bool, error)) {
	t.Helper()
	retried := false
	pollUntilNoErr(t, ctx, func() error {
		changed, err := change()
		if service.LeadershipTransient(err) {
			retried = true
			return err
		}
		require.NoError(t, err)
		require.True(t, changed || retried, "the call changed nothing")
		return nil
	})
}

func requirePlaced(t *testing.T, ctx context.Context, svc *sdk.HoldService, caller string, id sdk.HoldID, reason sdk.HoldReason) {
	t.Helper()
	requireHoldChanged(t, ctx, func() (bool, error) {
		return svc.Place(asHoldCaller(ctx, caller), id, reason, "")
	})
}

func requireLifted(t *testing.T, ctx context.Context, svc *sdk.HoldService, caller string, id sdk.HoldID) {
	t.Helper()
	requireHoldChanged(t, ctx, func() (bool, error) {
		return svc.Lift(asHoldCaller(ctx, caller), id)
	})
}

// requireHeldOnEveryMember waits until each member answers that exactly
// sources hold the target; with none, that it is active.
func requireHeldOnEveryMember(t *testing.T, ctx context.Context, services []*sdk.HoldService, sources ...string) {
	t.Helper()
	for i, svc := range services {
		pollUntilNoErr(t, ctx, func() error {
			held, got, err := svc.IsHeld(ctx, holdKind, holdID.Target)
			if err != nil {
				return fmt.Errorf("member %d: %w", i+1, err)
			}
			if held != (len(sources) > 0) || !slices.Equal(sources, got) {
				return fmt.Errorf("member %d answers held=%t by %v, want by %v", i+1, held, got, sources)
			}
			return nil
		})
	}
}

// nextHoldEvent returns the listener's next event, within ctx.
func nextHoldEvent(t *testing.T, ctx context.Context, l *sdk.HoldListener) sdk.HoldEvent {
	t.Helper()
	ev, err := l.Next(ctx)
	require.NoError(t, err)
	return ev
}

// A hold placed on one member is answered on each, and lifted on another each
// answers active. Every member is asked before each change, so an answer it
// had cached must give way to the change made elsewhere.
func TestClusteredNode_HoldsAnsweredOnEveryMember(t *testing.T) {
	_, services := bootHoldCluster(t)
	ctx := holdTestContext(t)
	requireHeldOnEveryMember(t, ctx, services)

	requirePlaced(t, ctx, services[0], holdKeeper, holdID, holdReason)
	requireHeldOnEveryMember(t, ctx, services, holdSource)
	want, err := services[0].ByTarget(ctx, holdKind, holdID.Target)
	require.NoError(t, err)
	require.Len(t, want, 1)
	assert.Equal(t, holdKeeper, want[0].RequestedBy)
	assert.Equal(t, holdReason, want[0].Reason)
	for i, svc := range services {
		byTarget, err := svc.ByTarget(ctx, holdKind, holdID.Target)
		require.NoError(t, err)
		assert.Equal(t, want, byTarget, "member %d", i+1)
		bySource, err := svc.BySource(ctx, holdSource)
		require.NoError(t, err)
		assert.Equal(t, want, bySource, "member %d", i+1)
	}

	requireLifted(t, ctx, services[1], holdKeeper, holdID)
	requireHeldOnEveryMember(t, ctx, services)
	for i, svc := range services {
		byTarget, err := svc.ByTarget(ctx, holdKind, holdID.Target)
		require.NoError(t, err)
		assert.Empty(t, byTarget, "member %d", i+1)
	}
}

// A member whose two peers have stopped still answers which sources hold a
// target. It is asked about the target only after they stopped, so the answer
// is read from its own copy and not from its cache.
func TestClusteredNode_HoldsAnsweredWithoutQuorum(t *testing.T) {
	nodes, services := bootHoldCluster(t)
	ctx := holdTestContext(t)
	survivor := services[2]
	listener := survivor.Listen()

	requirePlaced(t, ctx, services[0], holdKeeper, holdID, holdReason)
	requirePlaced(t, ctx, services[1], secondHoldKeeper, secondHoldID, secondHoldReason)
	// The events say that the survivor applied both holds; asking it would
	// fill its cache.
	require.Equal(t, sdk.HoldEvent{Change: sdk.HoldPlaced, ID: holdID}, nextHoldEvent(t, ctx, listener))
	require.Equal(t, sdk.HoldEvent{Change: sdk.HoldPlaced, ID: secondHoldID}, nextHoldEvent(t, ctx, listener))

	for i, n := range nodes[:2] {
		// The second to close may find the shard without a leader, and its
		// deregistration refused: that is the loss this test makes.
		if err := n.Close(); err != nil && (i == 0 || !service.LeadershipTransient(err)) {
			t.Fatalf("close member %d: %v", i+1, err)
		}
	}
	const absent = "holds-cluster-test/absent"
	var notFound interface{ KeyNotFound() string }
	awaitQuorumLoss(t, func(ctx context.Context) bool {
		_, err := nodes[2].KVService().Get(ctx, absent)
		return err == nil || errors.As(err, &notFound)
	})

	askCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	held, sources, err := survivor.IsHeld(askCtx, holdKind, holdID.Target)
	require.NoError(t, err)
	assert.True(t, held)
	assert.Equal(t, []string{holdSource, secondHoldSource}, sources)
	records, err := survivor.ByTarget(askCtx, holdKind, holdID.Target)
	require.NoError(t, err)
	require.Len(t, records, 2)
	assert.Equal(t, holdID, records[0].ID)
	assert.Equal(t, secondHoldID, records[1].ID)
	held, sources, err = survivor.IsHeld(askCtx, holdKind, "inv/8")
	require.NoError(t, err)
	assert.False(t, held)
	assert.Empty(t, sources)

	// It cannot change a hold, and says so.
	liftCtx, cancelLift := context.WithTimeout(asHoldCaller(context.Background(), holdKeeper), 2*time.Second)
	defer cancelLift()
	_, err = survivor.Lift(liftCtx, holdID)
	var storeErr *sdk.HoldStoreError
	require.ErrorAs(t, err, &storeErr)
	held, sources, err = survivor.IsHeld(askCtx, holdKind, holdID.Target)
	require.NoError(t, err)
	assert.True(t, held)
	assert.Equal(t, []string{holdSource, secondHoldSource}, sources)
}

// Every member raises one event for a placing and one for a lifting, whichever
// member took the call, and none for a call that changed nothing.
func TestClusteredNode_HoldsEventOnEveryMember(t *testing.T) {
	_, services := bootHoldCluster(t)
	ctx := holdTestContext(t)
	listeners := make([]*sdk.HoldListener, len(services))
	for i, svc := range services {
		listeners[i] = svc.Listen()
	}
	keeper := asHoldCaller(ctx, holdKeeper)
	requireUnchanged := func(change func() (bool, error)) {
		t.Helper()
		pollUntilNoErr(t, ctx, func() error {
			changed, err := change()
			if service.LeadershipTransient(err) {
				return err
			}
			require.NoError(t, err)
			require.False(t, changed)
			return nil
		})
	}

	requirePlaced(t, ctx, services[0], holdKeeper, holdID, holdReason)
	requireUnchanged(func() (bool, error) { return services[1].Place(keeper, holdID, holdReason, "") })
	requireLifted(t, ctx, services[1], holdKeeper, holdID)
	requireUnchanged(func() (bool, error) { return services[2].Lift(keeper, holdID) })
	// A last change, whose event ends what each listener is handed.
	last := sdk.HoldID{Kind: holdKind, Target: "inv/8", Source: holdSource}
	requirePlaced(t, ctx, services[2], holdKeeper, last, holdReason)

	want := []sdk.HoldEvent{
		{Change: sdk.HoldPlaced, ID: holdID},
		{Change: sdk.HoldLifted, ID: holdID},
		{Change: sdk.HoldPlaced, ID: last},
	}
	for i, l := range listeners {
		var got []sdk.HoldEvent
		for range want {
			got = append(got, nextHoldEvent(t, ctx, l))
		}
		assert.Equal(t, want, got, "member %d", i+1)
	}
}

// The acceptance of SPEC row holds: on three members two sources hold one
// target, lifting one leaves it held, a source cannot lift the other's, and a
// hold placed on one member is answered on every member.
func TestClusteredNode_HoldsAcceptance(t *testing.T) {
	_, services := bootHoldCluster(t)
	ctx := holdTestContext(t)

	requirePlaced(t, ctx, services[0], holdKeeper, holdID, holdReason)
	requireHeldOnEveryMember(t, ctx, services, holdSource)
	requirePlaced(t, ctx, services[1], secondHoldKeeper, secondHoldID, secondHoldReason)
	requireHeldOnEveryMember(t, ctx, services, holdSource, secondHoldSource)

	// Neither source lifts the other's hold, on any member.
	for i, svc := range services {
		for _, other := range []struct {
			caller  string
			id      sdk.HoldID
			refusal error
		}{
			{holdKeeper, secondHoldID, errNotSecondKeeper},
			{secondHoldKeeper, holdID, errNotKeeper},
		} {
			lifted, err := svc.Lift(asHoldCaller(ctx, other.caller), other.id)
			var notSource *sdk.HoldNotSourceError
			require.ErrorAs(t, err, &notSource, "member %d: %s lifts %v", i+1, other.caller, other.id)
			require.ErrorIs(t, err, other.refusal)
			require.False(t, lifted)
		}
	}
	requireHeldOnEveryMember(t, ctx, services, holdSource, secondHoldSource)

	// Lifting one leaves the target held, until the other source lifts its own.
	requireLifted(t, ctx, services[2], holdKeeper, holdID)
	requireHeldOnEveryMember(t, ctx, services, secondHoldSource)
	requireLifted(t, ctx, services[0], secondHoldKeeper, secondHoldID)
	requireHeldOnEveryMember(t, ctx, services)
}

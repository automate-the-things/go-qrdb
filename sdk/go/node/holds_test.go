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
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

const (
	holdKind   = "invoice"
	holdSource = "billing"
	holdReason = sdk.HoldReason("dispute")
	holdKeeper = "billing-keeper"
)

// holdID is the hold every test here places.
var holdID = sdk.HoldID{Kind: holdKind, Target: "inv/7", Source: holdSource}

// errNotKeeper is the refusal of the test source's rule.
var errNotKeeper = errors.New("not the billing keeper")

// registerHolds registers one kind and one source that only holdKeeper may act
// as, as an embedder does.
func registerHolds(t *testing.T, r *sdk.HoldRegistry) {
	t.Helper()
	require.NoError(t, r.RegisterKind(holdKind))
	require.NoError(t, r.RegisterSource(holdSource, func(_ context.Context, id *sdk.Identity) error {
		if id.Subject != holdKeeper {
			return errNotKeeper
		}
		return nil
	}, holdReason))
}

// asHoldCaller returns a context whose caller is subject.
func asHoldCaller(ctx context.Context, subject string) context.Context {
	return sdk.WithIdentity(ctx, &sdk.Identity{Subject: subject, TenantID: "acme"})
}

// holdStandaloneConfig is a durable standalone node with no listener. The
// "none" strategy gives a sealed boot that unseals itself.
func holdStandaloneConfig(t *testing.T, sealed bool) *qrdbconfig.Config {
	t.Helper()
	cfg := newMemoryNodeCfg(t)
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false) // not an authorization test
	cfg.Storage.Backend = string(database.BackendPebble)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}}
	cfg.Seal.Enabled = sealed
	if sealed {
		cfg.Seal.Strategy = "none"
	}
	return cfg
}

// requireNextHoldEvent requires that l's next event is want.
func requireNextHoldEvent(t *testing.T, l *sdk.HoldListener, want sdk.HoldEvent) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	got, err := l.Next(ctx)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// requireHeldBy waits until svc answers that the test's target is held by
// exactly sources.
func requireHeldBy(t *testing.T, svc *sdk.HoldService, sources ...string) {
	t.Helper()
	require.Eventually(t, func() bool {
		held, got, err := svc.IsHeld(context.Background(), holdKind, holdID.Target)
		return err == nil && held == (len(sources) > 0) && slices.Equal(sources, got)
	}, 30*time.Second, 10*time.Millisecond, "held by %v", sources)
}

// TestWithHoldRegistry_RegistersKindsAndSources: on each of the four ways a
// node boots, the names an embedder registered reach the node's hold service,
// which places, answers, lists, raises the events and lifts.
func TestWithHoldRegistry_RegistersKindsAndSources(t *testing.T) {
	standalone := func(sealed bool) func(*testing.T, NodeOption) (*Node, error) {
		return func(t *testing.T, opt NodeOption) (*Node, error) {
			return NewStandaloneNode(context.Background(), holdStandaloneConfig(t, sealed), nil, opt)
		}
	}
	clustered := func(sealed bool) func(*testing.T, NodeOption) (*Node, error) {
		return func(t *testing.T, opt NodeOption) (*Node, error) {
			cfg := newRaftIsolationConfig(t)
			cfg.Auth.Enabled = qrdbconfig.BoolPtr(false) // not an authorization test
			cfg.Seal.Enabled = sealed
			return NewClusteredNode(context.Background(), cfg, raftMembers(), nil, WithNoSyncWrites(), opt)
		}
	}
	for name, boot := range map[string]func(*testing.T, NodeOption) (*Node, error){
		"standalone":               standalone(false),
		"standalone, seal enabled": standalone(true),
		"clustered":                clustered(false),
		"clustered, seal enabled":  clustered(true),
	} {
		t.Run(name, func(t *testing.T) {
			registry := sdk.NewHoldRegistry()
			registerHolds(t, registry)
			n, err := boot(t, WithHoldRegistry(registry))
			require.NoError(t, err)
			t.Cleanup(func() { _ = n.Close() })

			svc := n.HoldService()
			require.NotNil(t, svc)
			assert.Same(t, registry, svc.Registry())
			listener := svc.Listen()
			ctx := asHoldCaller(context.Background(), holdKeeper)

			// The source's rule decides who acts as it.
			_, err = svc.Place(asHoldCaller(context.Background(), "someone-else"), holdID, holdReason, "")
			var notSource *sdk.HoldNotSourceError
			require.ErrorAs(t, err, &notSource)
			require.ErrorIs(t, err, errNotKeeper)
			// A name nobody registered is refused.
			_, err = svc.Place(ctx, sdk.HoldID{Kind: "ledger", Target: "x", Source: holdSource}, holdReason, "")
			var unregistered *sdk.HoldUnregisteredError
			require.ErrorAs(t, err, &unregistered)
			requireHeldBy(t, svc)

			placed, err := svc.Place(ctx, holdID, holdReason, "case 12")
			require.NoError(t, err)
			require.True(t, placed)
			requireNextHoldEvent(t, listener, sdk.HoldEvent{Change: sdk.HoldPlaced, ID: holdID})
			requireHeldBy(t, svc, holdSource)

			byTarget, err := svc.ByTarget(ctx, holdKind, holdID.Target)
			require.NoError(t, err)
			require.Len(t, byTarget, 1)
			got := byTarget[0]
			assert.WithinDuration(t, time.Now(), got.PlacedAt, time.Minute)
			assert.Equal(t, sdk.HoldRecord{
				ID: holdID, Reason: holdReason, Reference: "case 12",
				RequestedBy: holdKeeper, RequestedByTenant: "acme", PlacedAt: got.PlacedAt,
			}, got)
			bySource, err := svc.BySource(ctx, holdSource)
			require.NoError(t, err)
			assert.Equal(t, byTarget, bySource)

			lifted, err := svc.Lift(ctx, holdID)
			require.NoError(t, err)
			require.True(t, lifted)
			requireNextHoldEvent(t, listener, sdk.HoldEvent{Change: sdk.HoldLifted, ID: holdID})
			requireHeldBy(t, svc)

			// Closing the node ends its listeners.
			require.NoError(t, n.Close())
			_, err = listener.Next(context.Background())
			var ended *sdk.HoldListenerEndedError
			require.ErrorAs(t, err, &ended)
		})
	}
}

// TestHoldService_WithoutRegistryIsTheNodesOwn: a node built without a registry,
// or with a nil one, has an empty one of its own, and a name registered there
// once the node runs is known to the next call.
func TestHoldService_WithoutRegistryIsTheNodesOwn(t *testing.T) {
	boot := func(opts ...NodeOption) *sdk.HoldService {
		cfg := newMemoryNodeCfg(t)
		cfg.Auth.Enabled = qrdbconfig.BoolPtr(false) // not an authorization test
		n, err := NewStandaloneNode(context.Background(), cfg, nil, opts...)
		require.NoError(t, err)
		t.Cleanup(func() { _ = n.Close() })
		require.NotNil(t, n.HoldService())
		return n.HoldService()
	}
	first, second := boot(), boot(WithHoldRegistry(nil))
	require.NotNil(t, first.Registry())
	require.NotNil(t, second.Registry())
	require.NotSame(t, first.Registry(), second.Registry())

	ctx := asHoldCaller(context.Background(), holdKeeper)
	var unregistered *sdk.HoldUnregisteredError
	_, err := first.Place(ctx, holdID, holdReason, "")
	require.ErrorAs(t, err, &unregistered)

	registerHolds(t, first.Registry())
	placed, err := first.Place(ctx, holdID, holdReason, "")
	require.NoError(t, err)
	assert.True(t, placed)
	_, err = second.Place(ctx, holdID, holdReason, "")
	require.ErrorAs(t, err, &unregistered, "the other node's registry stays empty")
}

// TestHoldService_NilWhileSealed: a sealed node has no hold service, and once
// it is unsealed the service knows the embedder's names and the holds placed
// before the restart.
func TestHoldService_NilWhileSealed(t *testing.T) {
	dataDir := t.TempDir()
	registry := sdk.NewHoldRegistry()
	registerHolds(t, registry)
	ctx := asHoldCaller(context.Background(), holdKeeper)

	first, err := NewStandaloneNode(context.Background(), sealedStandaloneConfig(t, dataDir), nil,
		WithSealPassphrase([]byte("hold-passphrase")), WithHoldRegistry(registry))
	require.NoError(t, err)
	t.Cleanup(func() { _ = first.Close() })
	_, err = first.HoldService().Place(ctx, holdID, holdReason, "")
	require.NoError(t, err)
	require.NoError(t, first.Close())

	n, err := NewStandaloneNode(context.Background(), sealedStandaloneConfig(t, dataDir), nil, WithHoldRegistry(registry))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.True(t, n.IsSealed())
	require.Nil(t, n.HoldService())

	require.NoError(t, n.Unseal(context.Background(), seal.MustCredentials(context.Background(), []byte("hold-passphrase"))))
	svc := n.HoldService()
	require.NotNil(t, svc)
	requireHeldBy(t, svc, holdSource)
	lifted, err := svc.Lift(ctx, holdID)
	require.NoError(t, err)
	assert.True(t, lifted)
}

// TestHoldService_EncryptionMigrationKeepsNamesAndHolds: a migration of the
// node's encryption builds its services anew. The new hold service has the
// same registry, here the node's own, and the same holds; the old one's
// listeners have ended.
func TestHoldService_EncryptionMigrationKeepsNamesAndHolds(t *testing.T) {
	n, err := NewStandaloneNode(context.Background(), holdStandaloneConfig(t, true), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	before := n.HoldService()
	registerHolds(t, before.Registry())
	ctx := asHoldCaller(context.Background(), holdKeeper)
	_, err = before.Place(ctx, holdID, holdReason, "")
	require.NoError(t, err)
	listener := before.Listen()

	require.NoError(t, n.EnableEncryption(context.Background(), service.BarrierScope{Kind: service.ScopeSystem}, seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(context.Background(), []byte("hold-passphrase")),
	}))

	after := n.HoldService()
	require.NotNil(t, after)
	require.NotSame(t, before, after)
	require.Same(t, before.Registry(), after.Registry())
	requireHeldBy(t, after, holdSource)

	waitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for err = nil; err == nil; {
		// The placing may still have been on its way when the listener was added.
		_, err = listener.Next(waitCtx)
	}
	var ended *sdk.HoldListenerEndedError
	require.ErrorAs(t, err, &ended)

	lifted, err := after.Lift(ctx, holdID)
	require.NoError(t, err)
	assert.True(t, lifted)
}

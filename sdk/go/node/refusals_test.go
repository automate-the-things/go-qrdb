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
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot/seed"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// A backup.destination naming a provider the node does not have is refused
// with *lifecycle.BackupDestinationError and installs no sink; one beside a
// composer's sink is refused with a message that names both settings.
func TestOpenNodeBackupDestination_Refusals(t *testing.T) {
	cfg := &qrdbconfig.Config{}
	cfg.Backup.Destination = &qrdbconfig.ObjstoreConfig{Provider: "no-such-provider"}

	opts := &nodeOptions{}
	closer, err := openNodeBackupDestination(cfg, opts, nil)
	var refused *lifecycle.BackupDestinationError
	require.ErrorAs(t, err, &refused)
	require.Equal(t, "no-such-provider", refused.Provider)
	require.Nil(t, closer)
	require.Nil(t, opts.backupSink)

	_, err = openNodeBackupDestination(cfg, &nodeOptions{backupSinkSet: true}, nil)
	var conflict *BackupDestinationConflictError
	require.ErrorAs(t, err, &conflict)
	require.ErrorContains(t, err, "WithBackupSink")
	require.ErrorContains(t, err, "backup.destination")
}

// A verified seed presented to a node whose services are missing is refused
// with *SeedNotReadyError, which names what is missing.
func TestNode_ApplyFirstBootSeed_RefusedWithoutServices(t *testing.T) {
	ctx := context.Background()
	s := newSeedSigner(t)
	raw := s.seal(t, nodeSeedDoc(t))
	opts := SeedOptions{Verifier: s.verifier(), Policy: seedTestPolicy}
	for _, tt := range []struct {
		name string
		svc  *lifecycle.Node
		want string
	}{
		{"not started", nil, "services are not started"},
		{"no CA", &lifecycle.Node{}, "no tenant onboarding"},
		{"no identity services", &lifecycle.Node{
			TenantOnboarding: struct {
				service.TenantOnboardingServicer
			}{},
			Tenant: struct{ tenant.TenantServicer }{},
		}, "identity or database services are not wired"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			n := &Node{}
			if tt.svc != nil {
				n.svcNode.Store(tt.svc)
			}
			_, err := n.ApplyFirstBootSeed(ctx, raw, opts)
			var notReady *SeedNotReadyError
			require.ErrorAs(t, err, &notReady)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

// A standalone node claims a seed as "node" when no Holder is named, refuses
// a claim a replaced node left applying, and completes it once TakeOverFrom
// names that node.
func TestNode_ApplyFirstBootSeed_TakesOverAReplacedNodesClaim(t *testing.T) {
	ctx := context.Background()
	n := seedTestNodes()[0].boot(ctx, t)
	t.Cleanup(func() { _ = n.Close() })
	s := newSeedSigner(t)
	raw := s.seal(t, nodeSeedDoc(t))
	opts := SeedOptions{Verifier: s.verifier(), Policy: seedTestPolicy}

	opened, err := seed.Open(ctx, raw, opts.Verifier, opts.Policy)
	require.NoError(t, err)
	claim, err := json.Marshal(map[string]string{"digest": opened.Digest, "state": "applying", "holder": "replaced"})
	require.NoError(t, err)
	stored, err := newSeedLedger(n.Services().KV).PutIfAbsent(ctx, seed.LedgerKey, claim)
	require.NoError(t, err)
	require.True(t, stored)

	_, err = n.ApplyFirstBootSeed(ctx, raw, opts)
	var busy *seed.SeedInProgressError
	require.ErrorAs(t, err, &busy)
	require.Equal(t, "replaced", busy.Holder)

	opts.TakeOverFrom = "replaced"
	res, err := n.ApplyFirstBootSeed(ctx, raw, opts)
	require.NoError(t, err)
	require.False(t, res.Unchanged)
	_, err = n.Services().Tenant.GetTenant(ctx, "acme")
	require.NoError(t, err)
	record, err := newSeedLedger(n.Services().KV).Get(ctx, seed.LedgerKey)
	require.NoError(t, err)
	require.Contains(t, string(record), `"holder":"node"`)
}

// floorlessTenants is a tenant service that cannot tell the cluster
// isolation floor.
type floorlessTenants struct{ tenant.TenantServicer }

// brokenFloorTenants is a tenant service whose floor read fails.
type brokenFloorTenants struct {
	tenant.TenantServicer
	err error
}

func (b brokenFloorTenants) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return "", b.err
}

// The tenant service context fails closed: an isolation floor that cannot be
// read refuses as a strict one would, and so does a node with no data plane.
func TestTenantServiceContext_FailsClosed(t *testing.T) {
	ctx := context.Background()
	acme := &tenant.TenantInfo{ID: "acme"}
	var refused *TenantServiceContextError

	err := tenantServiceIsolationAllows(ctx, floorlessTenants{}, acme)
	require.ErrorAs(t, err, &refused)
	require.Equal(t, "acme", refused.TenantID)

	floorErr := errors.New("floor read failed")
	err = tenantServiceIsolationAllows(ctx, brokenFloorTenants{err: floorErr}, acme)
	require.ErrorAs(t, err, &refused)
	require.ErrorIs(t, err, floorErr)

	n := &Node{}
	var recycling *service.DataPlaneRecyclingError
	require.ErrorAs(t, n.tenantServiceTenantActive(ctx, "acme"), &recycling)
	n.srv.Store(server.New(&qrdbconfig.Config{}, nil, nil))
	require.ErrorAs(t, n.tenantServiceTenantActive(ctx, "acme"), &recycling)
}

// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

//go:build integration

package integration_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// TestTenantAdmin_ReadableTheMomentTheCreateAnswers is go-qrdb#1851: a
// dedicated tenant's first admin must be readable, with its certificate
// binding, by the same user lookup authentication makes, as soon as the
// tenant create answers. Before the fix the create answered while the admin's
// account was still being written after it, so the admin was refused for
// seconds: a barrier tenant's account was read before its binding was added
// ("no enrolled certificate binding"), and a raft-isolated tenant's before
// the account existed ("names no account").
//
// The lookup is made once, with no wait or retry: a create whose answer
// precedes its own writes fails here.
func TestTenantAdmin_ReadableTheMomentTheCreateAnswers(t *testing.T) {
	modes := []struct {
		homeNodeMode
		cases []homeCase
	}{
		{
			homeNodeMode: homeNodeMode{
				name:   "standalone",
				config: authedHomeNodeConfig,
				open: func(ctx context.Context, cfg *qrdbconfig.Config) (*qrdbnode.Node, error) {
					return qrdbnode.NewStandaloneNode(ctx, cfg, nil, homeNodeOptions()...)
				},
			},
			cases: []homeCase{
				{id: "vault", isolation: tenant.IsolationBarrier, floor: tenant.ClusterIsolationPolicyStrict},
			},
		},
		{
			homeNodeMode: homeNodeMode{
				name:       "raft",
				raft:       true,
				passphrase: "tenant-admin-read-after-create-secret",
				config: func(t *testing.T) *qrdbconfig.Config {
					cfg := authedHomeNodeConfig(t)
					cfg.Seal.Strategy = string(seal.StrategyPassphrase)
					addr := fmt.Sprintf("127.0.0.1:%d", allocatePorts(t, 1)[0])
					cfg.Raft.ReplicaID = 1
					cfg.Raft.RaftAddress = addr
					cfg.Raft.ListenAddress = addr
					return cfg
				},
				open: func(ctx context.Context, cfg *qrdbconfig.Config) (*qrdbnode.Node, error) {
					members := map[uint64]string{1: cfg.Raft.RaftAddress}
					return qrdbnode.NewClusteredNode(ctx, cfg, members, nil, homeNodeOptions()...)
				},
			},
			cases: []homeCase{
				{id: "ledger", isolation: tenant.IsolationRaft, floor: tenant.ClusterIsolationPolicyOperatorAccess},
				{id: "vault", isolation: tenant.IsolationBarrier, floor: tenant.ClusterIsolationPolicyStrict},
			},
		},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			n := openHomeNode(t, mode.homeNodeMode, mode.config(t))
			svc := n.Services()
			pools, ok := n.BarrierRegistry().VolumeService()
			if !ok {
				t.Fatal("the node attached no volume catalog")
			}
			if _, err := pools.CreatePool(ctx, volume.CreatePoolRequest{Name: "default"}); err != nil {
				t.Fatalf("CreatePool: %v", err)
			}
			floors, ok := svc.Tenant.(interface {
				SetClusterIsolationPolicy(context.Context, tenant.ClusterIsolationPolicy) error
			})
			if !ok {
				t.Fatalf("tenant service %T cannot set the cluster floor", svc.Tenant)
			}
			for _, tc := range mode.cases {
				t.Run(string(tc.isolation), func(t *testing.T) {
					if err := floors.SetClusterIsolationPolicy(ctx, tc.floor); err != nil {
						t.Fatalf("SetClusterIsolationPolicy(%s): %v", tc.floor, err)
					}
					_, csrPEM, err := certtest.NewCSR(tc.id + "-admin")
					if err != nil {
						t.Fatalf("NewCSR: %v", err)
					}
					if tc.isolation == tenant.IsolationRaft {
						waitForEmbeddedRaftTenantFeatures(t, n)
					}
					res, err := svc.TenantOnboarding.OnboardTenant(ctx, &service.OnboardTenantRequest{
						ID:                tc.id,
						Name:              tc.id,
						IsolationType:     tc.isolation,
						BarrierAutoUnseal: true,
						AdminUsername:     "admin",
						AdminCSRPEM:       csrPEM,
					})
					if err != nil {
						t.Fatalf("OnboardTenant(%s, %s): %v", tc.id, tc.isolation, err)
					}
					if res.Admin.Thumbprint == "" {
						t.Fatalf("OnboardTenant(%s) answered no admin thumbprint", tc.id)
					}

					block, _ := pem.Decode(res.Admin.CertPEM)
					if block == nil {
						t.Fatalf("OnboardTenant(%s) answered no admin certificate", tc.id)
					}
					adminCert, err := x509.ParseCertificate(block.Bytes)
					if err != nil {
						t.Fatalf("parse the admin certificate of %s: %v", tc.id, err)
					}

					// Authenticate as that admin once, through the node's
					// auth middleware -- the chain every REST request runs
					// (lookupSettle / lookupUserOnce) -- with the admin's
					// certificate as the TLS peer.
					mw := n.AuthMiddleware()
					if mw == nil {
						t.Fatal("the node runs no auth middleware")
					}
					actx := auth.WithTLSState(ctx, &tls.ConnectionState{PeerCertificates: []*x509.Certificate{adminCert}})
					_, identity, err := mw.Authenticate(actx)
					if err != nil {
						t.Fatalf("authenticate as the admin of %s right after the create answered: %v", tc.id, err)
					}
					if identity.TenantID != tc.id || identity.Username != "admin" {
						t.Fatalf("authenticated as %s/%s, want %s/admin", identity.TenantID, identity.Username, tc.id)
					}
					admin, err := svc.User.GetUserByUsername(tenant.WithTenantID(ctx, tc.id), tc.id, "admin")
					if err != nil {
						t.Fatalf("GetUserByUsername(%s, admin) after the admin authenticated: %v", tc.id, err)
					}
					if identity.UserID != admin.ID || len(admin.CertBindings) == 0 {
						t.Fatalf("authenticated as user %d; account %d has %d certificate bindings", identity.UserID, admin.ID, len(admin.CertBindings))
					}
				})
			}
		})
	}
}

// authedHomeNodeConfig is the tenant-home suite's node with authentication
// on, so the node runs the auth middleware the admin authenticates through.
func authedHomeNodeConfig(t *testing.T) *qrdbconfig.Config {
	t.Helper()
	cfg := homeNodeConfig(t)
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(true)
	return cfg
}

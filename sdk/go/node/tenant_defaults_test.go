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
	"reflect"
	"slices"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// An embedded node's tenant entitlements are the configuration's, as qrdbd
// reads them, unless the embedder set them explicitly.
func TestTenantEntitlements(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Tenant.DefaultEntitlements.AllowedIsolationModes = []string{quota.IsolationModePrefix, quota.IsolationModeRaft}
	cfg.Tenant.DefaultEntitlements.AllowDedicatedRaft = true

	got := (&Node{}).tenantEntitlements(cfg)
	if !got.AllowDedicatedRaft || !slices.Contains(got.AllowedIsolationModes, quota.IsolationModeRaft) {
		t.Fatalf("tenantEntitlements = %+v; want the configuration's", got)
	}

	explicit := &quota.Entitlements{AllowedIsolationModes: []string{quota.IsolationModePrefix}}
	if got := (&Node{defaultTenantEntitlements: explicit}).tenantEntitlements(cfg); got != explicit {
		t.Fatalf("tenantEntitlements = %+v; want WithDefaultTenantEntitlements's", got)
	}
}

// bootWithPlans builds a standalone and a clustered node whose program ships
// shipped and whose configuration has configured as tenant.plans, and passes
// each to check.
func bootWithPlans(t *testing.T, shipped, configured quota.Catalogue, check func(t *testing.T, n *Node, err error)) {
	t.Helper()
	ship := func(o *nodeOptions) { o.plans = shipped }
	standalone := qrdbconfig.DefaultConfig()
	standalone.Raft.DataDir = t.TempDir()
	standalone.Storage.Backend = string(database.BackendMemory)
	standalone.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	standalone.Protocols.REST = false
	standalone.Protocols.GRPC = false
	standalone.Protocols.QUIC = false
	standalone.Protocols.Unix = false
	standalone.Protocols.MCP = false
	standalone.Tenant.Plans = configured
	clustered := newRaftIsolationConfig(t)
	clustered.Tenant.Plans = configured
	for name, boot := range map[string]func() (*Node, error){
		"standalone": func() (*Node, error) {
			return NewStandaloneNode(context.Background(), standalone, nil, ship)
		},
		"clustered": func() (*Node, error) {
			return NewClusteredNode(context.Background(), clustered, raftMembers(), nil, ship)
		},
	} {
		t.Run(name, func(t *testing.T) {
			n, err := boot()
			if n != nil {
				t.Cleanup(func() { _ = n.Close() })
			}
			check(t, n, err)
		})
	}
}

// A node offers the plans its program ships until the configuration gives a
// catalogue, and an empty list is one.
func TestNode_ShippedPlansGiveWayToTheConfiguredOnes(t *testing.T) {
	shipped := quota.Catalogue{{ID: "shipped", Name: "Shipped"}}
	configured := quota.Catalogue{{ID: "configured", Name: "Configured"}}
	for _, tc := range []struct {
		name                      string
		shipped, configured, want quota.Catalogue
	}{
		{"neither", nil, nil, nil},
		{"shipped", shipped, nil, shipped},
		{"configured", shipped, configured, configured},
		{"configured without a plan", shipped, quota.Catalogue{}, quota.Catalogue{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bootWithPlans(t, tc.shipped, tc.configured, func(t *testing.T, n *Node, err error) {
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(n.plans, tc.want) {
					t.Errorf("plans = %#v, want %#v", n.plans, tc.want)
				}
			})
		})
	}
}

// A wrong catalogue stops the node, whoever gives it.
func TestNode_WrongPlansStopTheStart(t *testing.T) {
	wrong := quota.Catalogue{{ID: "a", Name: "A", Quotas: map[string]int64{"other.units": 1}}}
	for name, plans := range map[string]struct{ shipped, configured quota.Catalogue }{
		"shipped":    {shipped: wrong},
		"configured": {configured: wrong},
	} {
		t.Run(name, func(t *testing.T) {
			bootWithPlans(t, plans.shipped, plans.configured, func(t *testing.T, n *Node, err error) {
				var invalid *qrdbconfig.ValidationError
				var unknown *quota.UnknownDimensionError
				if n != nil || !errors.As(err, &invalid) || invalid.Field != "tenant.plans" || !errors.As(err, &unknown) {
					t.Errorf("node = %v, err = %v; want no node and the unknown dimension of tenant.plans", n, err)
				}
			})
		})
	}
}

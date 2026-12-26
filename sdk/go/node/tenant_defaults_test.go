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
	"slices"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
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

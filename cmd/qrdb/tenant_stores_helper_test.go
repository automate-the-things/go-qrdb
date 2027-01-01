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

// tenant_stores_helper_test.go holds the per-tenant in-memory store resolver
// shared by the dek and abac policy command tests. It carries no build
// constraint because its callers do not share one: dek_cmd_test.go builds
// under !integration and abac_policy_cmd_test.go under every tag set.
package main

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// dekCLIStores resolves one in-memory store per tenant.
type dekCLIStores map[string]*kvstoretest.GuardedMemoryStore

var (
	_ dek.StoreResolver    = dekCLIStores(nil)
	_ tenant.StoreResolver = dekCLIStores(nil)
)

func (d dekCLIStores) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	s, ok := d[tenantID]
	if !ok {
		s = kvstoretest.NewGuardedMemoryStore()
		d[tenantID] = s
	}
	return s, nil
}

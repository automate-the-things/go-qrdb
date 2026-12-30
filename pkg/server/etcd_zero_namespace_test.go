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

package server

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestEtcdScopedServices_ForwardTheZeroNamespaceReport: the MVCC service an
// etcd listener gets reports whether its store reserves the zero namespace
// through every wrapper of the registry. A wrapper that stops forwarding makes
// the listener fall back to the reserving default.
func TestEtcdScopedServices_ForwardTheZeroNamespaceReport(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			store := newFakeTenantStore()
			store.add(&tenant.TenantInfo{
				ID: lockTenantA, IsolationType: scene.isolation, Quotas: &quota.Quotas{MaxStorageBytes: 1000},
			})
			acct, _ := newTestAccountant(t, nil)
			reg := scene.build(t, store, withQuotaAccountant(acct)).registry
			if _, err := etcdScopedServices(reg, lockTenantA, lockTestDB); err != nil {
				t.Fatalf("etcdScopedServices: %v", err)
			}
			mvcc, err := reg.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			if _, ok := mvcc.(service.ZeroNamespaceReporter); !ok {
				t.Fatalf("%T does not forward service.ZeroNamespaceReporter", mvcc)
			}
		})
	}
}

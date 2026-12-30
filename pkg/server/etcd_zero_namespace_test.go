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

//go:build qrdb_etcd

package server

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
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

// zeroNamespaceMVCC answers reserves for the store behind it.
type zeroNamespaceMVCC struct {
	service.MVCCKVServicer
	reserves bool
}

func (m zeroNamespaceMVCC) ReservesZeroNamespace() bool { return m.reserves }

// TestMVCCWrappers_ForwardTheZeroNamespaceReport: each wrapper on its own
// answers what the service under it answers. The reserving default hides an
// inner wrapper that stops forwarding from a check of the outermost one, so
// each is asked over a store that reserves nothing too.
func TestMVCCWrappers_ForwardTheZeroNamespaceReport(t *testing.T) {
	acct, _ := newTestAccountant(t, nil)
	for name, wrap := range map[string]func(service.MVCCKVServicer) any{
		"namespaced without a prefix": func(in service.MVCCKVServicer) any { return &namespacedMVCCService{inner: in} },
		"quota":                       func(in service.MVCCKVServicer) any { return newQuotaMVCCService(in, acct, lockTenantA, 1000) },
		"sqlite guard":                func(in service.MVCCKVServicer) any { return sqlitevfs.NewGuardedMVCC(in, nil, nil, nil) },
		"sqlite restore": func(in service.MVCCKVServicer) any {
			return &sqliteRestoreMVCC{GuardedMVCC: sqlitevfs.NewGuardedMVCC(in, nil, nil, nil)}
		},
		"hard confined": func(in service.MVCCKVServicer) any { return service.NewHardConfinedMVCC(in) },
	} {
		for _, reserves := range []bool{true, false} {
			if got := service.ReservesZeroNamespace(wrap(zeroNamespaceMVCC{reserves: reserves})); got != reserves {
				t.Errorf("%s: ReservesZeroNamespace = %v over a store that answers %v", name, got, reserves)
			}
		}
	}
	prefixed := &namespacedMVCCService{inner: zeroNamespaceMVCC{reserves: true}, prefix: "p/"}
	if service.ReservesZeroNamespace(prefixed) {
		t.Error("a view that stores its keys under a prefix reserves the zero namespace")
	}
}

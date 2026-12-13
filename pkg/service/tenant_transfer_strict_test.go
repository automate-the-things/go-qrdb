// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// countingDatabaseViews counts every data-plane view a store resolves:
// a non-zero count means the export reached the tenant's data.
type countingDatabaseViews struct {
	*fakeDatabaseViews
	resolved atomic.Int32
}

func (v *countingDatabaseViews) MVCCService(tenantID, db string) (MVCCKVServicer, error) {
	v.resolved.Add(1)
	return v.fakeDatabaseViews.MVCCService(tenantID, db)
}

func (v *countingDatabaseViews) KVService(tenantID, db string) (KVServicer, error) {
	v.resolved.Add(1)
	return v.fakeDatabaseViews.KVService(tenantID, db)
}

// writeTenantKeyFile writes the tenant's own key-encryption key: the key
// the tenant's DEK keyring wraps under, named by the tenant ID.
func writeTenantKeyFile(t *testing.T, tenantID string) string {
	t.Helper()
	data := make([]byte, 32)
	for i := range data {
		data[i] = 0xA0 + byte(i)
	}
	path := filepath.Join(sharedKeyDir, tenantID)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
	return tenantID
}

// strictExport exports tenant acme, on isolation under the given cluster
// floor and tenant policy, sealed under keyRef. It returns the export's
// answer and how many data-plane views the store resolved.
func strictExport(t *testing.T, isolation tenant.IsolationType, floor tenant.ClusterIsolationPolicy, policy tenant.TenantIsolationPolicy, keyRef string) (*TenantExportResult, int32, error) {
	t.Helper()
	views := &countingDatabaseViews{fakeDatabaseViews: newFakeDatabaseViews()}
	views.raft["acme"] = isolation == tenant.IsolationRaft
	putThroughView(t, views.fakeDatabaseViews, "acme", "orders", map[string]string{"o/1": "widget"})
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: isolation, IsolationPolicy: policy})
	tenants.floor = floor
	exporter := newTenantExportService(t)
	store := NewTenantTransferStore(mgr, tenants)
	SetTenantTransferStore(exporter, store, store)
	SetTenantTransferViews(exporter, views)
	res, err := exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	return res, views.resolved.Load(), err
}

// TestTenantTransferStore_StrictTenantExportRefusesOperatorKey proves a
// strict tenant's export (DS-11434: its backup stays under the tenant's
// key, never an operator's) refuses a bundle key that is not the
// tenant's own, before any of its data is read, whichever setting made
// the tenant strict.
func TestTenantTransferStore_StrictTenantExportRefusesOperatorKey(t *testing.T) {
	operatorKey := writeTestKeyFile(t, 0xE7)
	for _, tc := range []struct {
		name      string
		isolation tenant.IsolationType
		floor     tenant.ClusterIsolationPolicy
		policy    tenant.TenantIsolationPolicy
	}{
		{name: "tenant policy strict", isolation: tenant.IsolationBarrier, floor: tenant.ClusterIsolationPolicyOperatorAccess, policy: tenant.TenantIsolationPolicyStrict},
		{name: "cluster floor strict", isolation: tenant.IsolationRaft, floor: tenant.ClusterIsolationPolicyStrict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, resolved, err := strictExport(t, tc.isolation, tc.floor, tc.policy, operatorKey)
			var refused *TenantExportStrictKeyError
			if !errors.As(err, &refused) {
				t.Fatalf("export err = %v, want *TenantExportStrictKeyError", err)
			}
			if refused.TenantID != "acme" {
				t.Fatalf("refusal names tenant %q, want acme", refused.TenantID)
			}
			if strings.Contains(err.Error(), operatorKey) {
				t.Fatalf("refusal %q repeats the key reference it was given", err)
			}
			if resolved != 0 {
				t.Fatalf("the refused export resolved %d data-plane views; it must read nothing", resolved)
			}
		})
	}
}

// TestTenantTransferStore_StrictTenantExportUnderTenantKey proves a
// strict tenant's export sealed under the tenant's own key succeeds and
// carries its data.
func TestTenantTransferStore_StrictTenantExportUnderTenantKey(t *testing.T) {
	res, _, err := strictExport(t, tenant.IsolationBarrier, tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit, writeTenantKeyFile(t, "acme"))
	if err != nil {
		t.Fatalf("export under the tenant's key: %v", err)
	}
	if got := res.Databases; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("exported databases = %v, want [orders]", got)
	}
	bundle, err := DecodeTenantBundle(res.Bundle)
	if err != nil {
		t.Fatalf("DecodeTenantBundle: %v", err)
	}
	if bundle.KeyRef != "acme" {
		t.Fatalf("bundle sealed under %q, want the tenant's key acme", bundle.KeyRef)
	}
}

// TestTenantTransferStore_NonStrictExportTakesOperatorKey proves the
// rule binds only a strict isolated tenant: an operator-access tenant,
// and a shared (prefix) tenant whatever its policy (the isolation policy
// governs isolated tenants only), export under an operator's key.
func TestTenantTransferStore_NonStrictExportTakesOperatorKey(t *testing.T) {
	operatorKey := writeTestKeyFile(t, 0xE8)
	for _, tc := range []struct {
		name      string
		isolation tenant.IsolationType
		floor     tenant.ClusterIsolationPolicy
		policy    tenant.TenantIsolationPolicy
	}{
		{name: "operator-access barrier", isolation: tenant.IsolationBarrier, floor: tenant.ClusterIsolationPolicyOperatorAccess},
		{name: "unset floor volume", isolation: tenant.IsolationVolume, floor: tenant.ClusterIsolationPolicyUnset},
		{name: "strict prefix", isolation: tenant.IsolationPrefix, floor: tenant.ClusterIsolationPolicyStrict, policy: tenant.TenantIsolationPolicyStrict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := strictExport(t, tc.isolation, tc.floor, tc.policy, operatorKey); err != nil {
				t.Fatalf("export under an operator key: %v", err)
			}
		})
	}
}

// TestTenantTransferStore_StrictExportFailsClosed proves an export whose
// tenant's isolation policy cannot be decided (the cluster floor does not
// read) is refused before any data is read, never let through as
// operator-access.
func TestTenantTransferStore_StrictExportFailsClosed(t *testing.T) {
	views := &countingDatabaseViews{fakeDatabaseViews: newFakeDatabaseViews()}
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationBarrier})
	tenants.floorErr = errors.New("floor unreadable")
	exporter := newTenantExportService(t)
	store := NewTenantTransferStore(mgr, tenants)
	SetTenantTransferStore(exporter, store, store)
	SetTenantTransferViews(exporter, views)
	_, err := exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE9)})
	if err == nil || !strings.Contains(err.Error(), "floor unreadable") {
		t.Fatalf("export err = %v, want the floor read's failure", err)
	}
	if n := views.resolved.Load(); n != 0 {
		t.Fatalf("the refused export resolved %d data-plane views; it must read nothing", n)
	}
}

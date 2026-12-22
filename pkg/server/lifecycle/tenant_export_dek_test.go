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

package lifecycle_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestBuildServices_StrictTenantExportUnderConfiguredDEKKeyRef exports a
// strict barrier tenant through the backup service BuildServices returns,
// on a node whose DEK keyring wraps under a configured key reference that
// is not the tenant ID (Infra.DEKKeyRef). The export under that reference
// is sealed under it by the keyring's provider, and the tenant ID, which
// names no keyring key, is refused: so the lifecycle's binding of the
// transfer store to the node's DEK keyring (service.WithTenantDEKKeyring)
// is what seals a strict tenant's bundle. Without the binding both
// exports are refused.
func TestBuildServices_StrictTenantExportUnderConfiguredDEKKeyRef(t *testing.T) {
	ctx := context.Background()
	host := newLocalHost()
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	barrier, _, credSvc := newTestBarrier(t)
	registry := newPooledRegistry(t, barrier)
	kek := &recordingKeyWrapProvider{id: "test-kek"}
	wraps := fakeSoftwareKeyWrapRegistry()
	if err := wraps.Register(kek.id, func() (keywrap.Provider, error) { return kek, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	node, err := lifecycle.BuildServices(ctx, lifecycle.Infra{
		Host:                   host,
		WatchHub:               hub,
		DataDir:                t.TempDir(),
		SealBarrier:            barrier,
		BarrierRegistry:        registry,
		CredentialCoreSvc:      credSvc,
		KeyWrapRegistry:        wraps,
		DEKProviderID:          kek.id,
		DEKKeyRef:              func(tenantID string) string { return "kek-for-" + tenantID },
		KeyDir:                 writeTenantBundleKeys(t),
		TenantBundleSigningKey: "bundle.key",
		TenantBundleTrust:      []string{"bundle.pub"},
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = node.Stop(context.Background()) })
	if !lifecycle.AttachLocalTenantHomes(node, registry, nil) {
		t.Fatal("AttachLocalTenantHomes = false")
	}

	const id = "vault-tenant"
	if _, err := node.Tenant.CreateTenant(ctx, id, "Vault Tenant", tenant.IsolationBarrier, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := registry.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	// The tenant's keyring gets its first version, wrapped under the
	// configured reference.
	if _, err := node.DEK.Encrypt(tenant.WithTenantID(ctx, id), "", []byte("s3cret"), nil); err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	floor, ok := node.Tenant.(interface {
		SetClusterIsolationPolicy(ctx context.Context, next tenant.ClusterIsolationPolicy) error
	})
	if !ok {
		t.Fatalf("Node.Tenant %T sets no cluster isolation policy", node.Tenant)
	}
	if err := floor.SetClusterIsolationPolicy(ctx, tenant.ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("SetClusterIsolationPolicy(strict): %v", err)
	}

	transfer, ok := node.Backup.(service.TenantTransferServicer)
	if !ok {
		t.Fatalf("Node.Backup %T does not implement service.TenantTransferServicer", node.Backup)
	}
	// The data-plane views qrdbd installs once its server is built.
	service.SetTenantTransferViews(node.Backup, mvccShardViews(t))
	before := len(kek.wrapRefs())
	res, err := transfer.ExportTenantBundle(ctx, service.ExportTenantOptions{TenantID: id, KeyRef: "kek-for-" + id})
	if err != nil {
		t.Fatalf("strict export under the configured key reference: %v", err)
	}
	bundle, err := service.DecodeTenantBundle(res.Bundle)
	if err != nil {
		t.Fatalf("DecodeTenantBundle: %v", err)
	}
	if bundle.KeyRef != "kek-for-"+id || bundle.ProviderID != kek.id {
		t.Fatalf("bundle sealed under %q/%q, want %s/kek-for-%s", bundle.ProviderID, bundle.KeyRef, kek.id, id)
	}
	if refs := kek.wrapRefs(); len(refs) != before+1 || refs[len(refs)-1] != "kek-for-"+id {
		t.Fatalf("the keyring's provider wrapped under %q, want one more wrap under kek-for-%s", refs, id)
	}

	_, err = transfer.ExportTenantBundle(ctx, service.ExportTenantOptions{TenantID: id, KeyRef: id})
	var refused *service.TenantExportStrictKeyError
	if !errors.As(err, &refused) {
		t.Fatalf("strict export under the tenant ID = %v, want *service.TenantExportStrictKeyError", err)
	}
}

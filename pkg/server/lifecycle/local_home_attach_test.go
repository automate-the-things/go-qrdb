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

package lifecycle

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/homegen"
	"github.com/jeremyhahn/go-qrdb/internal/homestorage"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestAttachLocalTenantHomes_PassesStorageSection: the homes are opened with
// the node's storage section, as the node's own store is.
func TestAttachLocalTenantHomes_PassesStorageSection(t *testing.T) {
	f := encryptedHomeFixture(t)
	cfg := qrdbconfig.StorageConfig{CacheSize: 64 << 20, MaxOpenFiles: 321, WALDir: "/wal"}
	n := &Node{StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory}
	if !homestorage.Set(n, cfg) {
		t.Fatal("homestorage.Set refused a lifecycle node")
	}
	if homestorage.Set(struct{}{}, cfg) {
		t.Fatal("homestorage.Set accepted a value that is not a lifecycle node")
	}
	if !AttachLocalTenantHomes(n, f.reg, nil) {
		t.Fatal("AttachLocalTenantHomes refused")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	got := n.localHomes.storage
	if got.CacheSize != cfg.CacheSize || got.MaxOpenFiles != cfg.MaxOpenFiles {
		t.Fatalf("homes storage = cache %d, open files %d; want %d, %d", got.CacheSize, got.MaxOpenFiles, cfg.CacheSize, cfg.MaxOpenFiles)
	}
	if got.WALDir != "" {
		t.Fatalf("homes storage WALDir = %q; want none (a home keeps its log beside its data)", got.WALDir)
	}
}

// TestAttachLocalTenantHomes_OpensHomeOfTenantUnsealedAtBoot: a tenant the
// boot restore unsealed before AttachLocalTenantHomes set its unseal
// observer gets its home (and so its lease sweeper) at attach, without
// another unseal.
func TestAttachLocalTenantHomes_OpensHomeOfTenantUnsealedAtBoot(t *testing.T) {
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	if tb.IsSealed() {
		t.Fatal("fixture tenant is sealed; want it unsealed as a boot restore leaves it")
	}
	n := &Node{StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory}
	if !AttachLocalTenantHomes(n, f.reg, nil) {
		t.Fatal("AttachLocalTenantHomes refused")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	n.localHomes.opens.Wait()

	n.localHomes.mu.Lock()
	h, ok := n.localHomes.homes["acme"]
	n.localHomes.mu.Unlock()
	if !ok {
		t.Fatal("no home open for a tenant unsealed before attach")
	}
	if h.barrier != tb {
		t.Fatal("home opened over another barrier than the tenant's")
	}
}

// The home generation reaches the tenant package only through the opener
// AttachLocalTenantHomes hands it: the exported LocalTenantHomes carries no
// generation method, so no public type takes on the contract.
func TestLocalHome_GenerationStaysOffTheExportedOpener(t *testing.T) {
	if _, ok := any(&LocalTenantHomes{}).(homegen.Opener[tenant.HomeKVStore]); ok {
		t.Fatal("LocalTenantHomes exports the home-generation contract")
	}
	if _, ok := any(generationalHomes{}).(homegen.Opener[tenant.HomeKVStore]); !ok {
		t.Fatal("the attached opener does not report the home generation")
	}
	if _, ok := any(generationalHomes{}).(tenant.HomeOpener); !ok {
		t.Fatal("the attached opener is not a tenant.HomeOpener")
	}
}

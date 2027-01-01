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

package lifecycle_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// keyringRecordKey is where the keyring record lands inside a tenant's
// resolved store (pkg/dek's keyringStoreKey).
const keyringRecordKey = "__sys:dek/keyring"

// TestBuildServices_DEKRidesThePrefixTenantsNamespace runs the seal-DISABLED
// branch: the keyring is served there too, and a prefix tenant's record lives
// in that tenant's own namespace of the replicated shared store. With no
// barrier the record is stored without at-rest encryption, which is the
// documented "none" behaviour.
// fakeSoftwareKeyWrapProvider is a same-shaped test double claiming the
// built-in "software" provider ID with a WORKING identity Wrap/Unwrap --
// unlike softwareIDKeyWrapProvider (lifecycle_test.go), whose Wrap/Unwrap
// are never meant to be reached. It lets a test exercise the tenant DEK
// keyring's real Encrypt/Decrypt round trip with no filesystem key
// directory, exactly as pkg/dek's own tests do.
type fakeSoftwareKeyWrapProvider struct{}

func (fakeSoftwareKeyWrapProvider) ProviderID() string { return keywrap.SoftwareProviderID }

func (fakeSoftwareKeyWrapProvider) Wrap(_ context.Context, _ string, dek []byte) ([]byte, error) {
	out := make([]byte, len(dek))
	copy(out, dek)
	return out, nil
}

func (fakeSoftwareKeyWrapProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	out := make([]byte, len(wrapped))
	copy(out, wrapped)
	return out, nil
}

// fakeSoftwareKeyWrapRegistry returns a Registry pre-populated with
// fakeSoftwareKeyWrapProvider under the built-in "software" ID. Passed as
// Infra.KeyWrapRegistry (never Infra.KeyWrapProvider, whose own ID would
// collide with the Backup service's own lazily-registered default
// "software" factory -- see TestBuildServices_KeyWrapProviderCollidingWithTheDefaultIsRefused),
// it lets BuildServices' tests exercise a real Encrypt/Decrypt round trip
// -- for the DEK keyring and for Backup alike -- with no filesystem key
// directory.
func fakeSoftwareKeyWrapRegistry() keywrap.Registry {
	r := keywrap.NewRegistry()
	_ = r.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return fakeSoftwareKeyWrapProvider{}, nil
	})
	return r
}

func TestBuildServices_DEKRidesThePrefixTenantsNamespace(t *testing.T) {
	host := newLocalHost()
	defer func() { _ = host.Close() }()
	hub := watch.NewHub()
	defer hub.Close()

	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:            host,
		WatchHub:        hub,
		DataDir:         t.TempDir(),
		KeyWrapRegistry: fakeSoftwareKeyWrapRegistry(),
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	defer func() { _ = node.Stop(context.Background()) }()
	if node.DEK == nil {
		t.Fatal("DEK is nil on a node with a StoreResolver")
	}

	ctx := context.Background()
	if _, err := node.Tenant.CreateTenant(ctx, "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	acme := tenant.WithTenantID(ctx, "acme")
	sealed, err := node.DEK.Encrypt(acme, "", "", []byte("s3cret"), []byte("aad"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	raw, err := node.KV.Get(ctx, tenant.IdentityNamespace("acme")+keyringRecordKey)
	if err != nil || len(raw) == 0 {
		t.Fatalf("keyring record not in acme's namespace: %v", err)
	}
	opened, err := node.DEK.Decrypt(acme, "", "", sealed.Ciphertext, []byte("aad"))
	if err != nil || !bytes.Equal(opened.Plaintext, []byte("s3cret")) {
		t.Fatalf("Decrypt = %v, %v", opened, err)
	}
	if _, err := node.DEK.Status(tenant.WithTenantID(ctx, "globex"), "acme", ""); !errors.Is(err, dek.ErrCrossTenant) {
		t.Fatalf("cross-tenant: %v, want ErrCrossTenant", err)
	}
}

// TestBuildServices_DEKIsWrappedByTheTenantsBarrier runs the seal-ENABLED
// branch with a barrier-isolated tenant on a standalone node: the keyring
// record sits in the tenant's home store, its own barrier, and nowhere in the
// system store; a sealed tenant barrier makes the keyring unreachable until it
// is unsealed — after which the earlier ciphertext still decrypts.
func TestBuildServices_DEKIsWrappedByTheTenantsBarrier(t *testing.T) {
	node, registry := buildRoutedIAMNode(t)
	if node.DEK == nil {
		t.Fatal("DEK is nil on a seal-enabled node")
	}
	ctx := context.Background()
	const id = "vault-tenant"
	if _, err := node.Tenant.CreateTenant(ctx, id, "Vault Tenant", tenant.IsolationBarrier, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := registry.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	caller := tenant.WithTenantID(ctx, id)
	sealed, err := node.DEK.Encrypt(caller, "", "", []byte("s3cret"), nil)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}

	for _, key := range []string{
		keyringRecordKey,
		tenant.IdentityNamespace(id) + keyringRecordKey,
	} {
		if raw, err := node.KV.Get(ctx, key); err == nil && len(raw) > 0 {
			t.Fatalf("the isolated tenant's keyring record is in the system store at %q", key)
		}
	}
	tb, err := registry.GetTenant(id)
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if raw, err := tb.Get(ctx, tenant.HomeName+"/"+keyringRecordKey); err == nil && len(raw) > 0 {
		t.Fatal("the keyring record is in the tenant's barrier store, not its home")
	}
	home, release, err := lifecycle.LocalTenantHomesOf(node).OpenHome(ctx, tb)
	if err != nil {
		t.Fatalf("open the tenant's home: %v", err)
	}
	raw, err := home.Get(ctx, keyringRecordKey)
	release()
	if err != nil || len(raw) == 0 {
		t.Fatalf("keyring record not in the tenant's home store: %v", err)
	}

	if err := registry.SealTenant(id); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if _, err := node.DEK.Decrypt(caller, "", "", sealed.Ciphertext, nil); !errors.Is(err, dek.ErrKeyringUnavailable) {
		t.Fatalf("sealed tenant: err = %v, want ErrKeyringUnavailable", err)
	}
	if err := registry.UnsealTenant(ctx, id, seal.Credentials{}); err != nil {
		t.Fatalf("UnsealTenant: %v", err)
	}
	opened, err := node.DEK.Decrypt(caller, "", "", sealed.Ciphertext, nil)
	if err != nil || !bytes.Equal(opened.Plaintext, []byte("s3cret")) {
		t.Fatalf("Decrypt after unseal = %v, %v", opened, err)
	}

	// Deleting the tenant leaves no keyring behind: the home store goes with
	// the tenant's barrier.
	if err := node.Tenant.DeleteTenant(ctx, id); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}
	if _, err := registry.GetTenant(id); err == nil {
		t.Fatal("the deleted tenant's barrier, and with it its home store, is still registered")
	}
	if _, err := node.DEK.Decrypt(caller, "", "", sealed.Ciphertext, nil); err == nil {
		t.Fatal("a deleted tenant's ciphertext still decrypts")
	}
}

// TestBuildServices_NamedDEKKeysRideTheTenantsNamespace builds the services
// the way the node does, creates a key named "payments" in each of two prefix
// tenants, and checks each record lives in its own tenant's namespace of the
// shared store, not in the other's or the system's, that each tenant's key is
// its own, and that a tenant's teardown takes its record and leaves the
// other's.
func TestBuildServices_NamedDEKKeysRideTheTenantsNamespace(t *testing.T) {
	host := newLocalHost()
	defer func() { _ = host.Close() }()
	hub := watch.NewHub()
	defer hub.Close()

	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:            host,
		WatchHub:        hub,
		DataDir:         t.TempDir(),
		KeyWrapRegistry: fakeSoftwareKeyWrapRegistry(),
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	defer func() { _ = node.Stop(context.Background()) }()

	ctx := context.Background()
	const recordKey = "__sys:dek/keys/payments"
	sealed := map[string][]byte{}
	for _, id := range []string{"acme", "globex"} {
		if _, err := node.Tenant.CreateTenant(ctx, id, id, tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
			t.Fatalf("CreateTenant(%s): %v", id, err)
		}
		caller := tenant.WithTenantID(ctx, id)
		if _, err := node.DEK.CreateKey(caller, "", "payments"); err != nil {
			t.Fatalf("CreateKey(%s, payments): %v", id, err)
		}
		enc, err := node.DEK.Encrypt(caller, "", "payments", []byte("card-"+id), nil)
		if err != nil {
			t.Fatalf("Encrypt(%s, payments): %v", id, err)
		}
		sealed[id] = enc.Ciphertext
	}
	if raw, err := node.KV.Get(ctx, recordKey); err == nil && len(raw) > 0 {
		t.Fatal("a named key record is in the system store's own namespace")
	}
	records := map[string][]byte{}
	for _, id := range []string{"acme", "globex"} {
		raw, err := node.KV.Get(ctx, tenant.IdentityNamespace(id)+recordKey)
		if err != nil || len(raw) == 0 {
			t.Fatalf("%s's named key record is not in its namespace: %v", id, err)
		}
		records[id] = raw
	}
	if bytes.Equal(records["acme"], records["globex"]) {
		t.Fatal("two tenants' named key records are the same bytes")
	}
	// Each tenant's "payments" is its own key: the other's ciphertext does
	// not open under it.
	if _, err := node.DEK.Decrypt(tenant.WithTenantID(ctx, "globex"), "", "payments", sealed["acme"], nil); err == nil {
		t.Fatal("acme's payments ciphertext opens under globex's payments key")
	}

	if err := node.Tenant.DeleteTenant(ctx, "acme"); err != nil {
		t.Fatalf("DeleteTenant(acme): %v", err)
	}
	if raw, err := node.KV.Get(ctx, tenant.IdentityNamespace("acme")+recordKey); err == nil && len(raw) > 0 {
		t.Fatal("acme's named key record survived its teardown")
	}
	if raw, err := node.KV.Get(ctx, tenant.IdentityNamespace("globex")+recordKey); err != nil || !bytes.Equal(raw, records["globex"]) {
		t.Fatalf("globex's named key record changed with acme's teardown: %v", err)
	}
	globex := tenant.WithTenantID(ctx, "globex")
	opened, err := node.DEK.Decrypt(globex, "", "payments", sealed["globex"], nil)
	if err != nil || !bytes.Equal(opened.Plaintext, []byte("card-globex")) {
		t.Fatalf("globex decrypt after acme's teardown = %v, %v", opened, err)
	}
}

// recordingKeyWrapProvider is a keywrap.Provider a composer registers under
// its own ID. It records the key reference of every Wrap and wraps by
// identity, so the keyring round-trips with no key directory.
type recordingKeyWrapProvider struct {
	id      string
	mu      sync.Mutex
	wrapped []string
}

func (p *recordingKeyWrapProvider) ProviderID() string { return p.id }

func (p *recordingKeyWrapProvider) Wrap(_ context.Context, keyRef string, dek []byte) ([]byte, error) {
	p.mu.Lock()
	p.wrapped = append(p.wrapped, keyRef)
	p.mu.Unlock()
	return bytes.Clone(dek), nil
}

func (p *recordingKeyWrapProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	return bytes.Clone(wrapped), nil
}

func (p *recordingKeyWrapProvider) wrapRefs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.wrapped...)
}

// dekNodeWith builds a seal-disabled node from infra, creates the prefix
// tenant "acme", encrypts and decrypts once under its keyring and returns the
// keyring's status.
func dekNodeWith(t *testing.T, infra lifecycle.Infra) *dek.Status {
	t.Helper()
	host := newLocalHost()
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	infra.Host = host
	infra.WatchHub = hub
	infra.DataDir = t.TempDir()

	node, err := lifecycle.BuildServices(context.Background(), infra)
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = node.Stop(context.Background()) })
	ctx := context.Background()
	if _, err := node.Tenant.CreateTenant(ctx, "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	acme := tenant.WithTenantID(ctx, "acme")
	sealed, err := node.DEK.Encrypt(acme, "", "", []byte("s3cret"), nil)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	opened, err := node.DEK.Decrypt(acme, "", "", sealed.Ciphertext, nil)
	if err != nil || !bytes.Equal(opened.Plaintext, []byte("s3cret")) {
		t.Fatalf("Decrypt = %v, %v", opened, err)
	}
	status, err := node.DEK.Status(acme, "", "")
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if len(status.Versions) != 1 {
		t.Fatalf("Status has %d versions, want 1", len(status.Versions))
	}
	return status
}

// TestBuildDEKService_PassesProviderIDAndKeyRefToTheKeyring: Infra's DEK
// provider ID and key reference reach the software keyring, which wraps the
// tenant's key under that provider and reference.
func TestBuildDEKService_PassesProviderIDAndKeyRefToTheKeyring(t *testing.T) {
	kek := &recordingKeyWrapProvider{id: "test-kek"}
	registry := fakeSoftwareKeyWrapRegistry()
	if err := registry.Register(kek.id, func() (keywrap.Provider, error) { return kek, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	status := dekNodeWith(t, lifecycle.Infra{
		KeyWrapRegistry: registry,
		DEKProviderID:   kek.id,
		DEKKeyRef:       func(tenantID string) string { return "kek-for-" + tenantID },
	})
	if got := status.Versions[0]; got.ProviderID != "test-kek" || got.KeyRef != "kek-for-acme" {
		t.Fatalf("version 1 wrapped under %q/%q, want test-kek/kek-for-acme", got.ProviderID, got.KeyRef)
	}
	if refs := kek.wrapRefs(); len(refs) != 1 || refs[0] != "kek-for-acme" {
		t.Fatalf("the provider wrapped under %q, want exactly [kek-for-acme]", refs)
	}
}

// TestBuildDEKService_AbsentKeepsTheTenantIDKeyRef: with neither set the
// keyring keeps its defaults, the built-in "software" provider and the
// tenant ID as the key reference.
func TestBuildDEKService_AbsentKeepsTheTenantIDKeyRef(t *testing.T) {
	kek := &recordingKeyWrapProvider{id: "test-kek"}
	registry := fakeSoftwareKeyWrapRegistry()
	if err := registry.Register(kek.id, func() (keywrap.Provider, error) { return kek, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	status := dekNodeWith(t, lifecycle.Infra{KeyWrapRegistry: registry})
	if got := status.Versions[0]; got.ProviderID != keywrap.SoftwareProviderID || got.KeyRef != "acme" {
		t.Fatalf("version 1 wrapped under %q/%q, want %s/acme", got.ProviderID, got.KeyRef, keywrap.SoftwareProviderID)
	}
	if refs := kek.wrapRefs(); len(refs) != 0 {
		t.Fatalf("a provider no option named wrapped keys: %q", refs)
	}
}

func TestBuildDEKService_NoProviderNamedUsesTheTenantsKey(t *testing.T) {
	other := &recordingKeyWrapProvider{id: "test-kek"}
	for name, infra := range map[string]lifecycle.Infra{
		"nothing supplied":                {},
		"a provider supplied, none named": {KeyWrapProvider: other},
	} {
		t.Run(name, func(t *testing.T) {
			got := dekNodeWith(t, infra).Versions[0]
			if got.ProviderID != dek.TenantProviderID || got.KeyRef != "acme" {
				t.Fatalf("version 1 wrapped under %q/%q, want %s/acme", got.ProviderID, got.KeyRef, dek.TenantProviderID)
			}
		})
	}
	if refs := other.wrapRefs(); len(refs) != 0 {
		t.Fatalf("a provider no option named wrapped keys: %q", refs)
	}
}

func TestBuildDEKService_KeyDirNamesTheSoftwareProvider(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "acme"), bytes.Repeat([]byte{7}, 32), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	got := dekNodeWith(t, lifecycle.Infra{DEKKeyDir: dir}).Versions[0]
	if got.ProviderID != keywrap.SoftwareProviderID || got.KeyRef != "acme" {
		t.Fatalf("version 1 wrapped under %q/%q, want %s/acme", got.ProviderID, got.KeyRef, keywrap.SoftwareProviderID)
	}
}

// TestBuildDEKService_NamingSoftwareWithoutADirectoryIsRefused covers the two
// ways a node asks for the software provider and gives it no key files.
func TestBuildDEKService_NamingSoftwareWithoutADirectoryIsRefused(t *testing.T) {
	for name, infra := range map[string]lifecycle.Infra{
		"provider ID":   {DEKProviderID: keywrap.SoftwareProviderID},
		"key reference": {DEKKeyRef: func(id string) string { return id }},
	} {
		t.Run(name, func(t *testing.T) {
			host := newLocalHost()
			defer func() { _ = host.Close() }()
			hub := watch.NewHub()
			defer hub.Close()
			infra.Host, infra.WatchHub, infra.DataDir = host, hub, t.TempDir()
			node, err := lifecycle.BuildServices(context.Background(), infra)
			if err != nil {
				t.Fatalf("BuildServices: %v", err)
			}
			defer func() { _ = node.Stop(context.Background()) }()
			ctx := context.Background()
			if _, err := node.Tenant.CreateTenant(ctx, "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			if _, err := node.DEK.Encrypt(tenant.WithTenantID(ctx, "acme"), "", "", []byte("x"), nil); !errors.Is(err, dek.ErrKeyDirNotConfigured) {
				t.Fatalf("Encrypt = %v, want ErrKeyDirNotConfigured", err)
			}
		})
	}
}

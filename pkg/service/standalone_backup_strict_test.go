package service

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"io"
	"sync/atomic"
	"testing"
)

// strictTenantKeys is a node's tenant barriers as the backup sees them: a
// strict tenant's key wraps and unwraps a unit DEK, a tenant absent from
// the map is not strict.
type strictTenantKeys map[string]*TenantUnitKey

func (k strictTenantKeys) key(_ context.Context, tenantID string) (*TenantUnitKey, error) {
	return k[tenantID], nil
}

// newTestTenantKey stands in for a tenant barrier: an AES-GCM key only the
// tenant's unseal yields, never the operator's keywrap key.
func newTestTenantKey(t *testing.T, id string) *TenantUnitKey {
	t.Helper()
	raw := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, raw); err != nil {
		t.Fatalf("rand: %v", err)
	}
	block, err := aes.NewCipher(raw)
	if err != nil {
		t.Fatalf("aes: %v", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("gcm: %v", err)
	}
	return &TenantUnitKey{
		KeyID: id,
		Wrap: func(p []byte) ([]byte, error) {
			nonce := make([]byte, gcm.NonceSize())
			if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
				return nil, err
			}
			return gcm.Seal(nonce, nonce, p, nil), nil
		},
		Unwrap: func(c []byte) ([]byte, error) {
			if len(c) < gcm.NonceSize() {
				return nil, errors.New("short")
			}
			return gcm.Open(nil, c[:gcm.NonceSize()], c[gcm.NonceSize():], nil)
		},
	}
}

func newStrictService(t *testing.T, n *standaloneNode, sink BackupSink, keys strictTenantKeys) *BackupService {
	t.Helper()
	opts := []BackupServiceOption{WithStandaloneUnits(n.provider().WithTenantKeys(keys.key))}
	if sink != nil {
		opts = append(opts, WithBackupSink(sink))
	}
	return mustNewBackupService(t, nil, opts...).(*BackupService)
}

// DS-11434: a strict-isolation tenant's unit is held under the tenant's own
// key, never under the operator's keywrap key alone, and restores only
// through that tenant's key.
func TestStandaloneTenantBackup_StrictTenantStaysUnderTenantKey(t *testing.T) {
	ctx := context.Background()
	const marker = "strict-marker-5c1e9a"
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/a1", marker, src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	keys := strictTenantKeys{"acme": newTestTenantKey(t, "acme/shamir")}
	sink := newMapSink()
	svc := newStrictService(t, src, sink, keys)
	opts := standaloneOpts(t)
	info, err := svc.CreateBackup(ctx, opts)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	entry, err := svc.loadEntry(ctx, info.ID)
	if err != nil {
		t.Fatalf("loadEntry: %v", err)
	}
	for idx, stored := range entry.shards {
		if bytes.Contains(stored, []byte(marker)) {
			t.Fatalf("artifact %d carries the strict tenant's plaintext", idx)
		}
	}
	_, manifest, err := svc.resolveManifest(ctx, entry, "")
	if err != nil {
		t.Fatalf("resolveManifest: %v", err)
	}
	var acme, globex backupManifestUnit
	for _, mu := range manifest.Units {
		switch mu.TenantID {
		case "acme":
			acme = mu
		case "globex":
			globex = mu
		}
	}
	if acme.KeyHolder != UnitKeyHolderTenant || acme.KeyID != "acme/shamir" || len(acme.WrappedDEK) == 0 {
		t.Fatalf("strict unit key holder = %q/%q, want %q naming the tenant key", acme.KeyHolder, acme.KeyID, UnitKeyHolderTenant)
	}
	if globex.KeyHolder != "" || globex.KeyID != "" {
		t.Fatalf("non-strict unit key holder = %q/%q, want the operator envelope", globex.KeyHolder, globex.KeyID)
	}

	// The operator key alone cannot open the strict unit's DEK.
	opEntry := *entry
	env := *entry.envelope
	env.WrappedDEK = acme.WrappedDEK
	opEntry.envelope = &env
	if _, err := svc.resolveDEK(ctx, &opEntry, ""); err == nil {
		t.Fatal("the strict unit's DEK unwrapped under the operator key")
	}

	// Restore through the tenant's key round-trips, whole and selective.
	full := newStandaloneNode(t)
	if _, err := newStrictService(t, full, sink, keys).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("full RestoreBackup: %v", err)
	}
	assertSameStore(t, "acme", src.tenants["acme"], full.tenants["acme"])
	assertSameStore(t, "globex", src.tenants["globex"], full.tenants["globex"])
	sel := newStandaloneNode(t)
	if _, err := newStrictService(t, sel, sink, keys).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("selective RestoreBackup: %v", err)
	}
	assertSameStore(t, "acme", src.tenants["acme"], sel.tenants["acme"])

	// A node that does not hold the tenant's key (another key, or none)
	// refuses the unit before any import.
	for name, k := range map[string]strictTenantKeys{
		"no key":    {},
		"other key": {"acme": newTestTenantKey(t, "acme/shamir")},
	} {
		dst := newStandaloneNode(t)
		_, err := newStrictService(t, dst, sink, k).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID})
		var unavailable *BackupTenantKeyUnavailableError
		if !errors.As(err, &unavailable) || unavailable.TenantID != "acme" {
			t.Fatalf("%s: restore = %v, want *BackupTenantKeyUnavailableError for acme", name, err)
		}
		if len(dst.tenants) != 0 || len(dumpStore(t, dst.system)) != 0 {
			t.Fatalf("%s: a refused restore imported a unit", name)
		}
	}
}

// TestStandaloneTenantBackup_PolicyTightenedBeforeTheCut proves a tenant
// unit is sealed under the key its policy names at the capture's fenced
// cut: a tenant made strict after the backup's first policy read, but
// before its data is captured, is held under its own key, never under the
// operator envelope a cached pre-capture read would pick (DS-11434).
func TestStandaloneTenantBackup_PolicyTightenedBeforeTheCut(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	key := newTestTenantKey(t, "acme/shamir")
	var strict atomic.Bool
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		// The policy write lands just before the fence holds writes.
		strict.Store(true)
		src.fence.Lock()
		return src.fence.Unlock, nil
	})
	provider := NewLocalUnitProvider(fence, src.sources, src.audit).WithTenantKeys(func(_ context.Context, id string) (*TenantUnitKey, error) {
		if id == "acme" && strict.Load() {
			return key, nil
		}
		return nil, nil
	})
	sink := newMapSink()
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(provider), WithBackupSink(sink)).(*BackupService)
	for name, opts := range map[string]BackupOptions{"whole": standaloneOpts(t), "tenant": func() BackupOptions {
		o := standaloneOpts(t)
		o.Tenants = []string{"acme"}
		return o
	}()} {
		t.Run(name, func(t *testing.T) {
			strict.Store(false)
			info, err := svc.CreateBackup(ctx, opts)
			if err != nil {
				t.Fatalf("CreateBackup: %v", err)
			}
			entry, err := svc.loadEntry(ctx, info.ID)
			if err != nil {
				t.Fatalf("loadEntry: %v", err)
			}
			_, manifest, err := svc.resolveManifest(ctx, entry, "")
			if err != nil {
				t.Fatalf("resolveManifest: %v", err)
			}
			for _, mu := range manifest.Units {
				if mu.TenantID == "acme" && (mu.KeyHolder != UnitKeyHolderTenant || mu.KeyID != "acme/shamir") {
					t.Fatalf("acme unit key holder = %q/%q; want the tenant key its policy named at the cut", mu.KeyHolder, mu.KeyID)
				}
			}
		})
	}
}

// DS-11434: no request takes a strict tenant's unit to plaintext.
func TestStandaloneTenantBackup_StrictTenantPlaintextRefused(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	keys := strictTenantKeys{"acme": newTestTenantKey(t, "acme/shamir")}
	sink := newMapSink()
	svc := newStrictService(t, src, sink, keys)

	for name, opts := range map[string]BackupOptions{
		"encryption none":    {Destination: "local", Encryption: EncryptionNone},
		"no encryption":      {Destination: "local"},
		"tenant scoped none": {Destination: "local", Encryption: EncryptionNone, Tenants: []string{"acme"}},
	} {
		_, err := svc.CreateBackup(ctx, opts)
		var refused *BackupStrictTenantPlaintextError
		if !errors.As(err, &refused) || refused.TenantID != "acme" {
			t.Fatalf("%s: CreateBackup = %v, want *BackupStrictTenantPlaintextError for acme", name, err)
		}
	}
	// A plaintext request that holds no strict tenant keeps its own error.
	var required *BackupEncryptionRequiredError
	if _, err := svc.CreateBackup(ctx, BackupOptions{Destination: "local", Encryption: EncryptionNone, Tenants: []string{"globex"}}); !errors.As(err, &required) {
		t.Fatalf("non-strict plaintext CreateBackup = %v, want *BackupEncryptionRequiredError", err)
	}

	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	for name, ro := range map[string]RestoreOptions{
		"whole":  {BackupID: info.ID, AllowPlaintext: true},
		"tenant": {BackupID: info.ID, AllowPlaintext: true, Tenants: []string{"acme"}},
	} {
		dst := newStandaloneNode(t)
		_, err := newStrictService(t, dst, sink, keys).RestoreBackup(ctx, ro)
		var refused *BackupStrictTenantPlaintextError
		if !errors.As(err, &refused) || refused.TenantID != "acme" {
			t.Fatalf("%s: RestoreBackup = %v, want *BackupStrictTenantPlaintextError for acme", name, err)
		}
		if len(dst.tenants) != 0 {
			t.Fatalf("%s: a refused restore imported a unit", name)
		}
	}
	// A plaintext opt-in on a restore of non-strict units only is not the
	// strict refusal.
	dst := newStandaloneNode(t)
	if _, err := newStrictService(t, dst, sink, keys).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, AllowPlaintext: true, Tenants: []string{"globex"}}); err != nil {
		t.Fatalf("non-strict RestoreBackup with AllowPlaintext: %v", err)
	}
}

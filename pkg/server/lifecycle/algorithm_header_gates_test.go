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
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const headerGateKeyRef = "acme"

// headerGateKeyDir returns a key directory holding one key file, named after
// the tenant the tests wrap for.
func headerGateKeyDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, headerGateKeyRef), bytes.Repeat([]byte{0x42}, 32), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	return dir
}

// headerInactive reports whether err is the refusal of a wrap before the
// feature is active, as itself: nothing around it may class it otherwise.
func headerInactive(err error) bool {
	inactive, ok := err.(*feature.NotActiveError)
	return ok && inactive.Feature == featuregate.KeyWrapAlgorithmHeader
}

// oneTenantStore resolves every tenant to one store.
type oneTenantStore struct{ kv kvstore.KVStore }

func (r oneTenantStore) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return r.kv, nil
}

var _ tenant.StoreResolver = oneTenantStore{}

// TestAlgorithmHeaderGates_StandaloneGatesNothing: a node that is its whole
// cluster has no member that could not read the new form, so its services keep
// the registry they were given, or their own.
func TestAlgorithmHeaderGates_StandaloneGatesNothing(t *testing.T) {
	standalone := struct{ service.Host }{}
	if keyWrapAlgorithmHeaderRequired(standalone) != nil {
		t.Fatal("a standalone host got an activation check")
	}
	injected := keywrap.NewRegistry()
	for name, want := range map[string]keywrap.Registry{"none": nil, "injected": injected} {
		got, release := keyWrapRegistryFor(standalone, want, headerGateKeyDir(t))
		if got != want {
			t.Errorf("%s: a standalone host got registry %v, want its own", name, got)
		}
		if err := release(); err != nil {
			t.Errorf("%s: release: %v", name, err)
		}
	}
}

// TestAlgorithmHeaderGates_ClusteredWaitsForFeature: on a clustered node the
// tenant DEK keyring and the software provider refuse to wrap until the
// cluster has activated the feature, and wrap from then on with no restart.
func TestAlgorithmHeaderGates_ClusteredWaitsForFeature(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), headerGateKeyRef)
	host := gatedHost{enabled: map[feature.Feature]bool{}}
	registry, release := keyWrapRegistryFor(host, nil, headerGateKeyDir(t))
	t.Cleanup(func() { _ = release() })

	store := kvstore.NewMemoryKVStore()
	svc, err := buildDEKService(oneTenantStore{kv: store}, Infra{}, registry)
	if err != nil {
		t.Fatalf("buildDEKService: %v", err)
	}
	keyring := svc.(*service.DEKService)
	if _, err := keyring.Encrypt(ctx, headerGateKeyRef, "", []byte("v"), nil); !headerInactive(err) {
		t.Fatalf("Encrypt before activation = %v (%T), want *feature.NotActiveError itself", err, err)
	}

	host.enabled[featuregate.KeyWrapAlgorithmHeader] = true
	if _, err := keyring.Encrypt(ctx, headerGateKeyRef, "", []byte("v"), nil); err != nil {
		t.Fatalf("Encrypt after activation: %v", err)
	}
}

// gatedInfraHost is gatedHost as the host a node's Infra carries.
type gatedInfraHost struct {
	service.AdminHost
	gate gatedHost
}

func (h gatedInfraHost) FeatureEnabled(shardID uint64, f feature.Feature) bool {
	return h.gate.FeatureEnabled(shardID, f)
}

// TestDEKAlgorithmHeaderGate_ClusteredWaitsForFeature: on a clustered node the
// tenant DEK service makes no key version and no ciphertext until the cluster
// has activated dek-algorithm-header; reads, and the calls that end a key's
// use, work either way, and a standalone node waits for nothing.
func TestDEKAlgorithmHeaderGate_ClusteredWaitsForFeature(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), headerGateKeyRef)
	registry, err := keywrap.NewDefaultRegistry(headerGateKeyDir(t))
	if err != nil {
		t.Fatalf("NewDefaultRegistry: %v", err)
	}
	store := oneTenantStore{kv: kvstore.NewMemoryKVStore()}
	keyringOn := func(host service.AdminHost) *service.DEKService {
		t.Helper()
		svc, err := buildDEKService(store, Infra{Host: host}, registry)
		if err != nil {
			t.Fatalf("buildDEKService: %v", err)
		}
		return svc.(*service.DEKService)
	}
	enabled := map[feature.Feature]bool{}
	standalone, clustered := keyringOn(struct{ service.AdminHost }{}), keyringOn(gatedInfraHost{gate: gatedHost{enabled: enabled}})
	const tenantID, key = headerGateKeyRef, "orders"
	seal := func(s *service.DEKService, keyName string) []byte {
		t.Helper()
		sealed, err := s.Encrypt(ctx, tenantID, keyName, []byte("v"), nil)
		if err != nil {
			t.Fatalf("Encrypt under %q: %v", keyName, err)
		}
		return sealed.Ciphertext
	}
	errOf := func(_ any, err error) error { return err }

	def := seal(standalone, "")
	for op, err := range map[string]error{
		"create": errOf(standalone.CreateKey(ctx, tenantID, key)),
		"rotate": errOf(standalone.Rotate(ctx, tenantID, "")),
	} {
		if err != nil {
			t.Fatalf("%s on a standalone node: %v", op, err)
		}
	}
	named := seal(standalone, key)

	writes := func() map[string]error {
		return map[string]error{
			"encrypt":       errOf(clustered.Encrypt(ctx, tenantID, "", []byte("v"), nil)),
			"encrypt named": errOf(clustered.Encrypt(ctx, tenantID, key, []byte("v"), nil)),
			"rewrap":        errOf(clustered.Rewrap(ctx, tenantID, def, nil)),
			"rotate":        errOf(clustered.Rotate(ctx, tenantID, "")),
			"rotate named":  errOf(clustered.Rotate(ctx, tenantID, key)),
			"create":        errOf(clustered.CreateKey(ctx, tenantID, "invoices")),
			"rewrap key":    errOf(clustered.RewrapKey(ctx, tenantID, "", 1)),
		}
	}
	for op, err := range writes() {
		if inactive, ok := err.(*feature.NotActiveError); !ok || inactive.Feature != featuregate.DEKAlgorithmHeader {
			t.Errorf("%s before activation = %v (%T), want *feature.NotActiveError itself", op, err, err)
		}
	}
	for op, err := range map[string]error{
		"decrypt":       errOf(clustered.Decrypt(ctx, tenantID, "", def, nil)),
		"decrypt named": errOf(clustered.Decrypt(ctx, tenantID, key, named, nil)),
		"status":        errOf(clustered.Status(ctx, tenantID, "")),
		"list":          errOf(clustered.ListKeys(ctx, tenantID)),
	} {
		if err != nil {
			t.Errorf("%s before activation: %v", op, err)
		}
	}

	enabled[featuregate.DEKAlgorithmHeader] = true
	for op, err := range writes() {
		if err != nil {
			t.Errorf("%s after activation: %v", op, err)
		}
	}
	enabled[featuregate.DEKAlgorithmHeader] = false
	if _, err := clustered.Retire(ctx, tenantID, 1); err != nil {
		t.Errorf("retire while inactive: %v", err)
	}
	if _, err := clustered.DestroyKey(ctx, tenantID, key); err != nil {
		t.Errorf("destroy while inactive: %v", err)
	}
}

// TestSoftwareWrap_RefusedBeforeFeatureActive: whoever registered the software
// provider, it wraps nothing before the feature is active and still unwraps
// what a member wrapped after.
func TestSoftwareWrap_RefusedBeforeFeatureActive(t *testing.T) {
	ctx := context.Background()
	key := bytes.Repeat([]byte{0x17}, 32)
	composed, err := keywrap.NewDefaultRegistry(headerGateKeyDir(t))
	if err != nil {
		t.Fatalf("NewDefaultRegistry: %v", err)
	}
	for name, injected := range map[string]keywrap.Registry{"the node's own": nil, "a composer's": composed} {
		t.Run(name, func(t *testing.T) {
			host := gatedHost{enabled: map[feature.Feature]bool{}}
			registry, release := keyWrapRegistryFor(host, injected, headerGateKeyDir(t))
			provider, err := keywrap.Lookup(registry, keywrap.SoftwareProviderID)
			if err != nil {
				t.Fatalf("Lookup: %v", err)
			}
			if wrapped, err := provider.Wrap(ctx, headerGateKeyRef, key); !headerInactive(err) || wrapped != nil {
				t.Fatalf("Wrap before activation = %d bytes, %v, want *feature.NotActiveError", len(wrapped), err)
			}

			host.enabled[featuregate.KeyWrapAlgorithmHeader] = true
			wrapped, err := provider.Wrap(ctx, headerGateKeyRef, key)
			if err != nil {
				t.Fatalf("Wrap after activation: %v", err)
			}
			host.enabled[featuregate.KeyWrapAlgorithmHeader] = false
			got, err := provider.Unwrap(ctx, headerGateKeyRef, wrapped)
			if err != nil || !bytes.Equal(got, key) {
				t.Fatalf("Unwrap while inactive = %d bytes, %v, want the key", len(got), err)
			}
			if err := release(); err != nil {
				t.Fatalf("release: %v", err)
			}
		})
	}
}

// TestAlgorithmHeaderGates_OtherProvidersPass: the check holds back only the
// form the software provider writes. A provider of the composer's wraps at any
// time, and what the registry cannot resolve fails as it did.
func TestAlgorithmHeaderGates_OtherProvidersPass(t *testing.T) {
	ctx := context.Background()
	host := gatedHost{enabled: map[feature.Feature]bool{}}
	injected := keywrap.NewRegistry()
	registry, _ := keyWrapRegistryFor(host, injected, "")
	if err := registry.Register("kms", func() (keywrap.Provider, error) { return echoKeyWrapProvider{}, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if _, err := injected.LookupFactory("kms"); err != nil {
		t.Fatalf("a provider registered through the gate is not in the composer's registry: %v", err)
	}
	provider, err := keywrap.Lookup(registry, "kms")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if _, err := provider.Wrap(ctx, "ref", []byte("key")); err != nil {
		t.Fatalf("Wrap by another provider before activation: %v", err)
	}
	var unknown *keywrap.ProviderNotRegisteredError
	if _, err := keywrap.Lookup(registry, "absent"); !errors.As(err, &unknown) {
		t.Fatalf("Lookup(absent) = %v, want *keywrap.ProviderNotRegisteredError", err)
	}
}

// TestAlgorithmHeaderGates_KeyDirectoryRefusals: a clustered node without a key
// directory, or with one it cannot open, is refused as a standalone one is.
func TestAlgorithmHeaderGates_KeyDirectoryRefusals(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), headerGateKeyRef)
	host := gatedHost{enabled: map[feature.Feature]bool{featuregate.KeyWrapAlgorithmHeader: true}}

	registry, _ := keyWrapRegistryFor(host, nil, "")
	svc, err := buildDEKService(oneTenantStore{kv: kvstore.NewMemoryKVStore()}, Infra{}, registry)
	if err != nil {
		t.Fatalf("buildDEKService: %v", err)
	}
	if _, err := svc.(*service.DEKService).Encrypt(ctx, headerGateKeyRef, "", []byte("v"), nil); !errors.Is(err, dek.ErrKeyDirNotConfigured) {
		t.Fatalf("Encrypt without a key directory = %v, want dek.ErrKeyDirNotConfigured", err)
	}

	registry, release := keyWrapRegistryFor(host, nil, filepath.Join(t.TempDir(), "absent"))
	for range 2 {
		var noDir *keywrap.KeyDirectoryError
		if _, err := keywrap.Lookup(registry, keywrap.SoftwareProviderID); !errors.As(err, &noDir) {
			t.Fatalf("Lookup over an absent directory = %v, want *keywrap.KeyDirectoryError", err)
		}
	}
	if err := release(); err != nil {
		t.Fatalf("release with nothing open: %v", err)
	}
}

// shardSnapshots serves one shard to a backup service and counts the reads.
type shardSnapshots struct{ reads int }

func (*shardSnapshots) AvailableShards(context.Context) ([]uint64, error) { return []uint64{1}, nil }

func (s *shardSnapshots) SnapshotShard(context.Context, uint64) ([]byte, error) {
	s.reads++
	return []byte("shard"), nil
}

func (*shardSnapshots) RestoreShard(context.Context, uint64, []byte) error { return nil }

// TestAlgorithmHeaderGates_BackupStandaloneGatesNothing: the backup service of
// a node that is its whole cluster keeps the registry it was given, or its own.
func TestAlgorithmHeaderGates_BackupStandaloneGatesNothing(t *testing.T) {
	standalone := struct{ service.Host }{}
	for name, want := range map[string]keywrap.Registry{"none": nil, "injected": keywrap.NewRegistry()} {
		got, release := backupKeyWrapRegistryFor(standalone, want, headerGateKeyDir(t))
		if got != want {
			t.Errorf("%s: a standalone host got registry %v, want its own", name, got)
		}
		if err := release(); err != nil {
			t.Errorf("%s: release: %v", name, err)
		}
	}
}

// TestAlgorithmHeaderGates_BackupWaitsForFeature: on a clustered node no
// provider wraps the key of an encrypted backup before the cluster can read
// the envelope, whoever supplied it, and no shard is read for one. A plaintext
// backup is taken, and a backup that exists is restored, at any time.
func TestAlgorithmHeaderGates_BackupWaitsForFeature(t *testing.T) {
	ctx := context.Background()
	injected := keywrap.NewRegistry()
	if err := injected.Register("kms", func() (keywrap.Provider, error) { return echoKeyWrapProvider{}, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	for name, tc := range map[string]struct {
		injected   keywrap.Registry
		keyDir     string
		opts       []service.BackupServiceOption
		providerID string
	}{
		"the node's own provider":     {keyDir: headerGateKeyDir(t), providerID: keywrap.SoftwareProviderID},
		"a composer's registry":       {injected: injected, providerID: "kms"},
		"a composer's provider":       {keyDir: headerGateKeyDir(t), opts: []service.BackupServiceOption{service.WithKeyWrapProvider(echoKeyWrapProvider{})}, providerID: "kms"},
		"a provider and no directory": {opts: []service.BackupServiceOption{service.WithKeyWrapProvider(echoKeyWrapProvider{})}, providerID: "kms"},
	} {
		t.Run(name, func(t *testing.T) {
			// The wrapped key's own feature is active: this check stands alone.
			host := gatedHost{enabled: map[feature.Feature]bool{featuregate.KeyWrapAlgorithmHeader: true}}
			registry, release := backupKeyWrapRegistryFor(host, tc.injected, tc.keyDir)
			t.Cleanup(func() { _ = release() })
			shards := &shardSnapshots{}
			svc, err := service.NewBackupService(shards, append([]service.BackupServiceOption{service.WithKeyWrapRegistry(registry)}, tc.opts...)...)
			if err != nil {
				t.Fatalf("NewBackupService: %v", err)
			}
			encrypted := service.BackupOptions{Destination: "/backups/gate", KeyProviderID: tc.providerID, KeyRef: headerGateKeyRef}

			_, err = svc.CreateBackup(ctx, encrypted)
			if inactive, ok := err.(*feature.NotActiveError); !ok || inactive.Feature != featuregate.BackupAlgorithmHeader {
				t.Fatalf("CreateBackup before activation = %v (%T), want *feature.NotActiveError itself", err, err)
			}
			if shards.reads != 0 {
				t.Fatalf("a refused backup read %d shards", shards.reads)
			}
			if _, err := svc.CreateBackup(ctx, service.BackupOptions{Destination: "/backups/gate", Encryption: service.EncryptionNone}); err != nil {
				t.Fatalf("plaintext CreateBackup before activation: %v", err)
			}

			host.enabled[featuregate.BackupAlgorithmHeader] = true
			created, err := svc.CreateBackup(ctx, encrypted)
			if err != nil {
				t.Fatalf("CreateBackup after activation: %v", err)
			}
			host.enabled[featuregate.BackupAlgorithmHeader] = false
			if _, err := svc.RestoreBackup(ctx, service.RestoreOptions{BackupID: created.ID}); err != nil {
				t.Fatalf("RestoreBackup while inactive: %v", err)
			}
		})
	}
}

// TestAlgorithmHeaderGates_BackupWaitsForWrappedKey: the backup envelope's
// feature does not stand in for the wrapped key's.
func TestAlgorithmHeaderGates_BackupWaitsForWrappedKey(t *testing.T) {
	host := gatedHost{enabled: map[feature.Feature]bool{featuregate.BackupAlgorithmHeader: true}}
	registry, release := backupKeyWrapRegistryFor(host, nil, headerGateKeyDir(t))
	t.Cleanup(func() { _ = release() })
	provider, err := keywrap.Lookup(registry, keywrap.SoftwareProviderID)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if _, err := provider.Wrap(context.Background(), headerGateKeyRef, bytes.Repeat([]byte{0x17}, 32)); !headerInactive(err) {
		t.Fatalf("Wrap = %v, want *feature.NotActiveError for the wrapped key", err)
	}
}

// TestAlgorithmHeaderGates_BackupWithoutKeyDirectory: a clustered node with no
// key directory refuses the software provider as a standalone one does.
func TestAlgorithmHeaderGates_BackupWithoutKeyDirectory(t *testing.T) {
	host := gatedHost{enabled: map[feature.Feature]bool{}}
	registry, release := backupKeyWrapRegistryFor(host, nil, "")
	var noDir *service.BackupKeyDirNotConfiguredError
	if _, err := keywrap.Lookup(registry, keywrap.SoftwareProviderID); !errors.As(err, &noDir) {
		t.Fatalf("Lookup without a key directory = %v, want *service.BackupKeyDirNotConfiguredError", err)
	}
	if err := release(); err != nil {
		t.Fatalf("release: %v", err)
	}
}

// echoKeyWrapProvider stands for a composer's own provider.
type echoKeyWrapProvider struct{}

func (echoKeyWrapProvider) ProviderID() string { return "kms" }

func (echoKeyWrapProvider) Wrap(_ context.Context, _ string, dek []byte) ([]byte, error) {
	return bytes.Clone(dek), nil // the caller wipes dek
}

func (echoKeyWrapProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	return bytes.Clone(wrapped), nil
}

// recordingInitBook counts the statements that reach the book behind a gate.
type recordingInitBook struct {
	tenant.BarrierInitBook
	claims, shamirClaims, prepares int
}

func (b *recordingInitBook) ClaimTenantInit(context.Context, string, seal.StrategyID, string, []byte) error {
	b.claims++
	return nil
}

func (b *recordingInitBook) ClaimTenantShamirInit(context.Context, string, *seal.ShamirInitParams, []byte) error {
	b.shamirClaims++
	return nil
}

func (b *recordingInitBook) PrepareTenantInit(string, seal.StrategyID, string, *seal.ShamirInitParams, []byte, time.Time) ([]byte, []byte, error) {
	b.prepares++
	return []byte("statement"), []byte("message"), nil
}

// A cluster in which a member may not read the check value's header yet
// refuses a Shamir statement, at its preparation and at its claim, and takes
// every other one.
func TestGateUnsealCheck_RefusesAShamirStatementBeforeActivation(t *testing.T) {
	ctx := context.Background()
	inner := &recordingInitBook{}
	// Another feature being active does not stand in for this one.
	book := gateUnsealCheck(inner, perNodeBarrierKeysActive)
	prepared := &seal.ShamirInitParams{Threshold: 2}

	refused := func(what string, err error) {
		t.Helper()
		var notActive *feature.NotActiveError
		if !errors.As(err, &notActive) || notActive.Feature != featuregate.UnsealCheckAlgorithmHeader {
			t.Fatalf("%s before activation = %v, want NotActiveError(%s)", what, err, featuregate.UnsealCheckAlgorithmHeader)
		}
	}
	refused("ClaimTenantShamirInit", book.ClaimTenantShamirInit(ctx, "acme", prepared, nil))
	_, _, err := book.PrepareTenantInit("acme", seal.StrategyShamir, "", prepared, nil, time.Time{})
	refused("PrepareTenantInit", err)
	if inner.shamirClaims != 0 || inner.prepares != 0 {
		t.Fatalf("a refused statement reached the book: %+v", inner)
	}

	if err := book.ClaimTenantInit(ctx, "acme", seal.StrategyNone, "", nil); err != nil {
		t.Fatalf("ClaimTenantInit without a check value = %v, want nil", err)
	}
	if _, _, err := book.PrepareTenantInit("acme", seal.StrategyNone, "", nil, nil, time.Time{}); err != nil {
		t.Fatalf("PrepareTenantInit without a check value = %v, want nil", err)
	}
	if inner.claims != 1 || inner.prepares != 1 {
		t.Fatalf("a statement without a check value did not reach the book: %+v", inner)
	}
}

func TestGateUnsealCheck_PassesAShamirStatement(t *testing.T) {
	hosts := map[string]service.Host{
		"active":     gatedHost{enabled: map[feature.Feature]bool{featuregate.UnsealCheckAlgorithmHeader: true}},
		"standalone": newStandaloneHost(),
		"no host":    nil,
	}
	for name, host := range hosts {
		t.Run(name, func(t *testing.T) {
			inner := &recordingInitBook{}
			book := gateUnsealCheck(inner, host)
			prepared := &seal.ShamirInitParams{Threshold: 2}
			if err := book.ClaimTenantShamirInit(context.Background(), "acme", prepared, nil); err != nil {
				t.Fatalf("ClaimTenantShamirInit = %v, want nil", err)
			}
			if _, _, err := book.PrepareTenantInit("acme", seal.StrategyShamir, "", prepared, nil, time.Time{}); err != nil {
				t.Fatalf("PrepareTenantInit = %v, want nil", err)
			}
			if inner.shamirClaims != 1 || inner.prepares != 1 {
				t.Fatalf("the statement did not reach the book: %+v", inner)
			}
		})
	}
}

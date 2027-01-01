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
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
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
	software, err := keywrap.NewSoftwareProvider(headerGateKeyDir(t))
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	t.Cleanup(func() { _ = software.Close() })
	wrapper := keywrap.NewRegistry()
	if err := wrapper.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return &countingKeyWrapProvider{Provider: software}, nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	for name, injected := range map[string]keywrap.Registry{
		"the node's own":              nil,
		"a composer's":                composed,
		"a composer's, in a provider": wrapper,
	} {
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

// TestAlgorithmHeaderGates_SoftwareUnderAnotherID: the built-in provider writes
// the same form under whatever ID a composer registers it.
func TestAlgorithmHeaderGates_SoftwareUnderAnotherID(t *testing.T) {
	software, err := keywrap.NewSoftwareProvider(headerGateKeyDir(t))
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	t.Cleanup(func() { _ = software.Close() })
	injected := keywrap.NewRegistry()
	if err := injected.Register("files", func() (keywrap.Provider, error) {
		return &countingKeyWrapProvider{Provider: software}, nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	registry, _ := keyWrapRegistryFor(gatedHost{enabled: map[feature.Feature]bool{}}, injected, "")
	provider, err := keywrap.Lookup(registry, "files")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if _, err := provider.Wrap(context.Background(), headerGateKeyRef, make([]byte, 32)); !headerInactive(err) {
		t.Fatalf("Wrap before activation = %v, want *feature.NotActiveError", err)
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

// TestAlgorithmHeaderGates_KeyDirectoryTriedAgain: a key directory that could
// not be opened is opened by a later call once it is there, with no restart,
// and stays open from then on.
func TestAlgorithmHeaderGates_KeyDirectoryTriedAgain(t *testing.T) {
	host := gatedHost{enabled: map[feature.Feature]bool{featuregate.KeyWrapAlgorithmHeader: true}}
	dir := filepath.Join(t.TempDir(), "late")
	registry, release := keyWrapRegistryFor(host, nil, dir)
	var noDir *keywrap.KeyDirectoryError
	if _, err := keywrap.Lookup(registry, keywrap.SoftwareProviderID); !errors.As(err, &noDir) {
		t.Fatalf("Lookup over an absent directory = %v, want *keywrap.KeyDirectoryError", err)
	}

	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, headerGateKeyRef), bytes.Repeat([]byte{0x42}, 32), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	var opened [2]keywrap.Provider
	for i := range opened {
		provider, err := keywrap.Lookup(registry, keywrap.SoftwareProviderID)
		if err != nil {
			t.Fatalf("Lookup %d once the directory is there: %v", i, err)
		}
		if _, err := provider.Wrap(context.Background(), headerGateKeyRef, make([]byte, 32)); err != nil {
			t.Fatalf("Wrap %d: %v", i, err)
		}
		opened[i] = provider.(*headerGatedProvider).Provider
	}
	if opened[0] != opened[1] {
		t.Fatal("the second Lookup opened the key directory again")
	}

	if err := release(); err != nil {
		t.Fatalf("release: %v", err)
	}
	var closed *keywrap.ProviderClosedError
	if _, err := opened[0].Wrap(context.Background(), headerGateKeyRef, make([]byte, 32)); !errors.As(err, &closed) {
		t.Fatalf("Wrap after release = %v, want *keywrap.ProviderClosedError", err)
	}
}

// countingKeyWrapProvider stands for a composer's provider around the built-in
// one, which counts what it wraps.
type countingKeyWrapProvider struct {
	keywrap.Provider
	wraps atomic.Int64
}

func (p *countingKeyWrapProvider) Wrap(ctx context.Context, keyRef string, dek []byte) ([]byte, error) {
	p.wraps.Add(1)
	return p.Provider.Wrap(ctx, keyRef, dek)
}

// echoKeyWrapProvider stands for a composer's own provider.
type echoKeyWrapProvider struct{}

func (echoKeyWrapProvider) ProviderID() string { return "kms" }

func (echoKeyWrapProvider) Wrap(_ context.Context, _ string, dek []byte) ([]byte, error) {
	return dek, nil
}

func (echoKeyWrapProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	return wrapped, nil
}

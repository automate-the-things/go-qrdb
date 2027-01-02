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
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

const headerGateKeyRef = "acme"

// headerGateKeyDir returns a key directory holding one key file, named after
// the tenant the tests wrap for.
func headerGateKeyDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "keys")
	writeHeaderGateKey(t, dir)
	return dir
}

// writeHeaderGateKey creates the key directory dir with that key file in it.
func writeHeaderGateKey(t *testing.T, dir string) {
	t.Helper()
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, headerGateKeyRef), bytes.Repeat([]byte{0x42}, 32), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

// wrapOnce resolves the software provider as a service does, once per wrap, and
// wraps a key. It returns the provider and the error of the wrap.
func wrapOnce(t *testing.T, registry keywrap.Registry) (*headerGatedProvider, error) {
	t.Helper()
	provider, err := keywrap.Lookup(registry, keywrap.SoftwareProviderID)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	_, err = provider.Wrap(context.Background(), headerGateKeyRef, make([]byte, 32))
	return provider.(*headerGatedProvider), err
}

// isNoKeyDirectory reports whether err is the refusal of a key directory that
// cannot be opened.
func isNoKeyDirectory(err error) bool {
	var noDir *keywrap.KeyDirectoryError
	return errors.As(err, &noDir)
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

// headerGateHost is a raft host on which every cluster feature is active but
// key-wrap-algorithm-header, which is active once active says so.
type headerGateHost struct {
	*raftbackend.HostAdapter
	active atomic.Bool
}

func (h *headerGateHost) FeatureEnabled(shardID uint64, f feature.Feature) bool {
	if f == featuregate.KeyWrapAlgorithmHeader {
		return h.active.Load()
	}
	return h.HostAdapter.FeatureEnabled(shardID, f)
}

// newHeaderGateHost is a one-replica raft host whose shared shard takes writes.
func newHeaderGateHost(t *testing.T) *headerGateHost {
	t.Helper()
	const addr = "127.0.0.1:63995"
	root := t.TempDir()
	host, err := quicraft.NewHost(quicraftconfig.HostConfig{
		WALDir:        filepath.Join(root, "wal"),
		NodeHostDir:   filepath.Join(root, "nodehost"),
		RaftAddress:   addr,
		ListenAddress: addr,
		DeploymentID:  1,
	}, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = host.Close() })
	createFn := store.NewMVCCCreateFuncWith(nil, store.WithLessor(lease.NewLessor()), store.WithLogs(), store.WithNoSync())
	if err := host.StartShard(map[uint64]string{1: addr}, false, createFn, quicraftconfig.Config{
		ShardID: shard.ShardKV, ReplicaID: 1,
	}); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	adapter := &headerGateHost{HostAdapter: raftbackend.New(host)}
	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := service.NewKVService(adapter, shard.ShardKV).Put(ctx, "ready", []byte("1"))
		cancel()
		if err == nil {
			return adapter
		}
		if time.Now().After(deadline) {
			t.Fatalf("the shard takes no write: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestAlgorithmHeaderGates_ClusteredWaitsForFeature: a clustered node built by
// BuildServices creates no tenant key and no encrypted backup until the cluster
// has activated the feature, and creates both from then on with no restart.
func TestAlgorithmHeaderGates_ClusteredWaitsForFeature(t *testing.T) {
	ctx := context.Background()
	host := newHeaderGateHost(t)
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	node, err := BuildServices(ctx, Infra{
		Host:      host,
		WatchHub:  hub,
		DataDir:   t.TempDir(),
		KeyDir:    headerGateKeyDir(t),
		DEKKeyDir: headerGateKeyDir(t),
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = node.Stop(ctx) })
	if _, err := node.Tenant.CreateTenant(ctx, headerGateKeyRef, headerGateKeyRef, tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	wraps := map[string]func() error{
		"tenant key": func() error {
			_, err := node.DEK.Encrypt(tenant.WithTenantID(ctx, headerGateKeyRef), "", "", []byte("v"), nil)
			return err
		},
		"encrypted backup": func() error {
			_, err := node.Backup.CreateBackup(ctx, service.BackupOptions{
				Destination: "header-gate",
				Encryption:  service.EncryptionAES256,
				KeyRef:      headerGateKeyRef,
				ShardIDs:    []uint64{shard.ShardKV},
			})
			return err
		},
	}
	for name, wrap := range wraps {
		if err := wrap(); !headerInactive(err) {
			t.Errorf("%s before activation = %v (%T), want *feature.NotActiveError itself", name, err, err)
		}
	}
	host.active.Store(true)
	for name, wrap := range wraps {
		if err := wrap(); err != nil {
			t.Errorf("%s after activation: %v", name, err)
		}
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
		if _, err := wrapOnce(t, registry); !isNoKeyDirectory(err) {
			t.Fatalf("Wrap over an absent directory = %v, want *keywrap.KeyDirectoryError", err)
		}
	}
	if err := release(); err != nil {
		t.Fatalf("release with nothing open: %v", err)
	}
}

// TestAlgorithmHeaderGates_ActivationBeforeKeyDirectory: while the feature is
// not active, that is the answer to a wrap, also where the key directory is not
// mounted yet. An unwrap has no such check and opens the directory.
func TestAlgorithmHeaderGates_ActivationBeforeKeyDirectory(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), headerGateKeyRef)
	dir := filepath.Join(t.TempDir(), "late")
	registry, release := keyWrapRegistryFor(gatedHost{enabled: map[feature.Feature]bool{}}, nil, dir)
	t.Cleanup(func() { _ = release() })

	if _, err := wrapOnce(t, registry); !headerInactive(err) {
		t.Fatalf("Wrap before activation over an absent directory = %v (%T), want *feature.NotActiveError itself", err, err)
	}
	svc, err := buildDEKService(oneTenantStore{kv: kvstore.NewMemoryKVStore()}, Infra{}, registry)
	if err != nil {
		t.Fatalf("buildDEKService: %v", err)
	}
	if _, err := svc.(*service.DEKService).Encrypt(ctx, headerGateKeyRef, "", []byte("v"), nil); !headerInactive(err) {
		t.Fatalf("Encrypt before activation over an absent directory = %v (%T), want *feature.NotActiveError itself", err, err)
	}

	member, err := keywrap.NewSoftwareProvider(headerGateKeyDir(t))
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	t.Cleanup(func() { _ = member.Close() })
	key := bytes.Repeat([]byte{0x17}, 32)
	wrapped, err := member.Wrap(ctx, headerGateKeyRef, key)
	if err != nil {
		t.Fatalf("Wrap by another member: %v", err)
	}
	unwrap := func() ([]byte, error) {
		provider, err := keywrap.Lookup(registry, keywrap.SoftwareProviderID)
		if err != nil {
			return nil, err
		}
		return provider.Unwrap(ctx, headerGateKeyRef, wrapped)
	}
	if _, err := unwrap(); !isNoKeyDirectory(err) {
		t.Fatalf("Unwrap over an absent directory = %v, want *keywrap.KeyDirectoryError", err)
	}
	writeHeaderGateKey(t, dir)
	if got, err := unwrap(); err != nil || !bytes.Equal(got, key) {
		t.Fatalf("Unwrap once the directory is there = %d bytes, %v, want the key", len(got), err)
	}
}

// TestAlgorithmHeaderGates_KeyDirectoryTriedAgain: a key directory that could
// not be opened is opened by a later call once it is there, with no restart,
// and stays open from then on.
func TestAlgorithmHeaderGates_KeyDirectoryTriedAgain(t *testing.T) {
	host := gatedHost{enabled: map[feature.Feature]bool{featuregate.KeyWrapAlgorithmHeader: true}}
	dir := filepath.Join(t.TempDir(), "late")
	registry, release := keyWrapRegistryFor(host, nil, dir)
	if _, err := wrapOnce(t, registry); !isNoKeyDirectory(err) {
		t.Fatalf("Wrap over an absent directory = %v, want *keywrap.KeyDirectoryError", err)
	}

	writeHeaderGateKey(t, dir)
	var opened [2]keywrap.Provider
	for i := range opened {
		provider, err := wrapOnce(t, registry)
		if err != nil {
			t.Fatalf("Wrap %d once the directory is there: %v", i, err)
		}
		if opened[i], err = provider.open(); err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
	}
	if opened[0] != opened[1] {
		t.Fatal("the second call opened the key directory again")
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

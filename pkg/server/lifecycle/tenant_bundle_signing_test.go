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
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

const (
	bundleKeyFile   = "bundle.key"
	bundleTrustFile = "bundle.pub"
	bundleKEKFile   = "export.kek"
)

// bundleKeyDir returns a key directory with the two keys of a bundle signer,
// their public halves as the trust set, and the key an export is wrapped
// under. It returns the classical signing key's PKCS#8 bytes too.
func bundleKeyDir(t *testing.T) (dir string, keyDER []byte) {
	t.Helper()
	dir = t.TempDir()
	_, classical, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	postQuantum, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	var signing, trust []byte
	for _, k := range []struct {
		algorithm string
		key       crypto.Signer
	}{{"ed25519", classical}, {"ml-dsa-65", postQuantum}} {
		headers := map[string]string{"Algorithm": k.algorithm}
		private, err := x509.MarshalPKCS8PrivateKey(k.key)
		if err != nil {
			t.Fatalf("MarshalPKCS8PrivateKey: %v", err)
		}
		public, err := x509.MarshalPKIXPublicKey(k.key.Public())
		if err != nil {
			t.Fatalf("MarshalPKIXPublicKey: %v", err)
		}
		signing = append(signing, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Headers: headers, Bytes: private})...)
		trust = append(trust, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Headers: headers, Bytes: public})...)
		if keyDER == nil {
			keyDER = private
		}
	}
	writeBundleFile(t, dir, bundleKeyFile, signing)
	writeBundleFile(t, dir, bundleTrustFile, trust)
	writeBundleFile(t, dir, bundleKEKFile, bytes.Repeat([]byte{0x5A}, 32))
	return dir, keyDER
}

func writeBundleFile(t *testing.T, dir, name string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

// bundleInfra returns the infra of a standalone node with its own barrier
// registry, on which a tenant may take every isolation rung. It names no
// bundle key.
func bundleInfra(t *testing.T) Infra {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	stg := memory.NewStorage()
	opts := []engine.MVCCOption{engine.WithMVCCWatchHub(hub), engine.WithMVCCLogs(vlog.NewChain())}
	if ts, err := timeseries.New(stg); err == nil {
		opts = append(opts, engine.WithMVCCTimeSeries(ts))
	} else if !timeSeriesNotCompiled(err) {
		t.Fatalf("timeseries.New: %v", err)
	}
	eng, err := engine.NewMVCCEngine(stg, opts...)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	barrier := sealtest.UnsealedBarrier(t)
	registry, _, _ := sealtest.PooledRegistry(t, barrier)
	creds, err := credentials.NewCredentialService(&credentials.Config{Strategy: "barrier"}, barrier, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewCredentialService: %v", err)
	}
	return Infra{
		Host:               host,
		WatchHub:           hub,
		DataDir:            t.TempDir(),
		SealBarrier:        barrier,
		BarrierRegistry:    registry,
		CredentialCoreSvc:  creds,
		ClusterTrustDomain: "cluster.example.com",
		Logger:             slog.New(slog.DiscardHandler),
		DefaultTenantEntitlements: &quota.Entitlements{
			AllowedIsolationModes: []string{quota.IsolationModePrefix, quota.IsolationModeRaft},
			AllowDedicatedRaft:    true,
			AllowedVolumePools:    []string{"default"},
		},
	}
}

// timeSeriesNotCompiled reports a build without the time-series engine.
func timeSeriesNotCompiled(err error) bool {
	var notCompiled *timeseries.NotCompiledError
	return errors.As(err, &notCompiled)
}

// signingInfra is bundleInfra with the bundle keys of dir.
func signingInfra(t *testing.T, dir string) Infra {
	t.Helper()
	infra := bundleInfra(t)
	infra.KeyDir = dir
	infra.TenantBundleSigningKey = bundleKeyFile
	infra.TenantBundleTrust = []string{bundleTrustFile}
	return infra
}

func buildBundleNode(t *testing.T, infra Infra) *Node {
	t.Helper()
	n, err := BuildServices(t.Context(), infra)
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// bundleBackup returns the node's backup service, which signs and verifies
// tenant bundles.
func bundleBackup(t *testing.T, n *Node) *service.BackupService {
	t.Helper()
	svc, ok := n.Backup.(*service.BackupService)
	if !ok {
		t.Fatalf("Node.Backup = %T, want *service.BackupService", n.Backup)
	}
	return svc
}

func bundleCSR(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "admin"}}, key)
	if err != nil {
		t.Fatalf("CreateCertificateRequest: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})
}

// TestBuildServices_TenantBundleSigning_Loaded: a node started with a signing
// key and a trust set holds a ready transfer store. A tenant exported from one
// such node is imported by another with its database and its content.
func TestBuildServices_TenantBundleSigning_Loaded(t *testing.T) {
	ctx := t.Context()
	dir, _ := bundleKeyDir(t)
	source, target := buildBundleNode(t, signingInfra(t, dir)), buildBundleNode(t, signingInfra(t, dir))
	from, err := source.tenantTransferStore()
	if err != nil {
		t.Fatalf("tenantTransferStore: %v", err)
	}
	to, err := target.tenantTransferStore()
	if err != nil {
		t.Fatalf("tenantTransferStore: %v", err)
	}

	if _, err := source.Tenant.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	tctx := tenant.WithTenantID(ctx, "acme")
	if _, err := source.dbManager.CreateForTenant(tctx, database.DatabaseConfig{Name: "orders"}); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	kv, err := from.Views.KVService("acme", "orders")
	if err != nil {
		t.Fatalf("KVService: %v", err)
	}
	if err := kv.Put(tctx, "order/1", []byte("open")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	exported, err := bundleBackup(t, source).ExportTenant(ctx, from, service.ExportTenantOptions{
		TenantID: "acme", TenantName: "Acme", Isolation: tenant.IsolationPrefix, KeyRef: bundleKEKFile,
	})
	if _, tsErr := timeseries.New(memory.NewStorage()); timeSeriesNotCompiled(tsErr) {
		// Without the engine the node cannot tell that the database holds
		// no time series, so the export is refused rather than incomplete.
		if err == nil {
			t.Fatal("ExportTenant on a build without time series succeeded")
		}
		return
	}
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	if !slices.Contains(exported.Databases, "orders") {
		t.Fatalf("exported databases = %v, want orders among them", exported.Databases)
	}
	imported, err := bundleBackup(t, target).ImportTenant(ctx, to, service.ImportTenantOptions{
		Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix,
		FirstAdmin: &service.OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: bundleCSR(t)},
	})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if !slices.Equal(imported.Databases, exported.Databases) {
		t.Fatalf("imported databases = %v, want %v", imported.Databases, exported.Databases)
	}
	kv, err = to.Views.KVService("acme", "orders")
	if err != nil {
		t.Fatalf("KVService after the import: %v", err)
	}
	if got, err := kv.Get(tctx, "order/1"); err != nil || string(got) != "open" {
		t.Fatalf("Get after the import = %q, %v; want open", got, err)
	}
}

// TestBuildServices_TenantBundleSigning_RaftTenantRefusedByName: the stores of
// a tenant on Raft groups of its own are not among what BuildServices holds.
// Its export is refused, naming the backend, and leaves nothing out silently.
func TestBuildServices_TenantBundleSigning_RaftTenantRefusedByName(t *testing.T) {
	ctx := t.Context()
	dir, _ := bundleKeyDir(t)
	infra := signingInfra(t, dir)
	n := buildBundleNode(t, infra)
	store, err := n.tenantTransferStore()
	if err != nil {
		t.Fatalf("tenantTransferStore: %v", err)
	}
	if _, err := n.Tenant.CreateTenant(ctx, "vault", "vault", tenant.IsolationRaft, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := infra.BarrierRegistry.InitializeTenant(ctx, "vault", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	// The tenant's home is attached after BuildServices: until then it is
	// unavailable, which is not "no home".
	if _, err := store.Views.KVService("vault", "orders"); !errors.Is(err, tenant.ErrTenantHomeNotAttached) || !strings.Contains(err.Error(), `"vault"`) {
		t.Fatalf("KVService before the attach = %v, want tenant.ErrTenantHomeNotAttached naming the tenant", err)
	}
	if kv, err := store.Home(ctx, "vault"); !errors.Is(err, tenant.ErrTenantHomeNotAttached) || kv != nil {
		t.Fatalf("Home before the attach = %v, %v; want tenant.ErrTenantHomeNotAttached", kv, err)
	}

	n.homeBackend = database.BackendMemory
	if !AttachLocalTenantHomes(n, infra.BarrierRegistry, nil) {
		t.Fatal("AttachLocalTenantHomes = false, want true")
	}
	if _, err := n.dbManager.CreateForTenant(tenant.WithTenantID(ctx, "vault"), database.DatabaseConfig{Name: "orders"}); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	var unavailable *service.IsolationBackendUnavailableError
	if _, err := store.Views.KVService("vault", "orders"); !errors.As(err, &unavailable) {
		t.Fatalf("KVService of a raft tenant = %v, want *service.IsolationBackendUnavailableError", err)
	}
	exported, err := bundleBackup(t, n).ExportTenant(ctx, store, service.ExportTenantOptions{
		TenantID: "vault", TenantName: "vault", Isolation: tenant.IsolationRaft, KeyRef: bundleKEKFile,
	})
	if !errors.As(err, &unavailable) || exported != nil {
		t.Fatalf("ExportTenant of a raft tenant = %v, %v; want *service.IsolationBackendUnavailableError", exported, err)
	}
}

// TestBuildServices_TenantBundleSigning_Unconfigured: a node with neither flag
// starts as before, and whoever asks for its transfer store gets a typed
// error.
func TestBuildServices_TenantBundleSigning_Unconfigured(t *testing.T) {
	infra := bundleInfra(t)
	infra.KeyDir, _ = bundleKeyDir(t)
	n := buildBundleNode(t, infra)
	store, err := n.tenantTransferStore()
	var required *service.TenantExportSigningKeyRequiredError
	if store != nil || !errors.As(err, &required) {
		t.Fatalf("tenantTransferStore = %v, %v; want *service.TenantExportSigningKeyRequiredError", store != nil, err)
	}
	if _, err := bundleBackup(t, n).ExportTenant(t.Context(), store, service.ExportTenantOptions{
		TenantID: "acme", KeyRef: bundleKEKFile,
	}); !errors.As(err, &required) {
		t.Fatalf("ExportTenant = %v, want *service.TenantExportSigningKeyRequiredError", err)
	}
}

// TestResolveCryptoOptions_TenantBundleSigning: the server option reaches the
// composers with its own copy of the trust list.
func TestResolveCryptoOptions_TenantBundleSigning(t *testing.T) {
	trust := []string{"a.pub", "b.pub"}
	crypto := server.ResolveCryptoOptions(server.WithTenantBundleSigning(bundleKeyFile, trust))
	trust[0] = "changed.pub"
	if crypto.TenantBundleSigningKey != bundleKeyFile || !slices.Equal(crypto.TenantBundleTrust, []string{"a.pub", "b.pub"}) {
		t.Fatalf("ResolveCryptoOptions = %q, %v; want the key and trust files of the option", crypto.TenantBundleSigningKey, crypto.TenantBundleTrust)
	}
}

// TestBuildServices_TenantBundleSigning_BadKeyRefused: a node given a bundle
// key file it cannot load does not start. The error names the flag and the
// path, and holds nothing of the file.
func TestBuildServices_TenantBundleSigning_BadKeyRefused(t *testing.T) {
	dir, keyDER := bundleKeyDir(t)
	const secret = "hunter2-not-a-pem-block"
	writeBundleFile(t, dir, "text.key", []byte(secret))
	broken := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER[:len(keyDER)-4]})
	writeBundleFile(t, dir, "broken.key", broken)
	keyLine := strings.Split(string(broken), "\n")[1]

	signing := []string{bundleTrustFile}
	for name, tc := range map[string]struct {
		key, flag, file string
		trust           []string
	}{
		"key absent":             {key: "absent.key", trust: signing, flag: tenantBundleSigningKeyFlag, file: "absent.key"},
		"key not PEM":            {key: "text.key", trust: signing, flag: tenantBundleSigningKeyFlag, file: "text.key"},
		"key truncated":          {key: "broken.key", trust: signing, flag: tenantBundleSigningKeyFlag, file: "broken.key"},
		"key is a public key":    {key: bundleTrustFile, trust: signing, flag: tenantBundleSigningKeyFlag, file: bundleTrustFile},
		"trust absent":           {key: bundleKeyFile, trust: []string{bundleTrustFile, "absent.pub"}, flag: tenantBundleTrustFlag, file: "absent.pub"},
		"trust is a private key": {key: bundleKeyFile, trust: []string{bundleKeyFile}, flag: tenantBundleTrustFlag, file: bundleKeyFile},
	} {
		t.Run(name, func(t *testing.T) {
			infra := bundleInfra(t)
			infra.KeyDir, infra.TenantBundleSigningKey, infra.TenantBundleTrust = dir, tc.key, tc.trust
			n, err := BuildServices(t.Context(), infra)
			if n != nil {
				_ = n.Stop(context.Background())
				t.Fatal("the node started")
			}
			var keyErr *service.TenantBundleKeyError
			var flagErr *tenantBundleFlagError
			if !errors.As(err, &keyErr) || !errors.As(err, &flagErr) {
				t.Fatalf("BuildServices = %v, want *tenantBundleFlagError over *service.TenantBundleKeyError", err)
			}
			msg := err.Error()
			if !strings.Contains(msg, tc.flag+" ") || !strings.Contains(msg, filepath.Join(dir, tc.file)) {
				t.Errorf("error %q does not name %s and %s", msg, tc.flag, filepath.Join(dir, tc.file))
			}
			for _, content := range []string{secret, keyLine, string(keyDER)} {
				if strings.Contains(msg, content) {
					t.Errorf("error %q holds content of a key file", msg)
				}
			}
		})
	}

	t.Run("no key directory", func(t *testing.T) {
		infra := signingInfra(t, "")
		_, err := BuildServices(t.Context(), infra)
		var noDir *service.BackupKeyDirNotConfiguredError
		if !errors.As(err, &noDir) || !strings.Contains(err.Error(), tenantBundleSigningKeyFlag) {
			t.Fatalf("BuildServices = %v, want *service.BackupKeyDirNotConfiguredError naming the flag", err)
		}
	})
}

// TestBuildServices_TenantBundleSigning_HalfConfiguredRefused: one flag
// without the other does not start the node, and the error names both.
func TestBuildServices_TenantBundleSigning_HalfConfiguredRefused(t *testing.T) {
	dir, _ := bundleKeyDir(t)
	for name, tc := range map[string]struct {
		key   string
		trust []string
		want  tenantBundleFlagMissingError
	}{
		"key alone":   {key: bundleKeyFile, want: tenantBundleFlagMissingError{set: tenantBundleSigningKeyFlag, missing: tenantBundleTrustFlag}},
		"trust alone": {trust: []string{bundleTrustFile}, want: tenantBundleFlagMissingError{set: tenantBundleTrustFlag, missing: tenantBundleSigningKeyFlag}},
	} {
		t.Run(name, func(t *testing.T) {
			infra := bundleInfra(t)
			infra.KeyDir, infra.TenantBundleSigningKey, infra.TenantBundleTrust = dir, tc.key, tc.trust
			_, err := BuildServices(t.Context(), infra)
			var missing *tenantBundleFlagMissingError
			if !errors.As(err, &missing) || *missing != tc.want {
				t.Fatalf("BuildServices = %v, want %v", err, &tc.want)
			}
			if msg := err.Error(); !strings.Contains(msg, tc.want.set) || !strings.Contains(msg, tc.want.missing) {
				t.Errorf("error %q does not name both flags", msg)
			}
		})
	}
}

// unfencedTenants is a tenant service without provision fences.
type unfencedTenants struct{ tenant.TenantServicer }

func TestBuildTenantTransfer_RefusesUnfencedTenants(t *testing.T) {
	_, err := (&Node{Tenant: unfencedTenants{}}).buildTenantTransfer(Infra{}, nil, nil)
	var refused *tenantTransferTenantsError
	if !errors.As(err, &refused) || !strings.Contains(err.Error(), "provision fences") {
		t.Fatalf("buildTenantTransfer = %v, want *tenantTransferTenantsError", err)
	}
}

// catalogHomeResolver is a database.CatalogHomes with one home, or with an
// error for every tenant.
type catalogHomeResolver struct {
	homeRouterResolver
	home  string
	store kvstore.KVStore
	err   error
}

func (r *catalogHomeResolver) InHome(_ context.Context, tenantID string) (bool, error) {
	return tenantID == r.home, nil
}

func (r *catalogHomeResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return r.store, r.err
}

// readOnlyHome is a home store without atomic writes.
type readOnlyHome struct{ kvstore.KVStore }

// TestNode_TenantHomeKV_StandaloneHome: the raw KV of a standalone node's
// tenant home reads and writes the home store, reports an absent key as such,
// and refuses the listing it cannot give whole.
func TestNode_TenantHomeKV_StandaloneHome(t *testing.T) {
	ctx := t.Context()
	reg := newHomeRegistry(t)
	if err := registerHomeTenant(t, reg, "vault").Barrier().Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	router := &homeRouterResolver{}
	if !AttachLocalTenantHomes(&Node{StoreResolver: router, homeBackend: database.BackendMemory}, reg, nil) {
		t.Fatal("AttachLocalTenantHomes = false, want true")
	}
	homes, ok := router.src.(*tenant.LocalHomes)
	if !ok {
		t.Fatalf("attached source = %T, want *tenant.LocalHomes", router.src)
	}
	store, err := homes.HomeStore(ctx, "vault")
	if err != nil {
		t.Fatalf("HomeStore: %v", err)
	}
	resolver := &catalogHomeResolver{home: "vault", store: store}
	n := &Node{StoreResolver: resolver}

	if kv, err := n.tenantHomeKV(ctx, "acme"); kv != nil || err != nil {
		t.Fatalf("tenantHomeKV without a home = %v, %v; want nil, nil", kv, err)
	}
	kv, err := n.tenantHomeKV(ctx, "vault")
	if err != nil {
		t.Fatalf("tenantHomeKV: %v", err)
	}
	guards, ok := kv.(interface{ GuardsEnforced() bool })
	if !ok || !guards.GuardsEnforced() {
		t.Fatal("the home does not enforce write guards")
	}
	var absent *service.KeyNotFoundError
	if _, err := kv.Get(ctx, "stamp"); !errors.As(err, &absent) || absent.Key != "stamp" {
		t.Fatalf("Get(absent) = %v, want *service.KeyNotFoundError", err)
	}
	if err := store.Put(ctx, "stamp", []byte("v1")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := kv.Get(ctx, "stamp"); err != nil || string(got) != "v1" {
		t.Fatalf("Get = %q, %v; want v1", got, err)
	}
	var unsupported *service.CapabilityUnsupportedError
	if _, err := kv.ListAll(ctx, ""); !errors.As(err, &unsupported) || !strings.Contains(err.Error(), "vault") {
		t.Fatalf("ListAll = %v, want *service.CapabilityUnsupportedError naming the tenant", err)
	}

	resolver.store = readOnlyHome{store}
	var notAtomic *database.CatalogStoreNotAtomicError
	if _, err := n.tenantHomeKV(ctx, "vault"); !errors.As(err, &notAtomic) {
		t.Fatalf("tenantHomeKV over a store without atomic writes = %v, want *database.CatalogStoreNotAtomicError", err)
	}
	resolver.err = seal.ErrSealed
	if _, err := n.tenantHomeKV(ctx, "vault"); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("tenantHomeKV of a sealed home = %v, want its error", err)
	}
	if kv, err := (&Node{StoreResolver: plainResolver{}}).tenantHomeKV(ctx, "vault"); kv != nil || err != nil {
		t.Fatalf("tenantHomeKV on a node without homes = %v, %v; want nil, nil", kv, err)
	}
}

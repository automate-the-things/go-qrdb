package lifecycle_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// writeTenantBundleKeys writes a fresh signing key and its public key into
// a new key directory and returns the directory.
func writeTenantBundleKeys(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	signer, err := service.GenerateTenantBundleSigner()
	if err != nil {
		t.Fatalf("GenerateTenantBundleSigner: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "bundle.key"), signer.MarshalSigningKey(), 0o600); err != nil {
		t.Fatalf("write signing key: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "bundle.pub"), signer.PublicKey(), 0o600); err != nil {
		t.Fatalf("write public key: %v", err)
	}
	return dir
}

// exportGhostTenant asks node's backup service to export a tenant that
// does not exist, naming it so the export reaches the signing-key check.
func exportGhostTenant(t *testing.T, node *lifecycle.Node) error {
	t.Helper()
	transfer, ok := node.Backup.(service.TenantTransferServicer)
	if !ok {
		t.Fatalf("Node.Backup %T does not implement service.TenantTransferServicer", node.Backup)
	}
	_, err := transfer.ExportTenantBundle(context.Background(), service.ExportTenantOptions{
		TenantID:   "ghost",
		TenantName: "ghost",
		Isolation:  "namespace",
		KeyRef:     "missing.key",
	})
	if err == nil {
		t.Fatal("ExportTenantBundle of a tenant that does not exist succeeded")
	}
	return err
}

func buildWithSigning(t *testing.T, infra lifecycle.Infra) (*lifecycle.Node, error) {
	t.Helper()
	host := newLocalHost()
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	infra.Host = host
	infra.WatchHub = hub
	infra.DataDir = t.TempDir()
	node, err := lifecycle.BuildServices(context.Background(), infra)
	if err == nil {
		t.Cleanup(func() { _ = node.Stop(context.Background()) })
	}
	return node, err
}

func TestBuildServices_TenantBundleSigning_Loaded(t *testing.T) {
	keyDir := writeTenantBundleKeys(t)
	node, err := buildWithSigning(t, lifecycle.Infra{
		KeyDir:                 keyDir,
		TenantBundleSigningKey: "bundle.key",
		TenantBundleTrust:      []string{"bundle.pub"},
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	var unsigned *service.TenantExportSigningKeyRequiredError
	if err := exportGhostTenant(t, node); errors.As(err, &unsigned) {
		t.Fatalf("export refused for a missing signing key although Infra named one: %v", err)
	}
}

func TestBuildServices_TenantBundleSigning_Unconfigured(t *testing.T) {
	node, err := buildWithSigning(t, lifecycle.Infra{KeyDir: t.TempDir()})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	var unsigned *service.TenantExportSigningKeyRequiredError
	if err := exportGhostTenant(t, node); !errors.As(err, &unsigned) {
		t.Fatalf("err = %v, want *service.TenantExportSigningKeyRequiredError", err)
	}
}

func TestBuildServices_TenantBundleSigning_BadKeyRefused(t *testing.T) {
	keyDir := writeTenantBundleKeys(t)
	cases := map[string]lifecycle.Infra{
		"path as key name":     {KeyDir: keyDir, TenantBundleSigningKey: "../bundle.key"},
		"missing signing key":  {KeyDir: keyDir, TenantBundleSigningKey: "absent.key"},
		"public key as signer": {KeyDir: keyDir, TenantBundleSigningKey: "bundle.pub"},
		"signer as trusted":    {KeyDir: keyDir, TenantBundleTrust: []string{"bundle.key"}},
		"no key directory":     {TenantBundleSigningKey: "bundle.key"},
	}
	for name, infra := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := buildWithSigning(t, infra)
			var bse *lifecycle.BackupServiceError
			if !errors.As(err, &bse) {
				t.Fatalf("err = %v, want *lifecycle.BackupServiceError", err)
			}
		})
	}
}

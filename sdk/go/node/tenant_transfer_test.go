// Copyright (c) 2025 Jeremy Hahn
// SPDX-License-Identifier: AGPL-3.0-or-later OR LicenseRef-Commercial

package node_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// tenantTransferKeys writes, in one directory, the tenant-bundle signing
// key pair and the backup key a bundle is wrapped under.
func tenantTransferKeys(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	signer, err := service.GenerateTenantBundleSigner()
	if err != nil {
		t.Fatalf("GenerateTenantBundleSigner: %v", err)
	}
	kek := make([]byte, 32)
	if _, err := rand.Read(kek); err != nil {
		t.Fatalf("rand: %v", err)
	}
	for name, data := range map[string][]byte{
		"bundle.key": signer.MarshalSigningKey(),
		"bundle.pub": signer.PublicKey(),
		"backup.key": kek,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatalf("WriteFile(%s): %v", name, err)
		}
	}
	return dir
}

// newTenantTransferNode builds an in-memory standalone node, with no
// listener, whose state machine is smType and whose tenant bundles are
// signed and trusted with the keys in keyDir.
func newTenantTransferNode(t *testing.T, keyDir, smType string) *node.Node {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Raft.SMType = smType
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
	n, err := node.NewStandaloneNode(context.Background(), cfg, []server.ServerOption{
		server.WithKeyDir(keyDir),
		server.WithTenantBundleSigning("bundle.key", []string{"bundle.pub"}),
	})
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

// tenantTransferAdmin names a first admin by a fresh CSR.
func tenantTransferAdmin(t *testing.T, username string) *service.OnboardTenantRequest {
	t.Helper()
	_, csrPEM, err := certtest.NewCSR(username)
	if err != nil {
		t.Fatalf("NewCSR: %v", err)
	}
	return &service.OnboardTenantRequest{AdminUsername: username, AdminCSRPEM: csrPEM}
}

// TestNode_TenantExportImportRoundTrip proves a tenant exported from one
// SDK node and imported into another carries the data the SDK's KV client
// wrote to the tenant's database: the export reads, and the import writes,
// the view the data plane serves the database through. It runs on the
// daemon's default state machine (pebble, no revisions) and on mvcc.
func TestNode_TenantExportImportRoundTrip(t *testing.T) {
	for _, sm := range []string{"pebble", "mvcc"} {
		t.Run(sm, func(t *testing.T) {
			keyDir := tenantTransferKeys(t)
			src := newTenantTransferNode(t, keyDir, sm)
			dst := newTenantTransferNode(t, keyDir, sm)
			ctx := context.Background()

			admin := tenantTransferAdmin(t, "acme-admin")
			admin.ID, admin.Name = "acme", "acme"
			if _, err := src.Services().TenantOnboarding.OnboardTenant(ctx, admin); err != nil {
				t.Fatalf("OnboardTenant: %v", err)
			}
			tctx := tenant.WithTenantID(ctx, "acme")
			if _, err := src.Services().Database.CreateForTenant(tctx, database.DatabaseConfig{Name: "orders", Backend: database.BackendMemory}); err != nil {
				t.Fatalf("CreateForTenant: %v", err)
			}
			scoped, err := src.Client().DatabaseScoped("orders")
			if err != nil {
				t.Fatalf("DatabaseScoped: %v", err)
			}
			want := map[string][]byte{"o/1": []byte("first"), "o/2": []byte("second")}
			for k, v := range want {
				if err := scoped.KV().Put(tctx, k, v); err != nil {
					t.Fatalf("Put(%s): %v", k, err)
				}
			}
			// A tenant request that names no database is served from the
			// tenant's default database, which has no catalog record.
			srcDefault, err := src.Server().ServiceRegistry().KVService("acme", "")
			if err != nil {
				t.Fatalf("KVService(acme, default): %v", err)
			}
			if err := srcDefault.Put(tctx, "d/1", []byte("default")); err != nil {
				t.Fatalf("Put(d/1) to the default database: %v", err)
			}

			exported, err := src.Services().Backup.(service.TenantTransferServicer).ExportTenantBundle(ctx, service.ExportTenantOptions{
				TenantID: "acme", KeyRef: "backup.key",
			})
			if err != nil {
				t.Fatalf("ExportTenantBundle: %v", err)
			}
			imported, err := dst.Services().Backup.(service.TenantTransferServicer).ImportTenantBundle(ctx, service.ImportTenantOptions{
				Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: tenantTransferAdmin(t, "acme-admin"),
			})
			if err != nil {
				t.Fatalf("ImportTenantBundle: %v", err)
			}
			if imported.TenantID != "acme" {
				t.Fatalf("imported tenant %q, want acme", imported.TenantID)
			}

			read, err := dst.Client().DatabaseScoped("orders")
			if err != nil {
				t.Fatalf("DatabaseScoped(dst): %v", err)
			}
			for k, v := range want {
				got, err := read.KV().Get(tctx, k)
				if err != nil {
					t.Fatalf("Get(%s) on the destination: %v", k, err)
				}
				if !bytes.Equal(got, v) {
					t.Fatalf("Get(%s) on the destination = %q, want %q", k, got, v)
				}
			}
			dstDefault, err := dst.Server().ServiceRegistry().KVService("acme", "")
			if err != nil {
				t.Fatalf("KVService(acme, default) on the destination: %v", err)
			}
			if got, err := dstDefault.Get(tctx, "d/1"); err != nil || string(got) != "default" {
				t.Fatalf("Get(d/1) from the destination's default database = %q, %v; want \"default\"", got, err)
			}
		})
	}
}

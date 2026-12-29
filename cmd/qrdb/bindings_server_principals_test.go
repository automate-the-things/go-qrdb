//go:build qrdb_embedded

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

package main

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The desktop's embedded server serves the five service principal verbs, each
// on its audit trail, standalone and raft.
func TestEmbeddedServerBinding_ServicePrincipals(t *testing.T) {
	for name, raft := range map[string]bool{"standalone": false, "raft": true} {
		t.Run(name, func(t *testing.T) { testEmbeddedPrincipals(t, raft) })
	}
}

func testEmbeddedPrincipals(t *testing.T, raft bool) {
	esb := newAuditEmbedded(t)
	dataDir := t.TempDir()
	if err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", RaftEnabled: raft, DataDir: dataDir, Audit: &EmbeddedAuditConfig{Enabled: true}}); err != nil {
		t.Fatalf("StartEmbedded: %v", err)
	}
	t.Cleanup(func() { _ = esb.StopEmbedded() })
	client, err := esb.conn.loadClient()
	if err != nil {
		t.Fatal(err)
	}
	principals := client.ServicePrincipals()
	ctx := sdk.ContextWithTenant(context.Background(), "acme")

	created, err := principals.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "billing"})
	if err != nil || !created.Active() || created.TenantID != "acme" {
		t.Fatalf("create = %+v, %v", created, err)
	}
	if _, err := principals.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "billing"}); err == nil {
		t.Error("a second record took the name")
	}
	if got, err := principals.GetServicePrincipal(ctx, created.ID); err != nil || got.ID != created.ID {
		t.Errorf("get = %+v, %v", got, err)
	}
	if got, err := principals.ListServicePrincipals(ctx, &transport.ListServicePrincipalsRequest{}); err != nil || got.Total != 1 {
		t.Errorf("list = %+v, %v", got, err)
	}
	if got, err := principals.GetServicePrincipal(sdk.ContextWithTenant(context.Background(), "globex"), created.ID); err == nil {
		t.Errorf("another tenant read %+v", got)
	}
	if got, err := principals.DisableServicePrincipal(ctx, created.ID); err != nil || got.Active() {
		t.Errorf("disable = %+v, %v", got, err)
	}
	if err := principals.DeleteServicePrincipal(ctx, created.ID); err != nil {
		t.Errorf("delete: %v", err)
	}

	recorded := map[string]bool{}
	for _, ev := range readEmbeddedTrail(t, filepath.Join(dataDir, audit.DefaultTrailFile)) {
		if ev.TenantID == "acme" && ev.Outcome == audit.OutcomeSuccess {
			recorded[ev.Action] = true
		}
	}
	for _, verb := range []string{"create", "read", "list", "disable", "delete"} {
		if !recorded["service_principal."+verb] {
			t.Errorf("no service_principal.%s on the trail: %v", verb, recorded)
		}
	}
}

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

package conformance

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	standaloneserver "github.com/jeremyhahn/go-qrdb/sdk/go/standalone"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func standalonePrincipals(t *testing.T, cfg *standaloneserver.ServerConfig) transport.ServicePrincipalClient {
	t.Helper()
	srv, err := standaloneserver.NewServer(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
	return srv.Client().ServicePrincipals()
}

// The standalone server's client serves the five verbs, each on the server's
// audit trail.
func TestServicePrincipals_StandaloneServer(t *testing.T) {
	trail := filepath.Join(t.TempDir(), "audit.ndjson")
	principals := standalonePrincipals(t, &standaloneserver.ServerConfig{Backend: database.BackendMemory, AuditTrail: trail})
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

	f, err := os.Open(trail)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	recorded := map[string]bool{}
	lines := bufio.NewScanner(f)
	for lines.Scan() {
		var ev audit.AuditEvent
		if err := json.Unmarshal(lines.Bytes(), &ev); err != nil {
			t.Fatal(err)
		}
		if ev.TenantID == "acme" && ev.Outcome == audit.OutcomeSuccess {
			recorded[ev.Action] = true
		}
	}
	if err := lines.Err(); err != nil {
		t.Fatal(err)
	}
	for _, verb := range []string{"create", "read", "list", "disable", "delete"} {
		if !recorded["service_principal."+verb] {
			t.Errorf("no service_principal.%s on the trail: %v", verb, recorded)
		}
	}
}

// A standalone server that keeps no trail refuses the verbs.
func TestServicePrincipals_StandaloneServerWithoutATrail(t *testing.T) {
	principals := standalonePrincipals(t, &standaloneserver.ServerConfig{Backend: database.BackendMemory})
	ctx := sdk.ContextWithTenant(context.Background(), "acme")
	_, createErr := principals.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "billing"})
	_, listErr := principals.ListServicePrincipals(ctx, &transport.ListServicePrincipalsRequest{})
	_, getErr := principals.GetServicePrincipal(ctx, "x")
	_, disableErr := principals.DisableServicePrincipal(ctx, "x")
	for verb, err := range map[string]error{
		"create": createErr, "list": listErr, "get": getErr, "disable": disableErr, "delete": principals.DeleteServicePrincipal(ctx, "x"),
	} {
		var refused *serviceprincipal.AuditRequiredError
		if !errors.As(err, &refused) {
			t.Errorf("%s = %v, want *serviceprincipal.AuditRequiredError", verb, err)
		}
	}
}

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

package mcp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/dbwire/dbwiretest"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// seededEtcdConfig is the etcd configuration the seeded database holds before
// each update; every field differs from the update's.
func seededEtcdConfig() *database.EtcdConfig {
	return &database.EtcdConfig{
		Enabled:             true,
		ListenAddr:          ":2379",
		AdvertiseClientURLs: []string{"https://old.example.com:2379"},
	}
}

// newEtcdDatabase returns a real database service holding a raft-backed
// database with seededEtcdConfig.
func newEtcdDatabase(t *testing.T) service.DatabaseServicer {
	t.Helper()
	svc := newRealDatabaseService(t)
	dbwiretest.Seed(t, svc)
	if _, err := svc.UpdateEtcd(dbwiretest.Name, seededEtcdConfig()); err != nil {
		t.Fatalf("seed etcd config: %v", err)
	}
	return svc
}

// storedEtcd reads the database's etcd configuration back from the service.
func storedEtcd(t *testing.T, svc service.DatabaseServicer) *database.EtcdConfig {
	t.Helper()
	info, err := svc.Get(dbwiretest.Name)
	if err != nil {
		t.Fatal(err)
	}
	return info.Protocol.Etcd
}

// updateEtcdOverMCP calls the update tool and fails the test on a refusal.
func updateEtcdOverMCP(t *testing.T, svc service.DatabaseServicer, args map[string]any) {
	t.Helper()
	args["name"] = dbwiretest.Name
	r, err := handleDatabaseUpdateEtcd(svc)(context.Background(), buildCallToolRequest(t, "qrdb_database_update_etcd", args))
	if err != nil {
		t.Fatal(err)
	}
	if r.IsError {
		t.Fatalf("update refused: %s", resultText(t, r))
	}
}

// The same values sent over MCP and over REST leave the same etcd record,
// the advertised client URLs included.
func TestDatabaseUpdateEtcdTool_StoresTheRecordRESTStores(t *testing.T) {
	want := &database.EtcdConfig{
		Enabled:             true,
		ListenAddr:          ":2479",
		AdvertiseClientURLs: []string{"https://a.example.com:2479", "https://b.example.com:2479"},
	}

	mcpSvc := newEtcdDatabase(t)
	updateEtcdOverMCP(t, mcpSvc, map[string]any{
		"enabled":             true,
		"listen_addr":         ":2479",
		"etcd_advertise_urls": []any{"https://a.example.com:2479", "https://b.example.com:2479"},
	})

	restSvc := newEtcdDatabase(t)
	rec := httptest.NewRecorder()
	rest.NewServer(nil, nil, ":0", rest.WithDatabaseService(restSvc)).Handler().ServeHTTP(rec,
		httptest.NewRequest(http.MethodPatch, "/v1/databases/"+dbwiretest.Name+"/etcd", strings.NewReader(
			`{"enabled":true,"listenAddr":":2479","advertiseClientUrls":["https://a.example.com:2479","https://b.example.com:2479"]}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("REST update: status %d: %s", rec.Code, rec.Body.String())
	}

	if got := storedEtcd(t, restSvc); !reflect.DeepEqual(got, want) {
		t.Errorf("etcd record after the REST update = %+v, want %+v", got, want)
	}
	if got := storedEtcd(t, mcpSvc); !reflect.DeepEqual(got, want) {
		t.Errorf("etcd record after the MCP update = %+v, want %+v", got, want)
	}
}

// The update replaces the whole configuration: an omitted argument takes its
// zero value and never keeps the stored one.
func TestDatabaseUpdateEtcdTool_OmittedArgumentsAreCleared(t *testing.T) {
	svc := newEtcdDatabase(t)
	updateEtcdOverMCP(t, svc, map[string]any{"enabled": true, "listen_addr": ":2379"})
	want := &database.EtcdConfig{Enabled: true, ListenAddr: ":2379"}
	if got := storedEtcd(t, svc); !reflect.DeepEqual(got, want) {
		t.Errorf("etcd record without etcd_advertise_urls = %+v, want %+v", got, want)
	}

	updateEtcdOverMCP(t, svc, map[string]any{})
	if got := storedEtcd(t, svc); !reflect.DeepEqual(got, &database.EtcdConfig{}) {
		t.Errorf("etcd record without any setting = %+v, want it empty and disabled", got)
	}
}

// etcd_advertise_urls must be an array of strings, as on create; a refused
// call changes nothing.
func TestDatabaseUpdateEtcdTool_AdvertiseURLsMustBeStrings(t *testing.T) {
	svc := newEtcdDatabase(t)
	for _, bad := range []any{"https://a.example.com:2379", []any{"https://a.example.com:2379", 1}} {
		_, err := handleDatabaseUpdateEtcd(svc)(context.Background(), buildCallToolRequest(t, "qrdb_database_update_etcd", map[string]any{
			"name": dbwiretest.Name, "enabled": true, "listen_addr": ":2479", "etcd_advertise_urls": bad,
		}))
		var toolErr *ToolError
		var argErr *ToolArgumentError
		if !errors.As(err, &toolErr) || !errors.As(err, &argErr) {
			t.Fatalf("etcd_advertise_urls = %v: err = %v, want a *ToolError holding a *ToolArgumentError", bad, err)
		}
		if toolErr.Tool != "qrdb_database_update_etcd" || argErr.Argument != "etcd_advertise_urls" {
			t.Errorf("etcd_advertise_urls = %v: refusal names tool %q, argument %q", bad, toolErr.Tool, argErr.Argument)
		}
	}
	if got := storedEtcd(t, svc); !reflect.DeepEqual(got, seededEtcdConfig()) {
		t.Errorf("etcd record after refused updates = %+v, want it unchanged", got)
	}
}

// The tool declares the argument under the create tool's name and type, and
// its description says that the update is a replacement.
func TestDatabaseUpdateEtcdTool_Schema(t *testing.T) {
	update, create := toolDatabaseUpdateEtcd(), toolDatabaseCreate()
	property := func(properties map[string]any) any {
		p, ok := properties["etcd_advertise_urls"].(map[string]any)
		if !ok {
			return nil
		}
		return p["type"]
	}
	got, want := property(update.InputSchema.Properties), property(create.InputSchema.Properties)
	if want == nil || got != want {
		t.Errorf("etcd_advertise_urls type: update declares %v, create declares %v", got, want)
	}
	for _, phrase := range []string{"replaces the whole etcd configuration", "omitted"} {
		if !strings.Contains(update.Description, phrase) {
			t.Errorf("description %q does not say %q", update.Description, phrase)
		}
	}
}

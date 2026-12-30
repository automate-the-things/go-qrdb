//go:build qrdb_sql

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

package query

import (
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// Database names are one node-wide catalog, so the catalog knows another
// tenant's database while the registry answers it as missing for this
// tenant. Consulting the catalog first answered a name nobody holds with the
// catalog's not-found and another tenant's name with the registry's -- two
// different errors, which let a caller probe which names other tenants hold.
// With a registry, both must be the registry's answer.
func TestExecute_WithRegistry_ForeignDatabaseAnsweredAsMissing(t *testing.T) {
	reg := &mockRegistry{
		kvServiceFn: func(tenantID, db string) (service.KVServicer, error) {
			if tenantID == "acme" && db == "mine" {
				return newMockKV(), nil
			}
			return nil, &service.DatabaseNotFoundError{TenantID: tenantID, Database: db}
		},
	}
	catalog := &mockDB{getFn: func(name string) (*database.DatabaseInfo, error) {
		switch name {
		case "nosuch":
			return nil, &database.NotFoundError{Name: name}
		case "mine":
			return ownedKV("acme")(name)
		default:
			return ownedKV("globex")(name)
		}
	}}
	svc := NewService(newMockKV(), catalog, WithRegistry(reg))
	ctx := authedContext("acme")

	_, foreignErr := svc.Execute(ctx, "theirs", "SELECT 1")
	_, missingErr := svc.Execute(ctx, "nosuch", "SELECT 1")
	var notFound *service.DatabaseNotFoundError
	if !errors.As(foreignErr, &notFound) || !errors.As(missingErr, &notFound) {
		t.Fatalf("foreign = %T %v, missing = %T %v; want *service.DatabaseNotFoundError for both",
			foreignErr, foreignErr, missingErr, missingErr)
	}
	if reflect.TypeOf(foreignErr) != reflect.TypeOf(missingErr) {
		t.Fatalf("foreign answered %T, missing %T: the difference is an oracle", foreignErr, missingErr)
	}

	// The tenant's own database still resolves.
	if _, err := svc.Execute(ctx, "mine", "SELECT 1"); err != nil {
		t.Fatalf("own database: %v", err)
	}
}

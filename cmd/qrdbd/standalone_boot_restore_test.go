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
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// listingDatabases is a database service whose system tenant holds the named
// databases; ListForTenant is the one method the lister calls.
type listingDatabases struct {
	service.DatabaseServicer
	names []string
	err   error
}

func (d listingDatabases) ListForTenant(ctx context.Context) ([]database.DatabaseInfo, error) {
	if d.err != nil {
		return nil, d.err
	}
	if id := tenant.FromContext(ctx); id != tenantid.System {
		return nil, errors.New("listed for tenant " + id)
	}
	out := make([]database.DatabaseInfo, 0, len(d.names))
	for _, n := range d.names {
		out = append(out, database.DatabaseInfo{Name: n})
	}
	return out, nil
}

// TestSystemDatabaseLister_SortsDedupsAndAlwaysHoldsDefault: the system
// unit's database list names each database once, sorted, the default database
// even when the service does not list it; a list that fails is an error.
func TestSystemDatabaseLister_SortsDedupsAndAlwaysHoldsDefault(t *testing.T) {
	for _, names := range [][]string{
		{"zeta", tenant.DefaultDatabase, "alpha", "zeta"},
		{"zeta", "alpha"},
	} {
		got, err := server.SystemDatabaseLister(listingDatabases{names: names})(context.Background(), tenantid.System)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"alpha", tenant.DefaultDatabase, "zeta"}; !slices.Equal(got, want) {
			t.Fatalf("databases of %v = %v, want %v", names, got, want)
		}
	}
	boom := errors.New("catalog unavailable")
	if _, err := server.SystemDatabaseLister(listingDatabases{err: boom})(context.Background(), tenantid.System); !errors.Is(err, boom) {
		t.Fatalf("lister error = %v, want %v", err, boom)
	}
}

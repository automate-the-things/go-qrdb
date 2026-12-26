// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"google.golang.org/grpc/codes"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	quicapi "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// refusingCatalog refuses its refuseFrom-th Get and every later one with
// cause, as the replicated catalog does while its leader changes. Zero
// refuses none.
type refusingCatalog struct {
	database.Catalog
	refuseFrom int
	cause      error
	gets       int
}

func (c *refusingCatalog) Get(ctx context.Context, tenantID, name string) (database.DatabaseMeta, error) {
	c.gets++
	if c.refuseFrom > 0 && c.gets >= c.refuseFrom {
		return database.DatabaseMeta{}, &database.CatalogReadError{Key: name, Err: c.cause}
	}
	return c.Catalog.Get(ctx, tenantID, name)
}

// newCatalogReadRegistry returns a registry over a manager that holds acme's
// database "orders", with every tenant isolated as isolation says and the
// manager reading its catalog through catalog.
func newCatalogReadRegistry(t *testing.T, isolation tenant.IsolationType, catalog *refusingCatalog) *restServiceRegistry {
	t.Helper()
	dataDir := t.TempDir()
	mgr := databasetest.NewManager(nil, dataDir)
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "orders", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	reg := NewRESTServiceRegistry(newFilledRegistry(), nil, tenantid.System,
		WithRegistryDatabaseManager(mgr),
		WithTenantServicer(&isolationTenantServicer{isolation: isolation}),
	).(*restServiceRegistry)
	// No case below reaches a tenant's host: each is refused before it.
	reg.tenantHosts = &TenantHostRegistry{}
	catalog.Catalog = databasetest.Catalog(dataDir)
	mgr.SetCatalog(catalog)
	return reg
}

var catalogReadIsolations = []tenant.IsolationType{tenant.IsolationPrefix, tenant.IsolationVolume}

// A catalog read refused while the leader changes is that refusal, whichever
// of a resolution's reads it meets: never a missing database, never a view of
// one, and the same answer on every transport.
func TestRESTServiceRegistry_RefusedCatalogReadIsNotAMissingDatabase(t *testing.T) {
	causes := map[string]struct {
		err  error
		grpc codes.Code
		rest int
		quic uint16
	}{
		"leadership transfer": {&service.ReadError{Err: quicraft.ErrTransferInProgress}, codes.Unavailable, http.StatusServiceUnavailable, wire.StatusUnavailable},
		"not leader":          {&service.NotLeaderError{ShardID: 1}, codes.Unavailable, http.StatusServiceUnavailable, wire.StatusUnavailable},
		"timeout":             {&service.ReadError{Err: context.DeadlineExceeded}, codes.DeadlineExceeded, http.StatusGatewayTimeout, wire.StatusDeadlineExceeded},
	}
	for _, isolation := range catalogReadIsolations {
		for name, want := range causes {
			t.Run(string(isolation)+"/"+name, func(t *testing.T) {
				resolve := func(refuseFrom int) error {
					t.Helper()
					catalog := &refusingCatalog{refuseFrom: refuseFrom, cause: want.err}
					kv, err := newCatalogReadRegistry(t, isolation, catalog).KVService("acme", "orders")
					if kv != nil {
						t.Fatalf("read %d refused: got a view of the database", refuseFrom)
					}
					if catalog.gets != refuseFrom {
						t.Fatalf("the catalog was read %d times, want read %d to be the refused one", catalog.gets, refuseFrom)
					}
					return err
				}
				first, second := resolve(1), resolve(2)
				var readErr *database.CatalogReadError
				if !errors.As(second, &readErr) || !errors.Is(second, want.err) {
					t.Fatalf("err = %v, want *database.CatalogReadError wrapping %v", second, want.err)
				}
				if first == nil || first.Error() != second.Error() {
					t.Errorf("the second read's refusal says %q, the first's %q", second, first)
				}
				if got := grpcapi.ServiceErrorCode(second); got != want.grpc {
					t.Errorf("gRPC code = %v, want %v", got, want.grpc)
				}
				if got := rest.ServiceErrorStatus(second); got != want.rest {
					t.Errorf("REST status = %d, want %d", got, want.rest)
				}
				if got := quicapi.ServiceErrorStatus(second); got != want.quic {
					t.Errorf("QUIC status = %d, want %d", got, want.quic)
				}
			})
		}
	}
}

// A database nobody holds and one another tenant holds are both not found, in
// the same words.
func TestRESTServiceRegistry_CatalogWithoutTheTenantsDatabaseIsNotFound(t *testing.T) {
	for _, isolation := range catalogReadIsolations {
		for name, at := range map[string]struct{ tenantID, db string }{
			"missing":          {"acme", "absent"},
			"another tenant's": {"globex", "orders"},
		} {
			t.Run(string(isolation)+"/"+name, func(t *testing.T) {
				kv, err := newCatalogReadRegistry(t, isolation, &refusingCatalog{}).KVService(at.tenantID, at.db)
				if kv != nil {
					t.Fatal("got a view of a database the tenant does not have")
				}
				var notFound *rest.DatabaseNotFoundError
				if !errors.As(err, &notFound) {
					t.Fatalf("err = %v, want *rest.DatabaseNotFoundError", err)
				}
				if *notFound != (rest.DatabaseNotFoundError{TenantID: at.tenantID, Database: at.db}) {
					t.Errorf("err = %+v, want only the names the caller gave", *notFound)
				}
			})
		}
	}
}

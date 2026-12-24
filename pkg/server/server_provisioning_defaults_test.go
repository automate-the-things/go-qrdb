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

package server

import (
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// defaultsStubServicer is a database service that cannot resolve defaults.
type defaultsStubServicer struct {
	service.DatabaseServicer
}

// TestProvisioningDefaults_ResolvesThroughTheDatabaseService: with no manager
// option, the provisioning check still sees the node's database_defaults,
// through the service that performs the create.
func TestProvisioningDefaults_ResolvesThroughTheDatabaseService(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mgr := databasetest.NewManager(logger, t.TempDir(), database.WithDefaults(database.Defaults{Backend: database.BackendRaft}))
	t.Cleanup(func() { _ = mgr.Close() })
	svc := service.NewDatabaseService(mgr)

	if got := provisioningDefaults(svc, nil)(database.DatabaseConfig{Name: "a"}).Backend; got != database.BackendRaft {
		t.Fatalf("resolved backend = %q, want %q from the service's manager defaults", got, database.BackendRaft)
	}
}

// TestProvisioningDefaults_FailsClosedWithoutADefaultsSource: with neither a
// resolving service nor a manager, a create that leaves its backend out is
// checked as a raft create; an explicit backend is left as it is.
func TestProvisioningDefaults_FailsClosedWithoutADefaultsSource(t *testing.T) {
	resolve := provisioningDefaults(defaultsStubServicer{}, nil)

	if got := resolve(database.DatabaseConfig{Name: "a"}).Backend; got != database.BackendRaft {
		t.Fatalf("resolved backend = %q, want %q (fail closed)", got, database.BackendRaft)
	}
	if got := resolve(database.DatabaseConfig{Name: "a", Backend: database.BackendPebble}).Backend; got != database.BackendPebble {
		t.Fatalf("explicit backend resolved to %q, want %q", got, database.BackendPebble)
	}
}

// TestProvisioningDefaults_FallsBackToTheManager: a service that cannot
// resolve defaults defers to the manager option.
func TestProvisioningDefaults_FallsBackToTheManager(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mgr := databasetest.NewManager(logger, t.TempDir(), database.WithDefaults(database.Defaults{Backend: database.BackendPebble}))
	t.Cleanup(func() { _ = mgr.Close() })

	if got := provisioningDefaults(defaultsStubServicer{}, mgr)(database.DatabaseConfig{Name: "a"}).Backend; got != database.BackendPebble {
		t.Fatalf("resolved backend = %q, want %q from the manager defaults", got, database.BackendPebble)
	}
}

// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package servertest builds real pkg/server components for tests outside
// pkg/server, the Go SDK's among them. It must never reach a production
// package (see its production guard test).
package servertest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// HomeRegistry returns the service registry a standalone node serves its
// data plane through: server.New's registry over dbs, with every barrier
// tenant served from its own Pebble home store (server.WithTenantHomes),
// exactly as qrdbd wires it. Every tenant is barrier-isolated (ruling
// 1897), so a non-system tenant's databases resolve only through a home;
// the tenants named here are registered and initialized (so unsealed) in a
// real barrier registry, and their homes live under tb.TempDir(). The homes
// and the registry are closed when tb ends.
func HomeRegistry(tb testing.TB, dbs *server.DatabaseServiceRegistry, tenants ...string) service.Registry {
	tb.Helper()
	reg := barrierRegistry(tb, tenants...)
	root := tb.TempDir()
	dataRoot := func(_ context.Context, tenantID string) (string, error) {
		return filepath.Join(root, tenantID), nil
	}
	logger := discardLogger()
	vectors := server.NewTenantVectors(server.TenantVectorsConfig{Barriers: reg, DataRoot: dataRoot, Logger: logger})
	tb.Cleanup(func() { reportClose(tb, "tenant vectors", vectors.CloseAll()) })
	homes, err := server.NewLocalHomeEngines(server.LocalHomeEnginesConfig{
		Barriers:    reg,
		DataRoot:    dataRoot,
		NodeBackend: database.BackendPebble,
		Vectors:     vectors,
		Logger:      logger,
	})
	must(tb, "NewLocalHomeEngines", err)
	tb.Cleanup(func() { reportClose(tb, "tenant homes", homes.CloseAll()) })
	srv := server.New(config.DefaultConfig(), nil, nil,
		server.WithDatabaseServiceRegistry(dbs),
		server.WithBarrierRegistry(reg),
		server.WithTenantHomes(homes, vectors),
	)
	return srv.ServiceRegistry()
}

// barrierRegistry is a real barrier registry over an initialized system
// barrier, holding tenants each registered and initialized.
func barrierRegistry(tb testing.TB, tenants ...string) *seal.BarrierRegistry {
	tb.Helper()
	ctx := context.Background()
	logger := discardLogger()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("servertest-system-barrier"))
	must(tb, "NewSoftwareStrategy", err)
	system, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "system/root-key"}, strategy)
	must(tb, "NewStorageBarrier", err)
	must(tb, "Initialize system barrier", system.Initialize(ctx, seal.Credentials{}))
	reg, err := seal.NewBarrierRegistry(logger, system)
	must(tb, "NewBarrierRegistry", err)
	tb.Cleanup(func() { reportClose(tb, "barrier registry", reg.Close()) })
	for _, id := range tenants {
		_, err := reg.RegisterTenantDefault(id)
		must(tb, fmt.Sprintf("RegisterTenantDefault(%s)", id), err)
		must(tb, fmt.Sprintf("InitializeTenant(%s)", id), reg.InitializeTenant(ctx, id, seal.Credentials{}))
	}
	return reg
}

// must ends the test when building a component failed.
func must(tb testing.TB, what string, err error) {
	tb.Helper()
	if err != nil {
		tb.Fatalf("servertest: %s: %v", what, err)
	}
}

// reportClose fails the test, without stopping its other cleanups, when
// closing a component failed.
func reportClose(tb testing.TB, what string, err error) {
	tb.Helper()
	if err != nil {
		tb.Errorf("servertest: close %s: %v", what, err)
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

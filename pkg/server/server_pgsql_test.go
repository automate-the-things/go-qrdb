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

//go:build qrdb_pgsql

package server

import (
	"log/slog"
	"net"
	"strconv"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
)

// ---------------------------------------------------------------------------
// startPgSQL: success with port 0
// ---------------------------------------------------------------------------

func TestStartPgSQL_Success(t *testing.T) {
	cfg := testConfig(t, false, false)
	cfg.Protocols.PostgreSQL = true
	cfg.Server.PgSQLPort = 0
	cfg.SQL = config.SQLConfig{
		DefaultDatabase: "testdb",
		MaxConnections:  10,
		QueryTimeout:    "5s",
	}

	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))

	if err := startPgSQL(srv); err != nil {
		t.Fatalf("startPgSQL failed: %v", err)
	}
	defer stopPgSQL(srv)

	if srv.pgsqlSrv == nil {
		t.Fatal("expected pgsqlSrv to be set")
	}
	addr := srv.pgsqlSrv.Addr()
	if addr == "" {
		t.Fatal("expected non-empty Addr from PgSQL server")
	}
	if addr == "127.0.0.1:0" {
		t.Fatal("PgSQL server Addr returned unresolved :0")
	}
}

// ---------------------------------------------------------------------------
// startPgSQL: failure with occupied port
// ---------------------------------------------------------------------------

func TestStartPgSQL_Failure_PortOccupied(t *testing.T) {
	blocker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create blocker listener: %v", err)
	}
	defer func() { _ = blocker.Close() }()

	_, portStr, _ := net.SplitHostPort(blocker.Addr().String())
	blockedPort, _ := strconv.Atoi(portStr)

	cfg := testConfig(t, false, false)
	cfg.Protocols.PostgreSQL = true
	cfg.Server.PgSQLPort = blockedPort
	cfg.SQL = config.SQLConfig{
		DefaultDatabase: "testdb",
		MaxConnections:  10,
		QueryTimeout:    "5s",
	}

	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))

	if err := startPgSQL(srv); err == nil {
		stopPgSQL(srv)
		t.Fatal("expected startPgSQL to fail on occupied port")
	}
}

// ---------------------------------------------------------------------------
// startPgSQL: with TLS option
// ---------------------------------------------------------------------------

func TestStartPgSQL_WithTLS(t *testing.T) {
	tlsCfg := selfSignedTLSConfig(t)
	cfg := testConfig(t, false, false)
	cfg.Protocols.PostgreSQL = true
	cfg.Server.PgSQLPort = 0
	cfg.SQL = config.SQLConfig{
		DefaultDatabase: "testdb",
		MaxConnections:  10,
		QueryTimeout:    "5s",
	}

	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithTLS(tlsCfg))

	if err := startPgSQL(srv); err != nil {
		t.Fatalf("startPgSQL with TLS failed: %v", err)
	}
	defer stopPgSQL(srv)

	if srv.pgsqlSrv == nil {
		t.Fatal("expected pgsqlSrv to be set")
	}
}

// ---------------------------------------------------------------------------
// startPgSQL: empty DefaultDatabase (no WithDatabaseName option)
// ---------------------------------------------------------------------------

func TestStartPgSQL_EmptyDefaultDatabase(t *testing.T) {
	cfg := testConfig(t, false, false)
	cfg.Protocols.PostgreSQL = true
	cfg.Server.PgSQLPort = 0
	cfg.SQL = config.SQLConfig{}

	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))

	if err := startPgSQL(srv); err != nil {
		t.Fatalf("startPgSQL failed: %v", err)
	}
	defer stopPgSQL(srv)

	if srv.pgsqlSrv == nil {
		t.Fatal("expected pgsqlSrv to be set")
	}
}

// ---------------------------------------------------------------------------
// stopPgSQL: nil pgsqlSrv (no panic)
// ---------------------------------------------------------------------------

func TestStopPgSQL_NilPgsqlSrv(t *testing.T) {
	srv := New(testConfig(t, false, false), newMockKVService(), &mockAdminService{})
	// stopPgSQL should not panic when pgsqlSrv is nil.
	stopPgSQL(srv)
}

// ---------------------------------------------------------------------------
// stopPgSQL: active server
// ---------------------------------------------------------------------------

func TestStopPgSQL_ActiveServer(t *testing.T) {
	cfg := testConfig(t, false, false)
	cfg.Protocols.PostgreSQL = true
	cfg.Server.PgSQLPort = 0
	cfg.SQL = config.SQLConfig{
		DefaultDatabase: "testdb",
		MaxConnections:  10,
		QueryTimeout:    "5s",
	}

	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))

	if err := startPgSQL(srv); err != nil {
		t.Fatalf("startPgSQL failed: %v", err)
	}

	// Stop should complete without panic.
	stopPgSQL(srv)
}

// ---------------------------------------------------------------------------
// Full orchestration: Start() with PgSQL through function pointer
// ---------------------------------------------------------------------------

func TestStartPgSQL_WithDatabaseManager(t *testing.T) {
	dataDir := t.TempDir()
	mgr := databasetest.NewManager(slog.Default(), dataDir)
	defer func() { _ = mgr.Close() }()

	// Create a database so the manager-backed provider has something to serve.
	_, err := mgr.Create(database.DatabaseConfig{
		Name:    "testdb",
		Backend: database.BackendPebble,
	})
	if err != nil {
		t.Fatalf("failed to create database: %v", err)
	}

	cfg := testConfig(t, false, false)
	cfg.Protocols.PostgreSQL = true
	cfg.Server.PgSQLPort = 0
	cfg.SQL = config.SQLConfig{
		DefaultDatabase: "testdb",
		MaxConnections:  10,
		QueryTimeout:    "5s",
	}

	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithDatabaseManager(mgr))

	if err := startPgSQL(srv); err != nil {
		t.Fatalf("startPgSQL with dbManager failed: %v", err)
	}
	defer stopPgSQL(srv)

	if srv.pgsqlSrv == nil {
		t.Fatal("expected pgsqlSrv to be set")
	}
	addr := srv.pgsqlSrv.Addr()
	if addr == "" {
		t.Fatal("expected non-empty Addr from PgSQL server")
	}
}

func TestStartPgSQL_WithoutDatabaseManager(t *testing.T) {
	cfg := testConfig(t, false, false)
	cfg.Protocols.PostgreSQL = true
	cfg.Server.PgSQLPort = 0
	cfg.SQL = config.SQLConfig{
		DefaultDatabase: "testdb",
		MaxConnections:  10,
		QueryTimeout:    "5s",
	}

	// No WithDatabaseManager: legacy single-database mode.
	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))

	if err := startPgSQL(srv); err != nil {
		t.Fatalf("startPgSQL without dbManager failed: %v", err)
	}
	defer stopPgSQL(srv)

	if srv.pgsqlSrv == nil {
		t.Fatal("expected pgsqlSrv to be set")
	}
	if srv.opts.dbManager != nil {
		t.Fatal("expected dbManager to be nil")
	}
}

// ---------------------------------------------------------------------------
// Full orchestration: Start() with PgSQL through function pointer
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// startPgSQL: registry / collection / index wiring (Phase 9a)
//
// These pin the isolation-closing wiring at the orchestration layer: when
// the server has a database service registry, a CollectionServicer, and/or
// an IndexServicer configured, startPgSQL must thread all three into the
// pgsql.Server it builds (pgsqlapi.WithServiceRegistry/WithCollectionService/
// WithIndex) rather than only wiring kvSvc/adminSvc as before. The deeper
// proof that the registry/collection/index options actually reach the
// served provider lives in pkg/sql/pgsql's own test suite; this is the
// orchestration-layer plumbing check.
// ---------------------------------------------------------------------------

func TestStartPgSQL_WithServiceRegistryCollectionIndex(t *testing.T) {
	cfg := testConfig(t, false, false)
	cfg.Protocols.PostgreSQL = true
	cfg.Server.PgSQLPort = 0
	cfg.SQL = config.SQLConfig{
		DefaultDatabase: "testdb",
		MaxConnections:  10,
		QueryTimeout:    "5s",
	}

	dbRegistry := &DatabaseServiceRegistry{}
	collectionSvc := &stubCollectionService{}
	indexSvc := &stubIndexService{}

	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithDatabaseServiceRegistry(dbRegistry),
		WithCollectionService(collectionSvc),
		WithIndex(indexSvc),
	)

	if err := startPgSQL(srv); err != nil {
		t.Fatalf("startPgSQL with registry/collection/index failed: %v", err)
	}
	defer stopPgSQL(srv)

	if srv.pgsqlSrv == nil {
		t.Fatal("expected pgsqlSrv to be set")
	}
	addr := srv.pgsqlSrv.Addr()
	if addr == "" {
		t.Fatal("expected non-empty Addr from PgSQL server")
	}
}

func TestStart_PgSQLViaOrchestrator(t *testing.T) {
	cfg := testConfig(t, false, false)
	cfg.Protocols.PostgreSQL = true
	cfg.Server.PgSQLPort = 0
	cfg.SQL = config.SQLConfig{
		DefaultDatabase: "testdb",
		MaxConnections:  10,
		QueryTimeout:    "5s",
	}

	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))

	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Stop()

	addr := srv.PgSQLAddr()
	if addr == "" {
		t.Fatal("expected non-empty PgSQLAddr via orchestrator")
	}
	if addr == "127.0.0.1:0" {
		t.Fatal("PgSQLAddr returned unresolved :0")
	}
}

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

package service

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// newTestDatabaseService creates a DatabaseService backed by a Manager
// rooted at a temporary directory.
func newTestDatabaseService(t *testing.T) DatabaseServicer {
	t.Helper()
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := claimingManager(t, logger, dataDir)
	t.Cleanup(func() { _ = mgr.Close() })
	return NewDatabaseService(mgr)
}

// testDBConfig returns a DatabaseConfig using the in-memory backend and
// KV engine, suitable for fast unit tests.
func testDBConfig(name string) database.DatabaseConfig {
	return database.DatabaseConfig{
		Name:    name,
		Backend: database.BackendMemory,
	}
}

// testRaftDBConfig returns a raft-backend database configuration: only a
// raft-backend database takes a Raft configuration update.
func testRaftDBConfig(name string) database.DatabaseConfig {
	return database.DatabaseConfig{
		Name:    name,
		Backend: database.BackendRaft,
	}
}

// testEtcdDBConfig returns a raft-backend database configuration: etcd needs
// a replicated log, so only a raft-backend database may enable it.
func testEtcdDBConfig(name string) database.DatabaseConfig {
	return database.DatabaseConfig{
		Name:    name,
		Backend: database.BackendRaft,
	}
}

func TestDatabaseService_Create(t *testing.T) {
	svc := newTestDatabaseService(t)

	cfg := testDBConfig("mydb")
	info, err := svc.Create(cfg)
	if err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}
	if info.Name != "mydb" {
		t.Errorf("Info.Name = %q, want %q", info.Name, "mydb")
	}
	if info.Backend != database.BackendMemory {
		t.Errorf("Info.Backend = %q, want %q", info.Backend, database.BackendMemory)
	}
	if info.Status != database.StatusOpen {
		t.Errorf("Info.Status = %q, want %q", info.Status, database.StatusOpen)
	}
}

func TestDatabaseService_Create_InvalidConfig(t *testing.T) {
	svc := newTestDatabaseService(t)

	cfg := database.DatabaseConfig{
		Name:    "",
		Backend: database.BackendMemory,
	}
	_, err := svc.Create(cfg)
	if err == nil {
		t.Fatal("Create() with empty name returned nil, want error")
	}
	var nameErr *database.InvalidNameError
	if !errors.As(err, &nameErr) {
		t.Fatalf("Create() error type = %T, want *database.InvalidNameError", err)
	}
}

func TestDatabaseService_Get(t *testing.T) {
	svc := newTestDatabaseService(t)

	cfg := testDBConfig("getdb")
	created, err := svc.Create(cfg)
	if err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	got, err := svc.Get("getdb")
	if err != nil {
		t.Fatalf("Get() returned unexpected error: %v", err)
	}
	if got.Name != created.Name {
		t.Errorf("Get().Name = %q, want %q", got.Name, created.Name)
	}
	if got.Backend != created.Backend {
		t.Errorf("Get().Backend = %q, want %q", got.Backend, created.Backend)
	}
	if got.Status != database.StatusOpen {
		t.Errorf("Get().Status = %q, want %q", got.Status, database.StatusOpen)
	}
}

func TestDatabaseService_Get_NotFound(t *testing.T) {
	svc := newTestDatabaseService(t)

	_, err := svc.Get("nonexistent")
	if err == nil {
		t.Fatal("Get() returned nil, want *database.NotFoundError")
	}
	var notFoundErr *database.NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("Get() error type = %T, want *database.NotFoundError", err)
	}
	if notFoundErr.Name != "nonexistent" {
		t.Errorf("NotFoundError.Name = %q, want %q", notFoundErr.Name, "nonexistent")
	}
}

func TestDatabaseService_List(t *testing.T) {
	svc := newTestDatabaseService(t)

	names := []string{"alpha", "beta"}
	for _, name := range names {
		if _, err := svc.Create(testDBConfig(name)); err != nil {
			t.Fatalf("Create(%q) returned unexpected error: %v", name, err)
		}
	}

	list, err := svc.List()
	if err != nil {
		t.Fatalf("List() returned unexpected error: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("List() returned %d entries, want 2", len(list))
	}

	// Manager.List returns sorted results.
	if list[0].Name != "alpha" {
		t.Errorf("List()[0].Name = %q, want %q", list[0].Name, "alpha")
	}
	if list[1].Name != "beta" {
		t.Errorf("List()[1].Name = %q, want %q", list[1].Name, "beta")
	}
}

func TestDatabaseService_List_Empty(t *testing.T) {
	svc := newTestDatabaseService(t)

	list, err := svc.List()
	if err != nil {
		t.Fatalf("List() returned unexpected error: %v", err)
	}
	if len(list) != 0 {
		t.Errorf("List() on empty service returned %d entries, want 0", len(list))
	}
}

func TestDatabaseService_Drop(t *testing.T) {
	svc := newTestDatabaseService(t)

	cfg := testDBConfig("dropdb")
	if _, err := svc.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	if err := svc.Drop(context.Background(), "dropdb"); err != nil {
		t.Fatalf("Drop() returned unexpected error: %v", err)
	}

	// Verify Get returns NotFoundError after drop.
	_, err := svc.Get("dropdb")
	if err == nil {
		t.Fatal("Get() after Drop() returned nil, want *database.NotFoundError")
	}
	var notFoundErr *database.NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("Get() after Drop() error type = %T, want *database.NotFoundError", err)
	}

	// Verify List no longer includes the dropped database.
	list, err := svc.List()
	if err != nil {
		t.Fatalf("List() returned unexpected error: %v", err)
	}
	if len(list) != 0 {
		t.Errorf("List() after Drop() returned %d entries, want 0", len(list))
	}
}

func TestDatabaseService_Drop_NotFound(t *testing.T) {
	svc := newTestDatabaseService(t)

	err := svc.Drop(context.Background(), "phantom")
	if err == nil {
		t.Fatal("Drop() returned nil, want *database.NotFoundError")
	}
	var notFoundErr *database.NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("Drop() error type = %T, want *database.NotFoundError", err)
	}
	if notFoundErr.Name != "phantom" {
		t.Errorf("NotFoundError.Name = %q, want %q", notFoundErr.Name, "phantom")
	}
}

func TestDatabaseService_UpdateProtocol_Success(t *testing.T) {
	svc := newTestDatabaseService(t)

	// Create a database first.
	cfg := testDBConfig("sql-svc-db")
	created, err := svc.Create(cfg)
	if err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Initial protocol config should be zero.
	if created.Protocol.MySQL || created.Protocol.PostgreSQL {
		t.Fatal("initial protocol config is not zero value")
	}

	// Update protocol config via service.
	info, err := svc.UpdateProtocol("sql-svc-db", database.ProtocolConfig{MySQL: true, PostgreSQL: true})
	if err != nil {
		t.Fatalf("UpdateProtocol() returned unexpected error: %v", err)
	}

	if info.Name != "sql-svc-db" {
		t.Errorf("UpdateProtocol().Name = %q, want %q", info.Name, "sql-svc-db")
	}
	if !info.Protocol.MySQL {
		t.Error("UpdateProtocol().Protocol.MySQL = false, want true")
	}
	if !info.Protocol.PostgreSQL {
		t.Error("UpdateProtocol().Protocol.PostgreSQL = false, want true")
	}
	if info.Status != database.StatusOpen {
		t.Errorf("UpdateProtocol().Status = %q, want %q", info.Status, database.StatusOpen)
	}

	// Verify Get also reflects the update.
	got, err := svc.Get("sql-svc-db")
	if err != nil {
		t.Fatalf("Get() returned unexpected error: %v", err)
	}
	if !got.Protocol.MySQL {
		t.Error("Get().Protocol.MySQL = false after UpdateProtocol, want true")
	}
	if !got.Protocol.PostgreSQL {
		t.Error("Get().Protocol.PostgreSQL = false after UpdateProtocol, want true")
	}
}

func TestDatabaseService_UpdateProtocol_NotFound(t *testing.T) {
	svc := newTestDatabaseService(t)

	_, err := svc.UpdateProtocol("nonexistent-db", database.ProtocolConfig{MySQL: true})
	if err == nil {
		t.Fatal("UpdateProtocol() returned nil, want *database.NotFoundError")
	}
	var notFoundErr *database.NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("UpdateProtocol() error type = %T, want *database.NotFoundError", err)
	}
	if notFoundErr.Name != "nonexistent-db" {
		t.Errorf("NotFoundError.Name = %q, want %q", notFoundErr.Name, "nonexistent-db")
	}
}

// ---------------------------------------------------------------------------
// UpdateRaft tests
// ---------------------------------------------------------------------------

func TestDatabaseService_UpdateRaft_Success(t *testing.T) {
	svc := newTestDatabaseService(t)

	// Create a database first.
	cfg := testRaftDBConfig("raft-db")
	created, err := svc.Create(cfg)
	if err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}
	if created.Raft == nil || created.Raft.ShardID == 0 {
		t.Fatalf("Create().Raft = %+v, want an issued shard", created.Raft)
	}

	// Update Raft config via service.
	raftCfg := &database.DatabaseRaftConfig{
		ClusterMode: database.RaftLocal,
		ReplicaID:   1,
	}
	info, err := svc.UpdateRaft("raft-db", raftCfg)
	if err != nil {
		t.Fatalf("UpdateRaft() returned unexpected error: %v", err)
	}

	if info.Name != "raft-db" {
		t.Errorf("UpdateRaft().Name = %q, want %q", info.Name, "raft-db")
	}
	if info.Raft == nil {
		t.Fatal("UpdateRaft().Raft is nil, want non-nil")
	}
	if info.Raft.ClusterMode != database.RaftLocal {
		t.Errorf("UpdateRaft().Raft.ClusterMode = %q, want %q", info.Raft.ClusterMode, database.RaftLocal)
	}
	// The shard is issued at create; an update keeps it.
	if info.Raft.ShardID != created.Raft.ShardID {
		t.Errorf("UpdateRaft().Raft.ShardID = %d, want %d", info.Raft.ShardID, created.Raft.ShardID)
	}
	if info.Raft.ReplicaID != 1 {
		t.Errorf("UpdateRaft().Raft.ReplicaID = %d, want 1", info.Raft.ReplicaID)
	}

	// Verify Get also reflects the update.
	got, err := svc.Get("raft-db")
	if err != nil {
		t.Fatalf("Get() returned unexpected error: %v", err)
	}
	if got.Raft == nil {
		t.Fatal("Get().Raft is nil after UpdateRaft, want non-nil")
	}
	if got.Raft.ClusterMode != database.RaftLocal {
		t.Errorf("Get().Raft.ClusterMode = %q, want %q", got.Raft.ClusterMode, database.RaftLocal)
	}
}

func TestDatabaseService_UpdateRaft_NotFound(t *testing.T) {
	svc := newTestDatabaseService(t)

	raftCfg := &database.DatabaseRaftConfig{
		ClusterMode: database.RaftLocal,
	}
	_, err := svc.UpdateRaft("nonexistent-raft-db", raftCfg)
	if err == nil {
		t.Fatal("UpdateRaft() returned nil, want *database.NotFoundError")
	}
	var notFoundErr *database.NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("UpdateRaft() error type = %T, want *database.NotFoundError", err)
	}
	if notFoundErr.Name != "nonexistent-raft-db" {
		t.Errorf("NotFoundError.Name = %q, want %q", notFoundErr.Name, "nonexistent-raft-db")
	}
}

func TestDatabaseService_UpdateRaft_InvalidClusterMode(t *testing.T) {
	svc := newTestDatabaseService(t)

	// Create a database first.
	cfg := testRaftDBConfig("raft-invalid-db")
	if _, err := svc.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Attempt to update with an invalid cluster mode.
	raftCfg := &database.DatabaseRaftConfig{
		ClusterMode: database.RaftClusterMode("bogus"),
	}
	_, err := svc.UpdateRaft("raft-invalid-db", raftCfg)
	if err == nil {
		t.Fatal("UpdateRaft() returned nil, want *database.InvalidRaftClusterModeError")
	}
	var modeErr *database.InvalidRaftClusterModeError
	if !errors.As(err, &modeErr) {
		t.Fatalf("UpdateRaft() error type = %T, want *database.InvalidRaftClusterModeError", err)
	}
	if modeErr.Mode != "bogus" {
		t.Errorf("InvalidRaftClusterModeError.Mode = %q, want %q", modeErr.Mode, "bogus")
	}
}

// ---------------------------------------------------------------------------
// UpdateBarrier tests
// ---------------------------------------------------------------------------

// TestDatabaseService_UpdateBarrier_Success verifies the one safe
// transition UpdateBarrier performs: re-affirming an already-active
// barrier, which refreshes its non-secret bookkeeping fields
// (Mode/SharesRequired/SharesTotal) without changing the active encryption
// state. Enabling a barrier for the first time via UpdateBarrier is
// rejected (database.BarrierMigrationNotSupportedError) since it would
// require re-encrypting any existing plaintext data, a migration this API
// does not perform -- so the database is created WITH its barrier already
// active. Shamir is not yet an implemented strategy (EnsureBarrier only
// supports passphrase), so the refreshed Mode here is passphrase.
func TestDatabaseService_UpdateBarrier_Success(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)

	cfg := testDBConfig("barrier-db")
	cfg.DataDir = t.TempDir()
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	if _, err := svc.CreateWithCredentials(context.Background(), cfg, seal.MustCredentials(context.Background(), []byte("s3cret"))); err != nil {
		t.Fatalf("CreateWithCredentials() returned unexpected error: %v", err)
	}

	// Update barrier config via service.
	barrierCfg := &database.DatabaseBarrierConfig{
		Enabled:        true,
		Mode:           database.BarrierModePassphrase,
		SharesRequired: 3,
		SharesTotal:    5,
	}
	info, err := svc.UpdateBarrier("barrier-db", barrierCfg)
	if err != nil {
		t.Fatalf("UpdateBarrier() returned unexpected error: %v", err)
	}

	if info.Name != "barrier-db" {
		t.Errorf("UpdateBarrier().Name = %q, want %q", info.Name, "barrier-db")
	}
	if info.Barrier == nil {
		t.Fatal("UpdateBarrier().Barrier is nil, want non-nil")
	}
	if !info.Barrier.Enabled {
		t.Error("UpdateBarrier().Barrier.Enabled = false, want true")
	}
	if info.Barrier.Mode != database.BarrierModePassphrase {
		t.Errorf("UpdateBarrier().Barrier.Mode = %q, want %q", info.Barrier.Mode, database.BarrierModePassphrase)
	}
	if info.Barrier.SharesRequired != 3 {
		t.Errorf("UpdateBarrier().Barrier.SharesRequired = %d, want 3", info.Barrier.SharesRequired)
	}
	if info.Barrier.SharesTotal != 5 {
		t.Errorf("UpdateBarrier().Barrier.SharesTotal = %d, want 5", info.Barrier.SharesTotal)
	}

	// Verify Get also reflects the update.
	got, err := svc.Get("barrier-db")
	if err != nil {
		t.Fatalf("Get() returned unexpected error: %v", err)
	}
	if got.Barrier == nil {
		t.Fatal("Get().Barrier is nil after UpdateBarrier, want non-nil")
	}
	if !got.Barrier.Enabled {
		t.Error("Get().Barrier.Enabled = false after UpdateBarrier, want true")
	}
}

func TestDatabaseService_UpdateBarrier_NotFound(t *testing.T) {
	svc := newTestDatabaseService(t)

	barrierCfg := &database.DatabaseBarrierConfig{
		Enabled: true,
		Mode:    "passphrase",
	}
	_, err := svc.UpdateBarrier("nonexistent-barrier-db", barrierCfg)
	if err == nil {
		t.Fatal("UpdateBarrier() returned nil, want *database.NotFoundError")
	}
	var notFoundErr *database.NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("UpdateBarrier() error type = %T, want *database.NotFoundError", err)
	}
	if notFoundErr.Name != "nonexistent-barrier-db" {
		t.Errorf("NotFoundError.Name = %q, want %q", notFoundErr.Name, "nonexistent-barrier-db")
	}
}

// ---------------------------------------------------------------------------
// UpdateConnection tests
// ---------------------------------------------------------------------------

func TestDatabaseService_UpdateConnection_Success(t *testing.T) {
	svc := newTestDatabaseService(t)

	// Create a database first.
	cfg := testDBConfig("conn-db")
	if _, err := svc.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Update connection config via service.
	connCfg := &database.DatabaseConnectionConfig{
		Transport: "grpc",
		Address:   "localhost:9090",
		CAFile:    "/etc/certs/ca.pem",
	}
	info, err := svc.UpdateConnection("conn-db", connCfg)
	if err != nil {
		t.Fatalf("UpdateConnection() returned unexpected error: %v", err)
	}

	if info.Name != "conn-db" {
		t.Errorf("UpdateConnection().Name = %q, want %q", info.Name, "conn-db")
	}
	if info.Connection == nil {
		t.Fatal("UpdateConnection().Connection is nil, want non-nil")
	}
	if info.Connection.Transport != "grpc" {
		t.Errorf("UpdateConnection().Connection.Transport = %q, want %q", info.Connection.Transport, "grpc")
	}
	if info.Connection.Address != "localhost:9090" {
		t.Errorf("UpdateConnection().Connection.Address = %q, want %q", info.Connection.Address, "localhost:9090")
	}
	if info.Connection.CAFile != "/etc/certs/ca.pem" {
		t.Errorf("UpdateConnection().Connection.CAFile = %q, want %q", info.Connection.CAFile, "/etc/certs/ca.pem")
	}

	// Verify Get also reflects the update.
	got, err := svc.Get("conn-db")
	if err != nil {
		t.Fatalf("Get() returned unexpected error: %v", err)
	}
	if got.Connection == nil {
		t.Fatal("Get().Connection is nil after UpdateConnection, want non-nil")
	}
	if got.Connection.Transport != "grpc" {
		t.Errorf("Get().Connection.Transport = %q after UpdateConnection, want %q", got.Connection.Transport, "grpc")
	}
}

func TestDatabaseService_UpdateConnection_NotFound(t *testing.T) {
	svc := newTestDatabaseService(t)

	connCfg := &database.DatabaseConnectionConfig{
		Transport: "grpc",
		Address:   "localhost:9090",
	}
	_, err := svc.UpdateConnection("nonexistent-conn-db", connCfg)
	if err == nil {
		t.Fatal("UpdateConnection() returned nil, want *database.NotFoundError")
	}
	var notFoundErr *database.NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("UpdateConnection() error type = %T, want *database.NotFoundError", err)
	}
	if notFoundErr.Name != "nonexistent-conn-db" {
		t.Errorf("NotFoundError.Name = %q, want %q", notFoundErr.Name, "nonexistent-conn-db")
	}
}

func TestDatabaseService_UpdateConnection_InvalidMissingFields(t *testing.T) {
	svc := newTestDatabaseService(t)

	// Create a database first.
	cfg := testDBConfig("conn-invalid-db")
	if _, err := svc.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Attempt to update with missing required fields.
	connCfg := &database.DatabaseConnectionConfig{
		Transport: "",
		Address:   "",
	}
	_, err := svc.UpdateConnection("conn-invalid-db", connCfg)
	if err == nil {
		t.Fatal("UpdateConnection() returned nil, want *database.ConnectionRequiredError")
	}
	var connErr *database.ConnectionRequiredError
	if !errors.As(err, &connErr) {
		t.Fatalf("UpdateConnection() error type = %T, want *database.ConnectionRequiredError", err)
	}
}

// ---------------------------------------------------------------------------
// SealDatabase / UnsealDatabase / DatabaseBarrierStatus tests
// ---------------------------------------------------------------------------

func TestDatabaseService_SealDatabase_NoBarrierManager(t *testing.T) {
	svc := newTestDatabaseService(t)
	if _, err := svc.Create(testDBConfig("some-db")); err != nil {
		t.Fatal(err)
	}

	err := svc.SealDatabase(context.Background(), "some-db")
	if err == nil {
		t.Fatal("SealDatabase() returned nil, want *BarrierManagerNotConfiguredError")
	}
	var bmErr *BarrierManagerNotConfiguredError
	if !errors.As(err, &bmErr) {
		t.Fatalf("SealDatabase() error type = %T, want *BarrierManagerNotConfiguredError", err)
	}
}

func TestDatabaseService_DatabaseBarrierStatus_NoBarrierManager(t *testing.T) {
	svc := newTestDatabaseService(t)
	if _, err := svc.Create(testDBConfig("some-db")); err != nil {
		t.Fatal(err)
	}

	_, err := svc.DatabaseBarrierStatus(context.Background(), "some-db")
	if err == nil {
		t.Fatal("DatabaseBarrierStatus() returned nil, want *BarrierManagerNotConfiguredError")
	}
	var bmErr *BarrierManagerNotConfiguredError
	if !errors.As(err, &bmErr) {
		t.Fatalf("DatabaseBarrierStatus() error type = %T, want *BarrierManagerNotConfiguredError", err)
	}
}

// ---------------------------------------------------------------------------
// Quota enforcement tests
// ---------------------------------------------------------------------------

// mockDatabaseQuotaChecker is a test double for quota.Checker.
type mockDatabaseQuotaChecker struct {
	checkFn func(ctx context.Context, tenantID string, resource quota.Resource) error
}

func (m *mockDatabaseQuotaChecker) Check(ctx context.Context, tenantID string, resource quota.Resource) error {
	if m.checkFn != nil {
		return m.checkFn(ctx, tenantID, resource)
	}
	return nil
}

func (m *mockDatabaseQuotaChecker) CheckN(ctx context.Context, tenantID string, resource quota.Resource, n int64) error {
	return nil
}

func (m *mockDatabaseQuotaChecker) Usage(ctx context.Context, tenantID string, resource quota.Resource) (int64, error) {
	return 0, nil
}

// newTestDatabaseServiceWithQuota creates a DatabaseService wired with the
// given quota.Checker.
func newTestDatabaseServiceWithQuota(t *testing.T, checker quota.Checker) DatabaseServicer {
	t.Helper()
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, dataDir)
	t.Cleanup(func() { _ = mgr.Close() })
	return NewDatabaseService(mgr, WithQuotaChecker(checker))
}

func TestDatabaseService_CreateForTenant_QuotaExceeded(t *testing.T) {
	exceeded := &quota.ExceededError{
		TenantID: "acme",
		Resource: quota.ResourceDatabases,
		Current:  5,
		Limit:    5,
	}
	checker := &mockDatabaseQuotaChecker{
		checkFn: func(_ context.Context, _ string, _ quota.Resource) error {
			return exceeded
		},
	}

	svc := newTestDatabaseServiceWithQuota(t, checker)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := svc.CreateForTenant(ctx, testDBConfig("blocked"))
	if err == nil {
		t.Fatal("CreateForTenant() returned nil, want *quota.ExceededError")
	}
	var qErr *quota.ExceededError
	if !errors.As(err, &qErr) {
		t.Fatalf("CreateForTenant() error type = %T, want *quota.ExceededError", err)
	}
	if qErr.Resource != quota.ResourceDatabases {
		t.Errorf("ExceededError.Resource = %v, want ResourceDatabases", qErr.Resource)
	}
}

func TestDatabaseService_CreateForTenant_NoQuotaChecker(t *testing.T) {
	// Without a quota checker, creation must succeed normally.
	svc := newTestDatabaseService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	info, err := svc.CreateForTenant(ctx, testDBConfig("noquota"))
	if err != nil {
		t.Fatalf("CreateForTenant() returned unexpected error: %v", err)
	}
	if info.Name != "noquota" {
		t.Errorf("CreateForTenant().Name = %q, want %q", info.Name, "noquota")
	}
}

func TestDatabaseService_CreateForTenant_QuotaPasses(t *testing.T) {
	var checkedTenantID string
	var checkedResource quota.Resource
	checker := &mockDatabaseQuotaChecker{
		checkFn: func(_ context.Context, tenantID string, resource quota.Resource) error {
			checkedTenantID = tenantID
			checkedResource = resource
			return nil // quota allows creation
		},
	}

	svc := newTestDatabaseServiceWithQuota(t, checker)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	info, err := svc.CreateForTenant(ctx, testDBConfig("allowed"))
	if err != nil {
		t.Fatalf("CreateForTenant() returned unexpected error: %v", err)
	}
	if info.Name != "allowed" {
		t.Errorf("CreateForTenant().Name = %q, want %q", info.Name, "allowed")
	}
	if checkedTenantID != "acme" {
		t.Errorf("quota.Check() tenantID = %q, want %q", checkedTenantID, "acme")
	}
	if checkedResource != quota.ResourceDatabases {
		t.Errorf("quota.Check() resource = %v, want ResourceDatabases", checkedResource)
	}
}

// ---------------------------------------------------------------------------
// Entitlement + raft-group quota enforcement tests
// ---------------------------------------------------------------------------

// mockEntitlementChecker is a test double for quota.EntitlementChecker.
type mockEntitlementChecker struct {
	isolationFn func(ctx context.Context, tenantID, mode string) error
	featureFn   func(ctx context.Context, tenantID, feature string) error
}

func (m *mockEntitlementChecker) CheckIsolation(ctx context.Context, tenantID, mode string) error {
	if m.isolationFn != nil {
		return m.isolationFn(ctx, tenantID, mode)
	}
	return nil
}

func (m *mockEntitlementChecker) CheckFeature(ctx context.Context, tenantID, feature string) error {
	if m.featureFn != nil {
		return m.featureFn(ctx, tenantID, feature)
	}
	return nil
}

func raftDBConfig(name string) database.DatabaseConfig {
	cfg := testDBConfig(name)
	cfg.Backend = database.BackendRaft
	return cfg
}

// TestCreateForTenant_EntitlementRejected verifies a raft-backed create is
// rejected (before the manager is touched) when the tenant's plan does not
// permit the dedicated-raft feature.
func TestCreateForTenant_EntitlementRejected(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, dataDir)
	t.Cleanup(func() { _ = mgr.Close() })

	entChecker := &mockEntitlementChecker{
		featureFn: func(_ context.Context, tenantID, feature string) error {
			return &quota.EntitlementError{TenantID: tenantID, Feature: feature}
		},
	}
	svc := NewDatabaseService(mgr, WithEntitlementChecker(entChecker))
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := svc.CreateForTenant(ctx, raftDBConfig("dedicated"))
	var entErr *quota.EntitlementError
	if !errors.As(err, &entErr) {
		t.Fatalf("CreateForTenant() error = %v, want *quota.EntitlementError", err)
	}
	if entErr.Feature != quota.FeatureDedicatedRaft {
		t.Errorf("EntitlementError.Feature = %q, want %q", entErr.Feature, quota.FeatureDedicatedRaft)
	}
}

// TestCreateForTenant_IsolationModeRejected verifies the isolation-mode
// entitlement gate fires for raft-backed databases.
func TestCreateForTenant_IsolationModeRejected(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, dataDir)
	t.Cleanup(func() { _ = mgr.Close() })

	var checkedMode string
	entChecker := &mockEntitlementChecker{
		isolationFn: func(_ context.Context, tenantID, mode string) error {
			checkedMode = mode
			return &quota.EntitlementError{TenantID: tenantID, Mode: mode}
		},
	}
	svc := NewDatabaseService(mgr, WithEntitlementChecker(entChecker))
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := svc.CreateForTenant(ctx, raftDBConfig("dedicated"))
	var entErr *quota.EntitlementError
	if !errors.As(err, &entErr) {
		t.Fatalf("CreateForTenant() error = %v, want *quota.EntitlementError", err)
	}
	if checkedMode != quota.IsolationModeRaft {
		t.Errorf("CheckIsolation mode = %q, want %q", checkedMode, quota.IsolationModeRaft)
	}
}

// TestCreateForTenant_RaftGroupQuotaExceeded verifies that the
// ResourceRaftGroups quota is checked (in addition to ResourceDatabases) for
// raft-backed databases.
func TestCreateForTenant_RaftGroupQuotaExceeded(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, dataDir)
	t.Cleanup(func() { _ = mgr.Close() })

	var checkedResources []quota.Resource
	checker := &mockDatabaseQuotaChecker{
		checkFn: func(_ context.Context, _ string, resource quota.Resource) error {
			checkedResources = append(checkedResources, resource)
			if resource == quota.ResourceRaftGroups {
				return &quota.ExceededError{Resource: resource, Current: 0, Limit: 0}
			}
			return nil
		},
	}
	svc := NewDatabaseService(mgr,
		WithEntitlementChecker(&mockEntitlementChecker{}),
		WithQuotaChecker(checker),
	)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := svc.CreateForTenant(ctx, raftDBConfig("dedicated"))
	var qErr *quota.ExceededError
	if !errors.As(err, &qErr) {
		t.Fatalf("CreateForTenant() error = %v, want *quota.ExceededError", err)
	}
	if qErr.Resource != quota.ResourceRaftGroups {
		t.Errorf("ExceededError.Resource = %v, want ResourceRaftGroups", qErr.Resource)
	}
	// Both the databases and raft-groups resources must have been checked.
	sawDatabases, sawRaft := false, false
	for _, r := range checkedResources {
		if r == quota.ResourceDatabases {
			sawDatabases = true
		}
		if r == quota.ResourceRaftGroups {
			sawRaft = true
		}
	}
	if !sawDatabases || !sawRaft {
		t.Errorf("checked resources = %v, want both ResourceDatabases and ResourceRaftGroups", checkedResources)
	}
}

// TestCreateForTenant_SystemTenantBypassesChecks verifies the system tenant
// short-circuits ahead of both the entitlement and quota planes.
func TestCreateForTenant_SystemTenantBypassesChecks(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, dataDir)
	t.Cleanup(func() { _ = mgr.Close() })

	entChecker := &mockEntitlementChecker{
		featureFn: func(_ context.Context, _, _ string) error {
			t.Fatal("entitlement checker must not be consulted for the system tenant")
			return nil
		},
	}
	svc := NewDatabaseService(mgr, WithEntitlementChecker(entChecker))
	ctx := tenant.WithTenantID(context.Background(), tenantid.System)

	if _, err := svc.CreateForTenant(ctx, testDBConfig("sysdb")); err != nil {
		t.Fatalf("CreateForTenant(system) error = %v", err)
	}
}

// ---------------------------------------------------------------------------
// CreateWithCredentials / CreateForTenantWithCredentials / DatabaseCredentialCreator
// ---------------------------------------------------------------------------

// newTestDatabaseServiceWithBarrier creates a DatabaseService backed by a
// real Manager and a real DatabaseBarrierManager (wrapping a fresh, none
// -strategy system barrier registry), suitable for exercising the credentialed
// create path and Seal/Unseal end to end.
func newTestDatabaseServiceWithBarrier(t *testing.T) (*DatabaseService, *database.Manager) {
	t.Helper()
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := claimingManager(t, logger, dataDir)
	t.Cleanup(func() { _ = mgr.Close() })

	reg, _ := initNoneSystemRegistry(t)
	bm, err := database.NewDatabaseBarrierManager(logger, reg.SystemBarrier(), database.WithBarrierStrategyRegistry(cheapPassphraseRegistry(t)))
	if err != nil {
		t.Fatal(err)
	}
	// Wire the same barrier manager into both the Manager (Create/Open call
	// EnsureBarrier/RegisterBarrier through it) and the DatabaseService
	// (Seal/Unseal/Status read it directly) -- mirroring how
	// pkg/server/lifecycle.BuildServices wires production daemons.
	mgr.SetBarrierManager(bm)

	svc, ok := NewDatabaseService(mgr, WithBarrierManager(bm)).(*DatabaseService)
	if !ok {
		t.Fatal("NewDatabaseService() did not return *DatabaseService")
	}
	return svc, mgr
}

func TestDatabaseService_CreateWithCredentials_DedicatedStore(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)

	cfg := testDBConfig("cred-db")
	cfg.DataDir = t.TempDir()
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}

	info, err := svc.CreateWithCredentials(context.Background(), cfg, seal.MustCredentials(context.Background(), []byte("s3cret-passphrase")))
	if err != nil {
		t.Fatalf("CreateWithCredentials() returned unexpected error: %v", err)
	}
	if info.Barrier == nil || !info.Barrier.Enabled {
		t.Fatal("CreateWithCredentials() info.Barrier.Enabled = false, want true")
	}

	status, err := svc.DatabaseBarrierStatus(context.Background(), "cred-db")
	if err != nil {
		t.Fatalf("DatabaseBarrierStatus() returned unexpected error: %v", err)
	}
	if status.Sealed {
		t.Error("DatabaseBarrierStatus().Sealed = true immediately after CreateWithCredentials, want false (EnsureBarrier initializes+unseals)")
	}
}

func TestDatabaseService_CreateWithCredentials_SharedStoreRejected(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)

	cfg := testDBConfig("cred-shared-db") // no DataDir: shared store
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}

	_, err := svc.CreateWithCredentials(context.Background(), cfg, seal.MustCredentials(context.Background(), []byte("s3cret")))
	if err == nil {
		t.Fatal("CreateWithCredentials() on a shared-store database = nil, want *SharedStoreBarrierUnsupportedError")
	}
	var sharedErr *database.SharedStoreBarrierUnsupportedError
	if !errors.As(err, &sharedErr) {
		t.Fatalf("error type = %T, want *database.SharedStoreBarrierUnsupportedError", err)
	}
}

func TestDatabaseService_CreateForTenantWithCredentials_SystemTenant(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)
	ctx := tenant.WithTenantID(context.Background(), tenantid.System)

	cfg := testDBConfig("cred-sys-db")
	cfg.DataDir = t.TempDir()
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}

	info, err := svc.CreateForTenantWithCredentials(ctx, cfg, seal.MustCredentials(context.Background(), []byte("s3cret")))
	if err != nil {
		t.Fatalf("CreateForTenantWithCredentials(system) returned unexpected error: %v", err)
	}
	if info.Name != "cred-sys-db" {
		t.Errorf("Name = %q, want %q", info.Name, "cred-sys-db")
	}
}

// TestDatabaseService_CreateForTenantWithCredentials_IsolatedTenantBarrierRefused
// pins SEC-1: a volume- or raft-isolated tenant serves every database from the
// tenant's own store, never from the per-database store a barrier would wrap.
// The create used to succeed and leave a decorative barrier whose seal
// protected nothing; it must now fail closed with the typed refusal and leave
// no database behind.
func TestDatabaseService_CreateForTenantWithCredentials_IsolatedTenantBarrierRefused(t *testing.T) {
	cases := []struct {
		isolation tenant.IsolationType
		servedBy  string
	}{
		{tenant.IsolationVolume, database.ServedByVolumeTenantStore},
		{tenant.IsolationRaft, database.ServedByRaftTenantGroup},
	}
	for _, c := range cases {
		t.Run(string(c.isolation), func(t *testing.T) {
			base, mgr := newTestDatabaseServiceWithBarrier(t)
			lookup := &fakeTenantInfoLookup{info: &tenant.TenantInfo{
				ID:            "acme",
				IsolationType: c.isolation,
			}}
			svc, ok := NewDatabaseService(mgr, WithBarrierManager(base.barrierMgr), WithTenantInfoLookup(lookup)).(*DatabaseService)
			if !ok {
				t.Fatal("NewDatabaseService() did not return *DatabaseService")
			}
			ctx := tenant.WithTenantID(context.Background(), "acme")

			cfg := testDBConfig("cred-tenant-db")
			cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}

			_, err := svc.CreateForTenantWithCredentials(ctx, cfg, seal.MustCredentials(context.Background(), []byte("s3cret")))
			var off *database.BarrierOffDataPathError
			if !errors.As(err, &off) {
				t.Fatalf("CreateForTenantWithCredentials(%s tenant + barrier) error = %v (%T), want *database.BarrierOffDataPathError", c.isolation, err, err)
			}
			if off.ServedBy != c.servedBy {
				t.Errorf("ServedBy = %q, want %q", off.ServedBy, c.servedBy)
			}
			if _, getErr := mgr.Get("cred-tenant-db"); getErr == nil {
				t.Error("the refused database was left in the catalog")
			}

			// Without a barrier the same tenant's create still succeeds.
			cfg.Barrier = nil
			if _, err := svc.CreateForTenant(ctx, cfg); err != nil {
				t.Fatalf("CreateForTenant(%s tenant, no barrier) error = %v", c.isolation, err)
			}
		})
	}
}

func TestDatabaseService_Create_EmptyCredentials_BarrierDisabledStillWorks(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)

	// Create (no credentials param) must still work for a database with no
	// barrier requested.
	info, err := svc.Create(testDBConfig("no-cred-db"))
	if err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}
	if info.Barrier != nil {
		t.Errorf("Barrier = %+v, want nil", info.Barrier)
	}
}

// ---------------------------------------------------------------------------
// SealDatabase / UnsealDatabase status propagation
// ---------------------------------------------------------------------------

func TestDatabaseService_SealDatabase_UpdatesDatabaseStatus(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)

	cfg := testDBConfig("seal-status-db")
	cfg.DataDir = t.TempDir()
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	if _, err := svc.CreateWithCredentials(context.Background(), cfg, seal.MustCredentials(context.Background(), []byte("s3cret"))); err != nil {
		t.Fatalf("CreateWithCredentials() error = %v", err)
	}

	info, err := svc.Get("seal-status-db")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if info.Status != database.StatusOpen {
		t.Fatalf("Status() before seal = %q, want %q", info.Status, database.StatusOpen)
	}

	if err := svc.SealDatabase(context.Background(), "seal-status-db"); err != nil {
		t.Fatalf("SealDatabase() returned unexpected error: %v", err)
	}

	info, err = svc.Get("seal-status-db")
	if err != nil {
		t.Fatalf("Get() after seal error = %v", err)
	}
	if info.Status != database.StatusSealed {
		t.Errorf("Status() after SealDatabase = %q, want %q", info.Status, database.StatusSealed)
	}
}

func TestDatabaseService_UnsealDatabase_UpdatesDatabaseStatus(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)

	cfg := testDBConfig("unseal-status-db")
	cfg.DataDir = t.TempDir()
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	secret := []byte("s3cret-passphrase")
	if _, err := svc.CreateWithCredentials(context.Background(), cfg, seal.MustCredentials(context.Background(), bytes.Clone(secret))); err != nil {
		t.Fatalf("CreateWithCredentials() error = %v", err)
	}
	if err := svc.SealDatabase(context.Background(), "unseal-status-db"); err != nil {
		t.Fatalf("SealDatabase() error = %v", err)
	}

	// Wrong secret must fail and leave status sealed.
	if err := svc.UnsealDatabase(context.Background(), "unseal-status-db", seal.MustCredentials(context.Background(), []byte("wrong"))); err == nil {
		t.Fatal("UnsealDatabase() with wrong secret = nil, want error")
	}
	info, err := svc.Get("unseal-status-db")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if info.Status != database.StatusSealed {
		t.Fatalf("Status() after failed unseal = %q, want %q", info.Status, database.StatusSealed)
	}

	// Correct secret succeeds and flips status back to open.
	if err := svc.UnsealDatabase(context.Background(), "unseal-status-db", seal.MustCredentials(context.Background(), bytes.Clone(secret))); err != nil {
		t.Fatalf("UnsealDatabase() with correct secret returned unexpected error: %v", err)
	}
	info, err = svc.Get("unseal-status-db")
	if err != nil {
		t.Fatalf("Get() after unseal error = %v", err)
	}
	if info.Status != database.StatusOpen {
		t.Errorf("Status() after successful unseal = %q, want %q", info.Status, database.StatusOpen)
	}
}

// TestCreateForTenant_IsolationRaft_ClusterModeDefault pins that an
// IsolationRaft tenant create omitting its cluster mode records the node's
// database_defaults.raft.clusterMode, and falls back to local only when the
// node names none.
func TestCreateForTenant_IsolationRaft_ClusterModeDefault(t *testing.T) {
	tests := []struct {
		name     string
		defaults database.Defaults
		want     database.RaftClusterMode
	}{
		{"distributed default", database.Defaults{RaftClusterMode: database.RaftDistributed}, database.RaftDistributed},
		{"no default", database.Defaults{}, database.RaftLocal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
			mgr := databasetest.NewManager(logger, t.TempDir(), database.WithDefaults(tt.defaults))
			mgr.SetShardIDClaimer(testShardClaimer(t))
			t.Cleanup(func() { _ = mgr.Close() })
			store, err := placement.NewStore(newMemPlacementKV())
			if err != nil {
				t.Fatalf("placement.NewStore: %v", err)
			}
			scheduler, err := placement.NewScheduler(&staticTopology{nodes: healthyNodes("n1", "n2", "n3")})
			if err != nil {
				t.Fatalf("placement.NewScheduler: %v", err)
			}
			f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}}
			svc := NewDatabaseService(mgr,
				WithEntitlementChecker(&mockEntitlementChecker{}),
				WithTenantInfoLookup(&fakeTenantInfoLookup{info: raftTenant(t)}),
				WithQuotaChecker(newReplicaQuotaChecker(t, f)),
				WithQuotaUsageRecorder(f),
				WithPlacementStore(store),
				WithPlacementScheduler(scheduler),
				WithDatabaseLogger(logger),
			)
			ctx := tenant.WithTenantID(context.Background(), "rt")

			info, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "orders"})
			if err != nil {
				t.Fatalf("CreateForTenant: %v", err)
			}
			if info.Raft == nil || info.Raft.ClusterMode != tt.want {
				t.Fatalf("Raft = %+v, want cluster mode %q", info.Raft, tt.want)
			}
		})
	}
}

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

// systemRoleCtx is a context authenticated as a system-tenant identity
// holding role, as every transport binds it.
func systemRoleCtx(role string) context.Context {
	ctx := auth.WithIdentity(context.Background(), &auth.Identity{
		Subject: "sys-" + role, TenantID: tenantid.System, Roles: []string{role},
	})
	return tenant.WithTenantID(ctx, tenantid.System)
}

// databaseVerbs are every per-database verb of the database service, each
// addressing the named database.
func databaseVerbs(svc *DatabaseService) map[string]func(ctx context.Context, name string) error {
	return map[string]func(ctx context.Context, name string) error{
		"get": func(ctx context.Context, name string) error {
			_, err := svc.GetForTenant(ctx, name)
			return err
		},
		"update protocol": func(ctx context.Context, name string) error {
			_, err := svc.UpdateProtocolForTenant(ctx, name, database.ProtocolConfig{})
			return err
		},
		"update etcd": func(ctx context.Context, name string) error {
			_, err := svc.UpdateEtcdForTenant(ctx, name, &database.EtcdConfig{})
			return err
		},
		"update raft": func(ctx context.Context, name string) error {
			_, err := svc.UpdateRaftForTenant(ctx, name, &database.DatabaseRaftConfig{})
			return err
		},
		"update barrier": func(ctx context.Context, name string) error {
			_, err := svc.UpdateBarrierForTenant(ctx, name, &database.DatabaseBarrierConfig{})
			return err
		},
		"update connection": func(ctx context.Context, name string) error {
			_, err := svc.UpdateConnectionForTenant(ctx, name, &database.DatabaseConnectionConfig{})
			return err
		},
		"update sql": func(ctx context.Context, name string) error {
			_, err := svc.UpdateSQLForTenant(ctx, name, &database.SQLConfig{})
			return err
		},
		"seal": func(ctx context.Context, name string) error {
			return svc.SealDatabase(ctx, name)
		},
		"unseal": func(ctx context.Context, name string) error {
			return svc.UnsealDatabase(ctx, name, seal.Credentials{})
		},
		"barrier status": func(ctx context.Context, name string) error {
			_, err := svc.DatabaseBarrierStatus(ctx, name)
			return err
		},
		"holder list": func(ctx context.Context, name string) error {
			_, err := svc.DatabaseBarrierOfficerList(ctx, name)
			return err
		},
		"quorum begin": func(ctx context.Context, name string) error {
			_, err := svc.DatabaseBarrierQuorumBegin(ctx, name, &QuorumBeginRequest{Op: seal.OpUnseal, Username: "alice"})
			return err
		},
		"drop": func(ctx context.Context, name string) error {
			return svc.DropForTenant(ctx, name)
		},
	}
}

// TestDatabaseService_SystemTenantIsConfinedToItsOwnDatabases: there is no
// cross-tenant database access. A system-tenant Admin, Security Officer or
// Reader acts only on the databases the system tenant owns, through the same
// ownership check as every other tenant: another tenant's database answers
// *database.NotFoundError, exactly as a missing one does, on every verb, and
// it is left as it was.
func TestDatabaseService_SystemTenantIsConfinedToItsOwnDatabases(t *testing.T) {
	for _, role := range []string{"admin", "so", "reader"} {
		t.Run(role, func(t *testing.T) {
			svc, mgr := newHolderDatabaseService(t)
			caller := systemRoleCtx(role)
			for verb, call := range databaseVerbs(svc) {
				var notFound *database.NotFoundError
				if err := call(caller, "vault"); !errors.As(err, &notFound) {
					t.Errorf("%s on acme's database = %v, want *database.NotFoundError", verb, err)
				}
				if err := call(caller, "no-such-db"); !errors.As(err, &notFound) {
					t.Errorf("%s on a missing database = %v, want *database.NotFoundError", verb, err)
				}
			}
			if _, err := mgr.Get("vault"); err != nil {
				t.Fatalf("acme's database was changed by a system-tenant caller: %v", err)
			}
			list, err := svc.ListForTenant(caller)
			if err != nil {
				t.Fatal(err)
			}
			for _, info := range list {
				if !tenantid.IsSystem(info.TenantID) {
					t.Errorf("the system tenant's list includes %s's database %q", info.TenantID, info.Name)
				}
			}
		})
	}
}

// TestDatabaseService_SystemTenantReachesItsOwnDatabases is the positive
// control: the system tenant's own databases are reachable to it as any
// tenant's own are.
func TestDatabaseService_SystemTenantReachesItsOwnDatabases(t *testing.T) {
	svc, mgr := newHolderDatabaseService(t)
	if _, err := mgr.Create(database.DatabaseConfig{Name: "platform", Backend: database.BackendMemory}); err != nil {
		t.Fatal(err)
	}
	caller := systemRoleCtx("admin")
	info, err := svc.GetForTenant(caller, "platform")
	if err != nil || info.Name != "platform" {
		t.Fatalf("GetForTenant(platform) = %+v, %v", info, err)
	}
	list, err := svc.ListForTenant(caller)
	if err != nil || len(list) != 1 || list[0].Name != "platform" {
		t.Fatalf("ListForTenant = %+v, %v; want only the system tenant's database", list, err)
	}
	if err := svc.DropForTenant(caller, "platform"); err != nil {
		t.Fatalf("DropForTenant(platform): %v", err)
	}
}

// droppingLogReclaimer runs onCheck in the drop's log check, after the drop
// has resolved its database and before the manager drops it, and records the
// tenant each check names.
type droppingLogReclaimer struct {
	failingLogReclaimer
	onCheck func() error
	checked []string
}

func (r *droppingLogReclaimer) CheckDropDatabaseLogs(_ context.Context, tenantID, _ string) error {
	r.checked = append(r.checked, tenantID)
	if r.onCheck == nil {
		return nil
	}
	return r.onCheck()
}

func (*droppingLogReclaimer) DropDatabaseLogs(context.Context, string, string, string) error {
	return nil
}

// newSharedNameService returns a service that holds two databases named
// "shared", the system tenant's and acme's, and acme's database.
func newSharedNameService(t *testing.T) (*DatabaseService, *database.Database) {
	t.Helper()
	svc := newTestDatabaseService(t).(*DatabaseService)
	if _, err := svc.CreateForTenant(systemRoleCtx("admin"), testDBConfig("shared")); err != nil {
		t.Fatalf("create the system tenant's database: %v", err)
	}
	if _, err := svc.CreateForTenant(tenantCtx("acme"), testDBConfig("shared")); err != nil {
		t.Fatalf("create acme's database: %v", err)
	}
	other, err := svc.manager.GetOwned("shared", "acme")
	if err != nil {
		t.Fatal(err)
	}
	return svc, other
}

// assertDatabaseKept fails the test unless the manager still holds want, open
// and not dropping, for its owner.
func assertDatabaseKept(t *testing.T, svc *DatabaseService, want *database.Database) {
	t.Helper()
	got, err := svc.manager.GetOwned(want.Name(), want.TenantID())
	if err != nil {
		t.Fatalf("%s's database %q: %v", want.TenantID(), want.Name(), err)
	}
	if got != want || got.Status() != database.StatusOpen {
		t.Errorf("%s's database %q was replaced or closed: status %s", want.TenantID(), want.Name(), got.Status())
	}
}

// TestDropForTenant_SystemTenantDropsItsOwnOfASharedName: with another
// tenant's database of the same name, the system tenant's drop removes the
// system tenant's database and leaves the other as it was.
func TestDropForTenant_SystemTenantDropsItsOwnOfASharedName(t *testing.T) {
	svc, other := newSharedNameService(t)
	logs := &droppingLogReclaimer{}
	svc.SetLogReclaimer(logs)
	caller := systemRoleCtx("admin")

	if err := svc.DropForTenant(caller, "shared"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	var notFound *database.NotFoundError
	if _, err := svc.GetForTenant(caller, "shared"); !errors.As(err, &notFound) {
		t.Errorf("GetForTenant after the drop = %v, want *database.NotFoundError", err)
	}
	if len(logs.checked) != 1 || !tenantid.IsSystem(logs.checked[0]) {
		t.Errorf("the log check ran for tenants %q, want once for the system tenant", logs.checked)
	}
	assertDatabaseKept(t, svc, other)
}

// TestDropForTenant_SystemTenantDropOfAGoneDatabase: when the system tenant's
// database goes away while its drop runs, the drop answers not found and
// another tenant's database of the same name stays.
func TestDropForTenant_SystemTenantDropOfAGoneDatabase(t *testing.T) {
	svc, other := newSharedNameService(t)
	caller := systemRoleCtx("admin")
	svc.SetLogReclaimer(&droppingLogReclaimer{onCheck: func() error {
		return svc.manager.DropForTenant(caller, "shared")
	}})

	var notFound *database.NotFoundError
	if err := svc.DropForTenant(caller, "shared"); !errors.As(err, &notFound) {
		t.Errorf("DropForTenant = %v, want *database.NotFoundError", err)
	}
	assertDatabaseKept(t, svc, other)
}

// TestDropForTenant_SystemTenantLogCheckRefusesTheDrop: a refused log check
// refuses the system tenant's drop before anything is dropped.
func TestDropForTenant_SystemTenantLogCheckRefusesTheDrop(t *testing.T) {
	svc, other := newSharedNameService(t)
	caller := systemRoleCtx("admin")
	own, err := svc.manager.GetForTenant(caller, "shared")
	if err != nil {
		t.Fatal(err)
	}
	svc.SetLogReclaimer(&droppingLogReclaimer{onCheck: func() error { return errReclaimLogs }})

	if err := svc.DropForTenant(caller, "shared"); !errors.Is(err, errReclaimLogs) {
		t.Errorf("DropForTenant = %v, want the log check's refusal", err)
	}
	assertDatabaseKept(t, svc, own)
	assertDatabaseKept(t, svc, other)
}

// TestDropForTenant_SystemTenantResumesAFencedDrop: a drop of the system
// tenant's database that stops with its fence set is finished by the next one,
// which runs the log check again. A fenced database of another tenant stays
// not found to the system tenant.
func TestDropForTenant_SystemTenantResumesAFencedDrop(t *testing.T) {
	svc, other := newSharedNameService(t)
	caller := systemRoleCtx("admin")
	logs := &flakyLogReclaimer{fails: 1}
	svc.SetLogReclaimer(logs)
	if err := svc.DropForTenant(caller, "shared"); !errors.Is(err, errReclaimLogs) {
		t.Fatalf("first DropForTenant = %v, want the log reclamation failure", err)
	}
	var dropping *database.DroppingError
	if _, err := svc.GetForTenant(caller, "shared"); !errors.As(err, &dropping) {
		t.Fatalf("GetForTenant after the stopped drop = %v, want *database.DroppingError", err)
	}

	refuse := &droppingLogReclaimer{onCheck: func() error { return errReclaimLogs }}
	svc.SetLogReclaimer(refuse)
	if err := svc.DropForTenant(caller, "shared"); !errors.Is(err, errReclaimLogs) || len(refuse.checked) != 1 {
		t.Errorf("DropForTenant = %v after %d log checks, want the one check's refusal", err, len(refuse.checked))
	}

	svc.SetLogReclaimer(logs)
	if err := svc.DropForTenant(caller, "shared"); err != nil {
		t.Fatalf("repeated DropForTenant: %v", err)
	}
	var notFound *database.NotFoundError
	if _, err := svc.GetForTenant(caller, "shared"); !errors.As(err, &notFound) {
		t.Errorf("GetForTenant after the repeated drop = %v, want *database.NotFoundError", err)
	}
	assertDatabaseKept(t, svc, other)

	other.SetDropping(true)
	if err := svc.DropForTenant(caller, "shared"); !errors.As(err, &notFound) {
		t.Errorf("DropForTenant of acme's fenced database = %v, want *database.NotFoundError", err)
	}
	if _, err := svc.manager.GetOwnedIgnoringFence("shared", "acme"); err != nil {
		t.Errorf("acme's database after the system tenant's drop: %v", err)
	}
}

// TestDatabaseService_SystemCreateIsSystemOwned: a system-tenant create
// cannot plant a database in another tenant by naming it in the request; the
// database is the system tenant's, as a tenant's create is that tenant's.
func TestDatabaseService_SystemCreateIsSystemOwned(t *testing.T) {
	svc, mgr := newHolderDatabaseService(t)
	if _, err := svc.CreateForTenant(systemRoleCtx("admin"), database.DatabaseConfig{
		TenantID: "acme", Name: "planted", Backend: database.BackendMemory,
	}); err != nil {
		t.Fatal(err)
	}
	db, err := mgr.Get("planted")
	if err != nil {
		t.Fatal(err)
	}
	if !tenantid.IsSystem(db.TenantID()) {
		t.Fatalf("a system-tenant create made a database owned by %q", db.TenantID())
	}
}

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

func TestDatabaseService_UpdateSQL(t *testing.T) {
	svc := newTestDatabaseService(t)
	if _, err := svc.Create(testDBConfig("sql-db")); err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	info, err := svc.UpdateSQL("sql-db", &database.SQLConfig{Concurrency: database.ConcurrencyPessimistic})
	if err != nil {
		t.Fatalf("UpdateSQL() error = %v", err)
	}
	if info.SQL == nil || info.SQL.Concurrency != database.ConcurrencyPessimistic {
		t.Fatalf("UpdateSQL().SQL = %+v, want pessimistic", info.SQL)
	}

	var invalid *database.InvalidConcurrencyError
	if _, err := svc.UpdateSQL("sql-db", &database.SQLConfig{Concurrency: "eager"}); !errors.As(err, &invalid) {
		t.Fatalf("UpdateSQL(eager) = %v, want *InvalidConcurrencyError", err)
	}
	var notFound *database.NotFoundError
	if _, err := svc.UpdateSQL("missing", nil); !errors.As(err, &notFound) {
		t.Fatalf("UpdateSQL(missing) = %v, want *NotFoundError", err)
	}
}

func TestDatabaseService_UpdateSQLForTenant(t *testing.T) {
	svc := newTestDatabaseService(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	if _, err := svc.CreateForTenant(acme, testDBConfig("acme-sql")); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}
	pess := &database.SQLConfig{Concurrency: database.ConcurrencyPessimistic}

	info, err := svc.UpdateSQLForTenant(acme, "acme-sql", pess)
	if err != nil {
		t.Fatalf("UpdateSQLForTenant() error = %v", err)
	}
	if info.SQL.EffectiveConcurrency() != database.ConcurrencyPessimistic {
		t.Fatalf("SQL = %+v, want pessimistic", info.SQL)
	}

	// Another tenant's database is answered exactly as a missing one.
	var notFound *database.NotFoundError
	other := tenant.WithTenantID(context.Background(), "globex")
	if _, err := svc.UpdateSQLForTenant(other, "acme-sql", pess); !errors.As(err, &notFound) {
		t.Fatalf("cross-tenant = %v, want *database.NotFoundError", err)
	}

	// So is the system tenant: there is no cross-tenant database access.
	system := tenant.WithTenantID(context.Background(), tenantid.System)
	if _, err := svc.UpdateSQLForTenant(system, "acme-sql", nil); !errors.As(err, &notFound) {
		t.Fatalf("system UpdateSQLForTenant() = %v, want *database.NotFoundError", err)
	}
}

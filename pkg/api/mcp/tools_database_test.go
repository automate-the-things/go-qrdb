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
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// Mock: DatabaseServicer
// ---------------------------------------------------------------------------

// mockDatabaseService implements service.DatabaseServicer for testing.
type mockDatabaseService struct {
	createFn           func(cfg database.DatabaseConfig) (*database.DatabaseInfo, error)
	getFn              func(name string) (*database.DatabaseInfo, error)
	listFn             func() ([]database.DatabaseInfo, error)
	dropFn             func(name string) error
	updateProtocolFn   func(name string, proto database.ProtocolConfig) (*database.DatabaseInfo, error)
	updateEtcdFn       func(name string, cfg *database.EtcdConfig) (*database.DatabaseInfo, error)
	updateRaftFn       func(name string, cfg *database.DatabaseRaftConfig) (*database.DatabaseInfo, error)
	updateBarrierFn    func(name string, cfg *database.DatabaseBarrierConfig) (*database.DatabaseInfo, error)
	updateConnectionFn func(name string, cfg *database.DatabaseConnectionConfig) (*database.DatabaseInfo, error)
	scaleFn            func(name string, targetReplicas int) (*database.DatabaseInfo, error)
}

func newMockDatabaseService() *mockDatabaseService {
	return &mockDatabaseService{}
}

func (m *mockDatabaseService) Create(cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if m.createFn != nil {
		return m.createFn(cfg)
	}
	return &database.DatabaseInfo{
		Name:    cfg.Name,
		Backend: cfg.Backend,
		Status:  database.StatusOpen,
	}, nil
}

func (m *mockDatabaseService) Get(name string) (*database.DatabaseInfo, error) {
	if m.getFn != nil {
		return m.getFn(name)
	}
	return &database.DatabaseInfo{
		Name:    name,
		Backend: database.BackendPebble,
		Status:  database.StatusOpen,
	}, nil
}

func (m *mockDatabaseService) List() ([]database.DatabaseInfo, error) {
	if m.listFn != nil {
		return m.listFn()
	}
	return []database.DatabaseInfo{
		{
			Name:    "testdb",
			Backend: database.BackendPebble,
			Status:  database.StatusOpen,
		},
	}, nil
}

func (m *mockDatabaseService) Drop(_ context.Context, name string) error {
	if m.dropFn != nil {
		return m.dropFn(name)
	}
	return nil
}

func (m *mockDatabaseService) UpdateProtocol(name string, proto database.ProtocolConfig) (*database.DatabaseInfo, error) {
	if m.updateProtocolFn != nil {
		return m.updateProtocolFn(name, proto)
	}
	return &database.DatabaseInfo{
		Name:     name,
		Backend:  database.BackendPebble,
		Status:   database.StatusOpen,
		Protocol: proto,
	}, nil
}

func (m *mockDatabaseService) UpdateEtcd(name string, cfg *database.EtcdConfig) (*database.DatabaseInfo, error) {
	if m.updateEtcdFn != nil {
		return m.updateEtcdFn(name, cfg)
	}
	return &database.DatabaseInfo{Name: name, Status: database.StatusOpen}, nil
}

func (m *mockDatabaseService) UpdateRaft(name string, cfg *database.DatabaseRaftConfig) (*database.DatabaseInfo, error) {
	if m.updateRaftFn != nil {
		return m.updateRaftFn(name, cfg)
	}
	return &database.DatabaseInfo{Name: name, Status: database.StatusOpen}, nil
}

func (m *mockDatabaseService) UpdateBarrier(name string, cfg *database.DatabaseBarrierConfig) (*database.DatabaseInfo, error) {
	if m.updateBarrierFn != nil {
		return m.updateBarrierFn(name, cfg)
	}
	return &database.DatabaseInfo{Name: name, Status: database.StatusOpen}, nil
}

func (m *mockDatabaseService) UpdateConnection(name string, cfg *database.DatabaseConnectionConfig) (*database.DatabaseInfo, error) {
	if m.updateConnectionFn != nil {
		return m.updateConnectionFn(name, cfg)
	}
	return &database.DatabaseInfo{Name: name, Status: database.StatusOpen}, nil
}

func (m *mockDatabaseService) SealDatabase(_ context.Context, _ string) error {
	return nil
}

func (m *mockDatabaseService) UnsealDatabase(_ context.Context, _ string, _ seal.Credentials) error {
	return nil
}

// DatabaseBarrierStatus adapts databaseBarrierStatusSeal to the service
// interface, with no cluster seal state.
func (m *mockDatabaseService) DatabaseBarrierStatus(ctx context.Context, name string) (*service.DatabaseBarrierStatusInfo, error) {
	st, err := m.databaseBarrierStatusSeal(ctx, name)
	if st == nil {
		return nil, err
	}
	return &service.DatabaseBarrierStatusInfo{BarrierStatus: st}, err
}

func (m *mockDatabaseService) databaseBarrierStatusSeal(_ context.Context, _ string) (*seal.BarrierStatus, error) {
	return &seal.BarrierStatus{}, nil
}

// The *ForTenant methods delegate to the plain methods, mirroring the real
// DatabaseService's scope routing for the system tenant (no tenant in the test
// context), so handlers calling the ctx-aware path exercise the same behavior.
func (m *mockDatabaseService) CreateForTenant(_ context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	return m.Create(cfg)
}

func (m *mockDatabaseService) GetForTenant(_ context.Context, name string) (*database.DatabaseInfo, error) {
	return m.Get(name)
}

func (m *mockDatabaseService) ListForTenant(_ context.Context) ([]database.DatabaseInfo, error) {
	return m.List()
}

func (m *mockDatabaseService) DropForTenant(_ context.Context, name string) error {
	return m.Drop(context.Background(), name)
}

func (m *mockDatabaseService) UpdateProtocolForTenant(_ context.Context, name string, proto database.ProtocolConfig) (*database.DatabaseInfo, error) {
	return m.UpdateProtocol(name, proto)
}

func (m *mockDatabaseService) UpdateEtcdForTenant(_ context.Context, name string, cfg *database.EtcdConfig) (*database.DatabaseInfo, error) {
	return m.UpdateEtcd(name, cfg)
}

func (m *mockDatabaseService) UpdateRaftForTenant(_ context.Context, name string, cfg *database.DatabaseRaftConfig) (*database.DatabaseInfo, error) {
	return m.UpdateRaft(name, cfg)
}

func (m *mockDatabaseService) UpdateBarrierForTenant(_ context.Context, name string, cfg *database.DatabaseBarrierConfig) (*database.DatabaseInfo, error) {
	return m.UpdateBarrier(name, cfg)
}

func (m *mockDatabaseService) UpdateConnectionForTenant(_ context.Context, name string, cfg *database.DatabaseConnectionConfig) (*database.DatabaseInfo, error) {
	return m.UpdateConnection(name, cfg)
}

func (m *mockDatabaseService) UpdateSQL(name string, sqlCfg *database.SQLConfig) (*database.DatabaseInfo, error) {
	return &database.DatabaseInfo{Name: name, SQL: sqlCfg}, nil
}

func (m *mockDatabaseService) UpdateSQLForTenant(_ context.Context, name string, sqlCfg *database.SQLConfig) (*database.DatabaseInfo, error) {
	return m.UpdateSQL(name, sqlCfg)
}

func (m *mockDatabaseService) UpdateCompactionForTenant(_ context.Context, name string, policy *compaction.Policy) (*database.DatabaseInfo, error) {
	return &database.DatabaseInfo{Name: name, Compaction: policy}, nil
}

func (m *mockDatabaseService) ScaleForTenant(_ context.Context, name string, targetReplicas int) (*database.DatabaseInfo, error) {
	if m.scaleFn != nil {
		return m.scaleFn(name, targetReplicas)
	}
	return &database.DatabaseInfo{Name: name, Replicas: targetReplicas, Status: database.StatusOpen}, nil
}

// ---------------------------------------------------------------------------
// Tool registration
// ---------------------------------------------------------------------------

func TestDatabaseTools_Registration(t *testing.T) {
	dbSvc := newMockDatabaseService()
	tools := databaseTools(dbSvc)

	expectedNames := []string{
		"qrdb_database_create",
		"qrdb_database_list",
		"qrdb_database_get",
		"qrdb_database_drop",
		"qrdb_database_update_protocol",
		"qrdb_database_update_etcd",
		"qrdb_database_update_raft",
		"qrdb_database_scale",
		"qrdb_database_update_barrier",
		"qrdb_database_update_connection",
		"qrdb_database_update_sql",
		"qrdb_database_update_compaction",
		"qrdb_database_seal",
		"qrdb_database_unseal",
		"qrdb_database_barrier_status",
		"qrdb_database_barrier_officer_register",
		"qrdb_database_barrier_officer_list",
		"qrdb_database_barrier_shamir_initialize",
		"qrdb_database_barrier_share_claim_begin",
		"qrdb_database_barrier_share_claim_complete",
		"qrdb_database_barrier_quorum_begin",
		"qrdb_database_barrier_quorum_submit",
		"qrdb_database_barrier_rekey_start",
		"qrdb_database_barrier_officer_revoke",
		"qrdb_database_barrier_officer_unenrol",
	}

	if len(tools) != len(expectedNames) {
		t.Fatalf("expected %d tools, got %d", len(expectedNames), len(tools))
	}

	for i, name := range expectedNames {
		if tools[i].Tool.Name != name {
			t.Errorf("tool[%d]: got %q, want %q", i, tools[i].Tool.Name, name)
		}
	}
}

func TestServer_WithDatabaseService(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := newMockAdminService()
	dbSvc := newMockDatabaseService()

	s := NewServer(kvSvc, adminSvc, ":0", WithDatabaseService(dbSvc))

	if s.dbSvc != dbSvc {
		t.Error("database service not set on server")
	}

	registeredTools := s.MCPServer().ListTools()
	dbToolNames := []string{
		"qrdb_database_create",
		"qrdb_database_list",
		"qrdb_database_get",
		"qrdb_database_drop",
		"qrdb_database_update_protocol",
	}
	for _, name := range dbToolNames {
		if _, ok := registeredTools[name]; !ok {
			t.Errorf("tool %q not registered", name)
		}
	}
}

// ---------------------------------------------------------------------------
// database_create
// ---------------------------------------------------------------------------

func TestHandleDatabaseCreate_Success(t *testing.T) {
	dbSvc := newMockDatabaseService()
	handler := handleDatabaseCreate(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name":    "mydb",
		"backend": "pebble",
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handleDatabaseCreate: %v", err)
	}

	text := resultText(t, result)
	var info database.DatabaseInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}

	if info.Name != "mydb" {
		t.Errorf("name: got %q, want %q", info.Name, "mydb")
	}

	if info.Backend != database.BackendPebble {
		t.Errorf("backend: got %q, want %q", info.Backend, database.BackendPebble)
	}
	if info.Status != database.StatusOpen {
		t.Errorf("status: got %q, want %q", info.Status, database.StatusOpen)
	}
}

// TestHandleDatabaseCreate_WithEtcd pins the parity fix for a review-found
// bug: handleDatabaseCreate never read an "etcd"/"etcd_listen_addr" tool
// argument at all, so "database create" with etcd requested silently
// dropped it on every build -- gRPC and QUIC already carried it through
// their own create paths. See sdk/go/conformance's
// TestDatabaseCreate_WithEtcd_EveryTransport for the cross-transport
// version of this same check.
func TestHandleDatabaseCreate_WithEtcd(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.createFn = func(cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
		return &database.DatabaseInfo{
			Name:     cfg.Name,
			Backend:  cfg.Backend,
			Status:   database.StatusOpen,
			Protocol: cfg.Protocol,
		}, nil
	}
	handler := handleDatabaseCreate(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name":             "etcddb",
		"backend":          "pebble",
		"etcd":             true,
		"etcd_listen_addr": "127.0.0.1:2379",
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handleDatabaseCreate: %v", err)
	}

	// Unmarshal into transport.DatabaseInfo, not database.DatabaseInfo: the
	// handler's response goes through dbwire.Info, whose EtcdProtocolConfig
	// carries "listenAddr" (camelCase), while database.EtcdConfig's own JSON
	// tag is "listen_addr" -- the two types share enough field names (name,
	// engine, backend, status) that using the wrong one still passes for
	// those, which is what let this specific field go unnoticed.
	text := resultText(t, result)
	var info transport.DatabaseInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}

	if info.Protocol.Etcd == nil {
		t.Fatal("protocol.Etcd is nil, want an enabled etcd config")
	}
	if !info.Protocol.Etcd.Enabled {
		t.Error("protocol.Etcd.Enabled = false, want true")
	}
	if info.Protocol.Etcd.ListenAddr != "127.0.0.1:2379" {
		t.Errorf("protocol.Etcd.ListenAddr = %q, want %q", info.Protocol.Etcd.ListenAddr, "127.0.0.1:2379")
	}
}

func TestHandleDatabaseCreate_MissingName(t *testing.T) {
	dbSvc := newMockDatabaseService()
	handler := handleDatabaseCreate(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"backend": "pebble",
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !result.IsError {
		t.Error("expected error result for missing name")
	}
}

func TestHandleDatabaseCreate_MissingBackend(t *testing.T) {
	// An omitted backend is not refused: the service receives an empty
	// backend and the node resolves its database_defaults backend.
	dbSvc := newMockDatabaseService()
	var got *database.DatabaseConfig
	dbSvc.createFn = func(cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
		got = &cfg
		return &database.DatabaseInfo{Name: cfg.Name, Status: database.StatusOpen}, nil
	}
	handler := handleDatabaseCreate(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name": "mydb",
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Fatalf("create without backend refused: %s", resultText(t, result))
	}
	if got == nil {
		t.Fatal("create without backend never reached the service")
	}
	if got.Backend != "" {
		t.Errorf("backend sent = %q, want empty (node default)", got.Backend)
	}
}

// TestDatabaseRaftTools_UnknownArgRefused pins OD-13's generic rule: an
// argument the tool does not declare -- a stray "engine" (the removed
// per-database engine selector) or a caller-chosen "raft_shard_id" (shard IDs
// are cluster-issued, never caller-supplied) -- is refused outright rather
// than silently dropped.
func TestDatabaseRaftTools_UnknownArgRefused(t *testing.T) {
	dbSvc := newMockDatabaseService()
	handler := handleDatabaseCreate(dbSvc)

	for _, tt := range []struct {
		name string
		args map[string]any
	}{
		{"stale engine", map[string]any{"name": "mydb", "backend": "pebble", "engine": "kv"}},
		{"caller-chosen shard id", map[string]any{"name": "mydb", "backend": "raft", "raft_shard_id": float64(1)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := buildCallToolRequest(t, "qrdb_database_create", tt.args)
			_, err := handler(context.Background(), req)
			var toolErr *ToolError
			if !errors.As(err, &toolErr) {
				t.Fatalf("expected *ToolError, got %T: %v", err, err)
			}
			var unknownErr *wire.UnknownArgumentError
			if !errors.As(err, &unknownErr) {
				t.Fatalf("expected *wire.UnknownArgumentError, got %T: %v", err, err)
			}
		})
	}
}

func TestHandleDatabaseCreate_ServiceError(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.createFn = func(_ database.DatabaseConfig) (*database.DatabaseInfo, error) {
		return nil, &database.AlreadyExistsError{Name: "mydb"}
	}
	handler := handleDatabaseCreate(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name":    "mydb",
		"backend": "pebble",
	})

	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service")
	}

	var toolErr *ToolError
	if !errors.As(err, &toolErr) {
		t.Errorf("expected *ToolError, got %T", err)
	}
	if toolErr.Tool != "qrdb_database_create" {
		t.Errorf("tool name: got %q, want %q", toolErr.Tool, "qrdb_database_create")
	}

	var existsErr *database.AlreadyExistsError
	if !errors.As(err, &existsErr) {
		t.Error("expected AlreadyExistsError through ToolError chain")
	}
}

// ---------------------------------------------------------------------------
// database_list
// ---------------------------------------------------------------------------

func TestHandleDatabaseList_Success(t *testing.T) {
	dbSvc := newMockDatabaseService()
	handler := handleDatabaseList(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_list", nil)

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handleDatabaseList: %v", err)
	}

	text := resultText(t, result)
	var infos []database.DatabaseInfo
	if jsonErr := json.Unmarshal([]byte(text), &infos); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}

	if len(infos) != 1 {
		t.Fatalf("expected 1 database, got %d", len(infos))
	}
	if infos[0].Name != "testdb" {
		t.Errorf("name: got %q, want %q", infos[0].Name, "testdb")
	}
}

func TestHandleDatabaseList_ServiceError(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.listFn = func() ([]database.DatabaseInfo, error) {
		return nil, errors.New("internal error")
	}
	handler := handleDatabaseList(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_list", nil)

	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service")
	}

	var toolErr *ToolError
	if !errors.As(err, &toolErr) {
		t.Errorf("expected *ToolError, got %T", err)
	}
	if toolErr.Tool != "qrdb_database_list" {
		t.Errorf("tool name: got %q, want %q", toolErr.Tool, "qrdb_database_list")
	}
}

// ---------------------------------------------------------------------------
// database_get
// ---------------------------------------------------------------------------

func TestHandleDatabaseGet_Success(t *testing.T) {
	dbSvc := newMockDatabaseService()
	handler := handleDatabaseGet(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_get", map[string]any{
		"name": "testdb",
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handleDatabaseGet: %v", err)
	}

	text := resultText(t, result)
	var info database.DatabaseInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}

	if info.Name != "testdb" {
		t.Errorf("name: got %q, want %q", info.Name, "testdb")
	}

	if info.Status != database.StatusOpen {
		t.Errorf("status: got %q, want %q", info.Status, database.StatusOpen)
	}
}

func TestHandleDatabaseGet_MissingName(t *testing.T) {
	dbSvc := newMockDatabaseService()
	handler := handleDatabaseGet(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_get", map[string]any{})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !result.IsError {
		t.Error("expected error result for missing name")
	}
}

func TestHandleDatabaseGet_ServiceError(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.getFn = func(name string) (*database.DatabaseInfo, error) {
		return nil, &database.NotFoundError{Name: name}
	}
	handler := handleDatabaseGet(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_get", map[string]any{
		"name": "nonexistent",
	})

	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service")
	}

	var toolErr *ToolError
	if !errors.As(err, &toolErr) {
		t.Errorf("expected *ToolError, got %T", err)
	}
	if toolErr.Tool != "qrdb_database_get" {
		t.Errorf("tool name: got %q, want %q", toolErr.Tool, "qrdb_database_get")
	}

	var notFoundErr *database.NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Error("expected NotFoundError through ToolError chain")
	}
}

// ---------------------------------------------------------------------------
// database_drop
// ---------------------------------------------------------------------------

func TestHandleDatabaseDrop_Success(t *testing.T) {
	dbSvc := newMockDatabaseService()
	handler := handleDatabaseDrop(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_drop", map[string]any{
		"name": "testdb",
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handleDatabaseDrop: %v", err)
	}

	text := resultText(t, result)
	if text != "ok" {
		t.Errorf("expected 'ok', got %q", text)
	}
}

func TestHandleDatabaseDrop_MissingName(t *testing.T) {
	dbSvc := newMockDatabaseService()
	handler := handleDatabaseDrop(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_drop", map[string]any{})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !result.IsError {
		t.Error("expected error result for missing name")
	}
}

func TestHandleDatabaseDrop_ServiceError(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.dropFn = func(name string) error {
		return &database.NotFoundError{Name: name}
	}
	handler := handleDatabaseDrop(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_drop", map[string]any{
		"name": "nonexistent",
	})

	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service")
	}

	var toolErr *ToolError
	if !errors.As(err, &toolErr) {
		t.Errorf("expected *ToolError, got %T", err)
	}
	if toolErr.Tool != "qrdb_database_drop" {
		t.Errorf("tool name: got %q, want %q", toolErr.Tool, "qrdb_database_drop")
	}

	var notFoundErr *database.NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Error("expected NotFoundError through ToolError chain")
	}
}

// ---------------------------------------------------------------------------
// database_create: raft and discovery configuration
// ---------------------------------------------------------------------------

func TestHandleDatabaseCreate_WithRaftDistributed(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.createFn = func(cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
		return &database.DatabaseInfo{
			Name:    cfg.Name,
			Backend: cfg.Backend,
			Status:  database.StatusOpen,
			Raft:    cfg.Raft,
		}, nil
	}
	handler := handleDatabaseCreate(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name":                 "raft-db",
		"backend":              "raft",
		"raft_cluster_mode":    "distributed",
		"raft_replica_id":      float64(1),
		"raft_address":         "localhost:63001",
		"discovery_method":     "static",
		"static_shared_secret": "my-secret",
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handleDatabaseCreate: %v", err)
	}

	text := resultText(t, result)
	var info database.DatabaseInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}

	if info.Raft == nil {
		t.Fatal("raft config should not be nil")
	}
	if info.Raft.ClusterMode != database.RaftDistributed {
		t.Errorf("cluster mode: got %q, want %q", info.Raft.ClusterMode, database.RaftDistributed)
	}
	// raft_shard_id is not a parameter of the tool -- a caller cannot name a
	// shard -- so it is never sent; see TestDatabaseRaftTools_UnknownArgRefused
	// for what happens if one is.
	if info.Raft.ReplicaID != 1 {
		t.Errorf("replica id: got %d, want 1", info.Raft.ReplicaID)
	}
	if info.Raft.RaftAddress != "localhost:63001" {
		t.Errorf("raft address: got %q, want %q", info.Raft.RaftAddress, "localhost:63001")
	}
	if info.Raft.Discovery != database.DiscoveryStatic {
		t.Errorf("discovery: got %q, want %q", info.Raft.Discovery, database.DiscoveryStatic)
	}
	if info.Raft.Static == nil {
		t.Fatal("static config should not be nil")
	}
	if strings.Contains(text, "my-secret") || !strings.Contains(text, `"sharedSecretSet":true`) {
		t.Errorf("static shared secret: want it reported set and never returned, got %s", text)
	}
}

func TestHandleDatabaseCreate_WithMulticastDiscovery(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.createFn = func(cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
		return &database.DatabaseInfo{
			Name:    cfg.Name,
			Backend: cfg.Backend,
			Status:  database.StatusOpen,
			Raft:    cfg.Raft,
		}, nil
	}
	handler := handleDatabaseCreate(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name":                    "multicast-db",
		"backend":                 "raft",
		"raft_cluster_mode":       "distributed",
		"raft_replica_id":         float64(1),
		"raft_address":            "localhost:63002",
		"discovery_method":        "multicast",
		"multicast_shared_secret": "hmac-secret",
		"multicast_group":         "239.255.77.77:63777",
		"multicast_interface":     "eth0",
		"multicast_min_peers":     float64(3),
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handleDatabaseCreate: %v", err)
	}

	text := resultText(t, result)
	var info database.DatabaseInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}

	if info.Raft == nil {
		t.Fatal("raft config should not be nil")
	}
	if info.Raft.Discovery != database.DiscoveryMulticast {
		t.Errorf("discovery: got %q, want %q", info.Raft.Discovery, database.DiscoveryMulticast)
	}
	if info.Raft.Multicast == nil {
		t.Fatal("multicast config should not be nil")
	}
	if strings.Contains(text, "hmac-secret") || !strings.Contains(text, `"sharedSecretSet":true`) {
		t.Errorf("multicast shared secret: want it reported set and never returned, got %s", text)
	}
	if info.Raft.Multicast.MulticastGroup != "239.255.77.77:63777" {
		t.Errorf("multicast group: got %q, want %q", info.Raft.Multicast.MulticastGroup, "239.255.77.77:63777")
	}
	if info.Raft.Multicast.Interface != "eth0" {
		t.Errorf("interface: got %q, want %q", info.Raft.Multicast.Interface, "eth0")
	}
	if info.Raft.Multicast.MinPeers != 3 {
		t.Errorf("min peers: got %d, want 3", info.Raft.Multicast.MinPeers)
	}
}

func TestHandleDatabaseCreate_WithDNSDiscovery(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.createFn = func(cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
		return &database.DatabaseInfo{
			Name:    cfg.Name,
			Backend: cfg.Backend,
			Status:  database.StatusOpen,
			Raft:    cfg.Raft,
		}, nil
	}
	handler := handleDatabaseCreate(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name":              "dns-db",
		"backend":           "raft",
		"raft_cluster_mode": "distributed",
		"raft_replica_id":   float64(1),
		"raft_address":      "localhost:63003",
		"discovery_method":  "dns",
		"dns_domain":        "qrdb.example.com",
		"dns_service":       "qrdb",
		"dns_proto":         "udp",
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handleDatabaseCreate: %v", err)
	}

	text := resultText(t, result)
	var info database.DatabaseInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}

	if info.Raft == nil {
		t.Fatal("raft config should not be nil")
	}
	if info.Raft.Discovery != database.DiscoveryDNS {
		t.Errorf("discovery: got %q, want %q", info.Raft.Discovery, database.DiscoveryDNS)
	}
	if info.Raft.DNS == nil {
		t.Fatal("dns config should not be nil")
	}
	if info.Raft.DNS.Domain != "qrdb.example.com" {
		t.Errorf("domain: got %q, want %q", info.Raft.DNS.Domain, "qrdb.example.com")
	}
	if info.Raft.DNS.Service != "qrdb" {
		t.Errorf("service: got %q, want %q", info.Raft.DNS.Service, "qrdb")
	}
	if info.Raft.DNS.Proto != "udp" {
		t.Errorf("proto: got %q, want %q", info.Raft.DNS.Proto, "udp")
	}
}

func TestHandleDatabaseCreate_WithTokenDiscovery(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.createFn = func(cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
		return &database.DatabaseInfo{
			Name:    cfg.Name,
			Backend: cfg.Backend,
			Status:  database.StatusOpen,
			Raft:    cfg.Raft,
		}, nil
	}
	handler := handleDatabaseCreate(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name":               "token-db",
		"backend":            "raft",
		"raft_cluster_mode":  "distributed",
		"raft_replica_id":    float64(1),
		"raft_address":       "localhost:63004",
		"discovery_method":   "token",
		"token_endpoint":     "https://discovery.example.com/v1/cluster",
		"token_value":        "bootstrap-token-abc123",
		"token_cluster_size": float64(5),
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handleDatabaseCreate: %v", err)
	}

	text := resultText(t, result)
	var info database.DatabaseInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}

	if info.Raft == nil {
		t.Fatal("raft config should not be nil")
	}
	if info.Raft.Discovery != database.DiscoveryToken {
		t.Errorf("discovery: got %q, want %q", info.Raft.Discovery, database.DiscoveryToken)
	}
	if info.Raft.Token == nil {
		t.Fatal("token config should not be nil")
	}
	if info.Raft.Token.Endpoint != "https://discovery.example.com/v1/cluster" {
		t.Errorf("endpoint: got %q, want %q", info.Raft.Token.Endpoint, "https://discovery.example.com/v1/cluster")
	}
	if strings.Contains(text, "bootstrap-token-abc123") || !strings.Contains(text, `"tokenSet":true`) {
		t.Errorf("bootstrap token: want it reported set and never returned, got %s", text)
	}
	if info.Raft.Token.ClusterSize != 5 {
		t.Errorf("cluster size: got %d, want 5", info.Raft.Token.ClusterSize)
	}
}

func TestHandleDatabaseCreate_NoRaftConfig(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.createFn = func(cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
		return &database.DatabaseInfo{
			Name:    cfg.Name,
			Backend: cfg.Backend,
			Status:  database.StatusOpen,
			Raft:    cfg.Raft,
		}, nil
	}
	handler := handleDatabaseCreate(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name":    "simple-db",
		"backend": "pebble",
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handleDatabaseCreate: %v", err)
	}

	text := resultText(t, result)
	var info database.DatabaseInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}

	if info.Raft != nil {
		t.Errorf("raft config should be nil for non-raft create, got %+v", info.Raft)
	}
	if info.Name != "simple-db" {
		t.Errorf("name: got %q, want %q", info.Name, "simple-db")
	}
}

func TestHandleDatabaseCreate_RaftWithoutDiscovery(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.createFn = func(cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
		return &database.DatabaseInfo{
			Name:    cfg.Name,
			Backend: cfg.Backend,
			Status:  database.StatusOpen,
			Raft:    cfg.Raft,
		}, nil
	}
	handler := handleDatabaseCreate(dbSvc)

	req := buildCallToolRequest(t, "qrdb_database_create", map[string]any{
		"name":              "raft-no-discovery",
		"backend":           "raft",
		"raft_cluster_mode": "distributed",
		"raft_replica_id":   float64(1),
		"raft_address":      "localhost:63001",
	})

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handleDatabaseCreate: %v", err)
	}

	text := resultText(t, result)
	var info database.DatabaseInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}

	if info.Raft == nil {
		t.Fatal("raft config should not be nil")
	}
	if info.Raft.ClusterMode != database.RaftDistributed {
		t.Errorf("cluster mode: got %q, want %q", info.Raft.ClusterMode, database.RaftDistributed)
	}
	// Discovery should be empty when not specified; DatabaseRaftConfig.Validate
	// defaults to static, but the MCP handler does not call Validate.
	if info.Raft.Discovery != "" {
		t.Errorf("discovery: got %q, want empty string", info.Raft.Discovery)
	}
	if info.Raft.Static != nil {
		t.Errorf("static config should be nil when discovery not specified, got %+v", info.Raft.Static)
	}
}

func TestHandleDatabaseScale(t *testing.T) {
	dbSvc := newMockDatabaseService()
	var gotName string
	var gotReplicas int
	dbSvc.scaleFn = func(name string, targetReplicas int) (*database.DatabaseInfo, error) {
		if name == "missing" {
			return nil, &database.NotFoundError{Name: name}
		}
		gotName, gotReplicas = name, targetReplicas
		return &database.DatabaseInfo{Name: name, Replicas: targetReplicas, Status: database.StatusOpen}, nil
	}
	h := handleDatabaseScale(dbSvc)

	res, err := h(context.Background(), buildCallToolRequest(t, "qrdb_database_scale", map[string]any{
		"name": "orders", "target_replicas": float64(5),
	}))
	if err != nil {
		t.Fatalf("scale: %v", err)
	}
	if gotName != "orders" || gotReplicas != 5 {
		t.Fatalf("service saw (%q, %d), want (orders, 5)", gotName, gotReplicas)
	}
	var info struct {
		Name     string `json:"name"`
		Replicas int    `json:"replicas"`
		Status   string `json:"status"`
	}
	if err := json.Unmarshal([]byte(resultText(t, res)), &info); err != nil {
		t.Fatalf("decode %q: %v", resultText(t, res), err)
	}
	if info.Name != "orders" || info.Replicas != 5 || info.Status != string(database.StatusOpen) {
		t.Fatalf("info = %+v", info)
	}

	res, err = h(context.Background(), buildCallToolRequest(t, "qrdb_database_scale", map[string]any{"target_replicas": float64(3)}))
	if err != nil || res == nil || !res.IsError {
		t.Fatalf("missing name: res=%+v err=%v, want an argument refusal", res, err)
	}

	_, err = h(context.Background(), buildCallToolRequest(t, "qrdb_database_scale", map[string]any{"name": "missing", "target_replicas": float64(3)}))
	var nf *database.NotFoundError
	var te *ToolError
	if !errors.As(err, &nf) || !errors.As(err, &te) || te.Tool != "qrdb_database_scale" {
		t.Fatalf("err = %v, want ToolError(qrdb_database_scale) wrapping NotFoundError", err)
	}
}

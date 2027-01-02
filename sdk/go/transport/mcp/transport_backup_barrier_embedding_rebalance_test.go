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

// Backup, database barrier, credential, embedding and rebalance calls of the
// MCP transport:
//   - transport_backup.go (all backup methods + toBackupInfo)
//   - transport_database_barrier.go (SealDatabase, UnsealDatabase, DatabaseBarrierStatus)
//   - transport_credentials.go CredentialStore + CredentialRetrieve
//   - transport_embedding.go (Embed, BatchEmbed, ListEmbeddingModels, toTransport)
//   - transport_rebalance.go (GetShardStats, CreateRebalancePlan, ExecuteRebalance,
//     GetImbalanceReport, toRebalancePlan, planToMCP)

package mcp

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// Mock service implementations
// ---------------------------------------------------------------------------

// minimalBackupSvc satisfies service.BackupServicer.
type minimalBackupSvc struct {
	createErr  error
	listErr    error
	getErr     error
	deleteErr  error
	restoreErr error
	verifyErr  error

	created  service.BackupOptions  // options of the last CreateBackup
	restored service.RestoreOptions // options of the last RestoreBackup
}

var _ service.BackupServicer = (*minimalBackupSvc)(nil)

func newMinimalBackupSvc() *minimalBackupSvc { return &minimalBackupSvc{} }

func (m *minimalBackupSvc) CreateBackup(_ context.Context, opts service.BackupOptions) (*service.BackupInfo, error) {
	m.created = opts
	if m.createErr != nil {
		return nil, m.createErr
	}
	return &service.BackupInfo{
		ID:          "bk-1",
		Timestamp:   time.Now(),
		Size:        1024,
		ShardCount:  2,
		Status:      service.BackupStatusComplete,
		Checksum:    "abc123",
		Destination: opts.Destination,
	}, nil
}

func (m *minimalBackupSvc) ListBackups(_ context.Context) ([]service.BackupInfo, error) {
	if m.listErr != nil {
		return nil, m.listErr
	}
	return []service.BackupInfo{{ID: "bk-1", Status: service.BackupStatusComplete}}, nil
}

func (m *minimalBackupSvc) GetBackup(_ context.Context, id string) (*service.BackupInfo, error) {
	if m.getErr != nil {
		return nil, m.getErr
	}
	return &service.BackupInfo{ID: id, Status: service.BackupStatusComplete}, nil
}

func (m *minimalBackupSvc) DeleteBackup(_ context.Context, _ string) error {
	return m.deleteErr
}

func (m *minimalBackupSvc) RestoreBackup(_ context.Context, opts service.RestoreOptions) (*service.RestoreResult, error) {
	m.restored = opts
	if m.restoreErr != nil {
		return nil, m.restoreErr
	}
	return &service.RestoreResult{BackupID: "bk-1", ShardsRestored: 2}, nil
}

func (m *minimalBackupSvc) VerifyBackup(_ context.Context, id string) (*service.VerifyResult, error) {
	if m.verifyErr != nil {
		return nil, m.verifyErr
	}
	return &service.VerifyResult{Valid: true, ChecksumMatch: true}, nil
}

// minimalRebalanceSvc satisfies service.RebalanceServicer.
type minimalRebalanceSvc struct {
	shardStatsErr      error
	createPlanErr      error
	executeErr         error
	imbalanceReportErr error

	planned  *service.RebalancePlanOptions // options of the last CreateRebalancePlan
	executed *service.RebalancePlanResult  // plan of the last ExecuteRebalance
}

var _ service.RebalanceServicer = (*minimalRebalanceSvc)(nil)

func newMinimalRebalanceSvc() *minimalRebalanceSvc { return &minimalRebalanceSvc{} }

func (m *minimalRebalanceSvc) GetShardStats(_ context.Context, shardID uint64) (*service.ShardStats, error) {
	if m.shardStatsErr != nil {
		return nil, m.shardStatsErr
	}
	return &service.ShardStats{ShardID: shardID, KeyCount: 100, ByteCount: 2048, LeaderID: 1, ReplicaCount: 3}, nil
}

func (m *minimalRebalanceSvc) CreateRebalancePlan(_ context.Context, opts *service.RebalancePlanOptions) (*service.RebalancePlanResult, error) {
	m.planned = opts
	if m.createPlanErr != nil {
		return nil, m.createPlanErr
	}
	return &service.RebalancePlanResult{
		Moves: []service.RebalanceMovePlan{{ShardID: 1, FromNode: "n1", ToNode: "n2", EstimatedBytes: 512}},
	}, nil
}

func (m *minimalRebalanceSvc) ExecuteRebalance(_ context.Context, plan *service.RebalancePlanResult) (*service.RebalanceExecutionResult, error) {
	m.executed = plan
	if m.executeErr != nil {
		return nil, m.executeErr
	}
	return &service.RebalanceExecutionResult{MovesCompleted: 1}, nil
}

func (m *minimalRebalanceSvc) GetImbalanceReport(_ context.Context) (*service.ImbalanceReportResult, error) {
	if m.imbalanceReportErr != nil {
		return nil, m.imbalanceReportErr
	}
	return &service.ImbalanceReportResult{
		Nodes: []service.NodeLoadInfo{{NodeID: "node-1", ShardCount: 3, TotalKeys: 1000}},
	}, nil
}

// minimalEmbeddingSvc satisfies service.EmbeddingServicer.
type minimalEmbeddingSvc struct {
	embedErr      error
	batchEmbedErr error
	listModelsErr error

	batched *service.BatchEmbedRequest // request of the last BatchEmbed
}

var _ service.EmbeddingServicer = (*minimalEmbeddingSvc)(nil)

func newMinimalEmbeddingSvc() *minimalEmbeddingSvc { return &minimalEmbeddingSvc{} }

func (m *minimalEmbeddingSvc) Embed(_ context.Context, req *service.EmbedRequest) (*service.EmbedResponse, error) {
	if m.embedErr != nil {
		return nil, m.embedErr
	}
	return &service.EmbedResponse{
		Embeddings: [][]float32{{0.1, 0.2}},
		Model:      req.Model,
		Usage:      &service.UsageInfo{PromptTokens: 5, TotalTokens: 5},
	}, nil
}

func (m *minimalEmbeddingSvc) BatchEmbed(_ context.Context, req *service.BatchEmbedRequest) (*service.BatchEmbedResponse, error) {
	m.batched = req
	if m.batchEmbedErr != nil {
		return nil, m.batchEmbedErr
	}
	return &service.BatchEmbedResponse{
		Embeddings: [][]float32{{0.3}},
		Model:      req.Model,
	}, nil
}

func (m *minimalEmbeddingSvc) ListModels(_ context.Context, _ *service.ListEmbeddingModelsRequest) (*service.ListEmbeddingModelsResponse, error) {
	if m.listModelsErr != nil {
		return nil, m.listModelsErr
	}
	return &service.ListEmbeddingModelsResponse{
		Models: []service.ModelInfo{{Name: "ada-002", Dimensions: 1536}},
	}, nil
}

func (m *minimalEmbeddingSvc) RegisterProvider(_ string, _ service.EmbeddingProvider) error {
	return nil
}

func (m *minimalEmbeddingSvc) DeregisterProvider(_ string) error { return nil }

func (m *minimalEmbeddingSvc) Close() error { return nil }

// ---------------------------------------------------------------------------
// Connection helpers
// ---------------------------------------------------------------------------

func connectBackupInProcess(t *testing.T, svc service.BackupServicer) (*Transport, func()) {
	t.Helper()
	srv := mcpapi.NewServer(
		newMockKVService(), newMockAdminService(), ":0",
		mcpapi.WithBackupService(svc),
	)
	tr, err := NewInProcess(srv.MCPServer())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return tr, func() { _ = tr.Close() }
}

func connectRebalanceInProcess(t *testing.T, svc service.RebalanceServicer) (*Transport, func()) {
	t.Helper()
	srv := mcpapi.NewServer(
		newMockKVService(), newMockAdminService(), ":0",
		mcpapi.WithRebalanceService(svc),
	)
	tr, err := NewInProcess(srv.MCPServer())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return tr, func() { _ = tr.Close() }
}

func connectEmbeddingInProcess(t *testing.T, svc service.EmbeddingServicer) (*Transport, func()) {
	t.Helper()
	srv := mcpapi.NewServer(
		newMockKVService(), newMockAdminService(), ":0",
		mcpapi.WithEmbedding(svc),
	)
	tr, err := NewInProcess(srv.MCPServer())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return tr, func() { _ = tr.Close() }
}

func connectDatabaseBarrierInProcess(t *testing.T, svc service.DatabaseServicer) (*Transport, func()) {
	t.Helper()
	srv := mcpapi.NewServer(
		newMockKVService(), newMockAdminService(), ":0",
		mcpapi.WithDatabaseService(svc),
	)
	tr, err := NewInProcess(srv.MCPServer())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return tr, func() { _ = tr.Close() }
}

// ---------------------------------------------------------------------------
// Backup tests
// ---------------------------------------------------------------------------

func TestMCP_Backup_CreateBackup_Success(t *testing.T) {
	tr, cleanup := connectBackupInProcess(t, newMinimalBackupSvc())
	defer cleanup()

	info, err := tr.CreateBackup(context.Background(), &transport.BackupRequest{
		Destination: "/tmp/bk", ShardIDs: []uint64{1},
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if info.ID != "bk-1" {
		t.Fatalf("unexpected ID: %q", info.ID)
	}
}

func TestMCP_Backup_CreateBackup_ServiceError(t *testing.T) {
	svc := newMinimalBackupSvc()
	svc.createErr = errors.New("storage full")
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	_, err := tr.CreateBackup(context.Background(), &transport.BackupRequest{Destination: "/x"})
	if err == nil {
		t.Fatal("expected error")
	}
	var re *transport.RequestError
	if !errors.As(err, &re) {
		t.Fatalf("expected RequestError, got %T", err)
	}
}

func TestMCP_Backup_ListBackups_Success(t *testing.T) {
	tr, cleanup := connectBackupInProcess(t, newMinimalBackupSvc())
	defer cleanup()

	list, err := tr.ListBackups(context.Background())
	if err != nil {
		t.Fatalf("ListBackups: %v", err)
	}
	if len(list) == 0 {
		t.Fatal("expected backups")
	}
}

func TestMCP_Backup_ListBackups_ServiceError(t *testing.T) {
	svc := newMinimalBackupSvc()
	svc.listErr = errors.New("list failed")
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	_, err := tr.ListBackups(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_Backup_GetBackup_Success(t *testing.T) {
	tr, cleanup := connectBackupInProcess(t, newMinimalBackupSvc())
	defer cleanup()

	info, err := tr.GetBackup(context.Background(), "bk-1")
	if err != nil {
		t.Fatalf("GetBackup: %v", err)
	}
	if info.ID != "bk-1" {
		t.Fatalf("unexpected ID: %q", info.ID)
	}
}

func TestMCP_Backup_GetBackup_ServiceError(t *testing.T) {
	svc := newMinimalBackupSvc()
	svc.getErr = errors.New("not found")
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	_, err := tr.GetBackup(context.Background(), "missing")
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_Backup_DeleteBackup_Success(t *testing.T) {
	tr, cleanup := connectBackupInProcess(t, newMinimalBackupSvc())
	defer cleanup()

	if err := tr.DeleteBackup(context.Background(), "bk-1"); err != nil {
		t.Fatalf("DeleteBackup: %v", err)
	}
}

func TestMCP_Backup_DeleteBackup_ServiceError(t *testing.T) {
	svc := newMinimalBackupSvc()
	svc.deleteErr = errors.New("not found")
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	if err := tr.DeleteBackup(context.Background(), "missing"); err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_Backup_RestoreBackup_Success(t *testing.T) {
	tr, cleanup := connectBackupInProcess(t, newMinimalBackupSvc())
	defer cleanup()

	result, err := tr.RestoreBackup(context.Background(), &transport.RestoreRequest{
		BackupID: "bk-1", TargetShards: []uint64{1, 2},
	})
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if result.ShardsRestored != 2 {
		t.Fatalf("unexpected ShardsRestored: %d", result.ShardsRestored)
	}
}

func TestMCP_Backup_RestoreBackup_ServiceError(t *testing.T) {
	svc := newMinimalBackupSvc()
	svc.restoreErr = errors.New("restore failed")
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	_, err := tr.RestoreBackup(context.Background(), &transport.RestoreRequest{BackupID: "x"})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_Backup_VerifyBackup_Success(t *testing.T) {
	tr, cleanup := connectBackupInProcess(t, newMinimalBackupSvc())
	defer cleanup()

	result, err := tr.VerifyBackup(context.Background(), "bk-1")
	if err != nil {
		t.Fatalf("VerifyBackup: %v", err)
	}
	if !result.Valid {
		t.Fatal("expected Valid=true")
	}
}

func TestMCP_Backup_VerifyBackup_ServiceError(t *testing.T) {
	svc := newMinimalBackupSvc()
	svc.verifyErr = errors.New("checksum error")
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	_, err := tr.VerifyBackup(context.Background(), "bk-1")
	if err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// DatabaseBarrier tests (via WithDatabaseService)
// ---------------------------------------------------------------------------

func TestMCP_DatabaseBarrier_SealDatabase_Success(t *testing.T) {
	tr, cleanup := connectDatabaseBarrierInProcess(t, newMockDatabaseSvc())
	defer cleanup()

	if err := tr.SealDatabase(context.Background(), "mydb"); err != nil {
		t.Fatalf("SealDatabase: %v", err)
	}
}

func TestMCP_DatabaseBarrier_SealDatabase_NoDatabaseService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	err := tr.SealDatabase(context.Background(), "mydb")
	requireRequestError(t, err, "SealDatabase")
	requireToolNotRegistered(t, err, "qrdb_database_seal")
}

func TestMCP_DatabaseBarrier_UnsealDatabase_Success(t *testing.T) {
	tr, cleanup := connectDatabaseBarrierInProcess(t, newMockDatabaseSvc())
	defer cleanup()

	if err := tr.UnsealDatabase(context.Background(), "mydb", "s3cr3t"); err != nil {
		t.Fatalf("UnsealDatabase: %v", err)
	}
}

func TestMCP_DatabaseBarrier_UnsealDatabase_NoDatabaseService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	err := tr.UnsealDatabase(context.Background(), "mydb", "wrong")
	requireRequestError(t, err, "UnsealDatabase")
	requireToolNotRegistered(t, err, "qrdb_database_unseal")
}

func TestMCP_DatabaseBarrier_Status_Success(t *testing.T) {
	tr, cleanup := connectDatabaseBarrierInProcess(t, newMockDatabaseSvc())
	defer cleanup()

	status, err := tr.DatabaseBarrierStatus(context.Background(), "mydb")
	if err != nil {
		t.Fatalf("DatabaseBarrierStatus: %v", err)
	}
	if status == nil {
		t.Fatal("expected non-nil status")
	}
}

func TestMCP_DatabaseBarrier_Status_NoDatabaseService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.DatabaseBarrierStatus(context.Background(), "mydb")
	requireRequestError(t, err, "DatabaseBarrierStatus")
	requireToolNotRegistered(t, err, "qrdb_database_barrier_status")
}

// ---------------------------------------------------------------------------
// CredentialStore / CredentialRetrieve (via existing mockCredentialSvc)
// ---------------------------------------------------------------------------

func TestMCP_Credential_Store_Success(t *testing.T) {
	tr, cleanup := connectCredentialInProcess(t, newMockCredentialSvc())
	defer cleanup()

	if err := tr.CredentialStore(context.Background(), "db-pass", []byte("s3cr3t")); err != nil {
		t.Fatalf("CredentialStore: %v", err)
	}
}

func TestMCP_Credential_Store_UnregisteredTool(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	err := tr.CredentialStore(context.Background(), "n", []byte("v"))
	requireRequestError(t, err, "CredentialStore")
	requireToolNotRegistered(t, err, "qrdb_credential_store")
}

func TestMCP_Credential_Retrieve_Success(t *testing.T) {
	tr, cleanup := connectCredentialInProcess(t, newMockCredentialSvc())
	defer cleanup()

	val, err := tr.retrieveBytes(context.Background(), "db-pass")
	if err != nil {
		t.Fatalf("CredentialRetrieve: %v", err)
	}
	if string(val) != "value" {
		t.Fatalf("CredentialRetrieve = %q, want %q", val, "value")
	}
}

func TestMCP_Credential_Retrieve_UnregisteredTool(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.retrieveBytes(context.Background(), "missing")
	requireRequestError(t, err, "CredentialRetrieve")
	requireToolNotRegistered(t, err, "qrdb_credential_retrieve")
}

// ---------------------------------------------------------------------------
// Embedding tests
// ---------------------------------------------------------------------------

func TestMCP_Embedding_Embed_Success(t *testing.T) {
	tr, cleanup := connectEmbeddingInProcess(t, newMinimalEmbeddingSvc())
	defer cleanup()

	resp, err := tr.Embed(context.Background(), &transport.EmbedRequest{
		Texts: []string{"hello"}, Model: "ada-002",
	})
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(resp.Embeddings) == 0 {
		t.Fatal("expected embeddings")
	}
}

func TestMCP_Embedding_Embed_ServiceError(t *testing.T) {
	svc := newMinimalEmbeddingSvc()
	svc.embedErr = errors.New("model unavailable")
	tr, cleanup := connectEmbeddingInProcess(t, svc)
	defer cleanup()

	_, err := tr.Embed(context.Background(), &transport.EmbedRequest{Texts: []string{"x"}})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_Embedding_BatchEmbed_Success(t *testing.T) {
	tr, cleanup := connectEmbeddingInProcess(t, newMinimalEmbeddingSvc())
	defer cleanup()

	resp, err := tr.BatchEmbed(context.Background(), &transport.BatchEmbedRequest{
		Texts: []string{"a", "b"}, Model: "ada-002",
	})
	if err != nil {
		t.Fatalf("BatchEmbed: %v", err)
	}
	if len(resp.Embeddings) == 0 {
		t.Fatal("expected embeddings")
	}
}

func TestMCP_Embedding_BatchEmbed_ServiceError(t *testing.T) {
	svc := newMinimalEmbeddingSvc()
	svc.batchEmbedErr = errors.New("batch too large")
	tr, cleanup := connectEmbeddingInProcess(t, svc)
	defer cleanup()

	_, err := tr.BatchEmbed(context.Background(), &transport.BatchEmbedRequest{Texts: []string{"x"}})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_Embedding_ListModels_Success(t *testing.T) {
	tr, cleanup := connectEmbeddingInProcess(t, newMinimalEmbeddingSvc())
	defer cleanup()

	resp, err := tr.ListEmbeddingModels(context.Background(), "openai")
	if err != nil {
		t.Fatalf("ListEmbeddingModels: %v", err)
	}
	if len(resp.Models) == 0 {
		t.Fatal("expected models")
	}
}

func TestMCP_Embedding_ListModels_ServiceError(t *testing.T) {
	svc := newMinimalEmbeddingSvc()
	svc.listModelsErr = errors.New("provider offline")
	tr, cleanup := connectEmbeddingInProcess(t, svc)
	defer cleanup()

	_, err := tr.ListEmbeddingModels(context.Background(), "openai")
	if err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// Rebalance tests
// ---------------------------------------------------------------------------

func TestMCP_Rebalance_GetShardStats_Success(t *testing.T) {
	tr, cleanup := connectRebalanceInProcess(t, newMinimalRebalanceSvc())
	defer cleanup()

	stats, err := tr.GetShardStats(context.Background(), 1)
	if err != nil {
		t.Fatalf("GetShardStats: %v", err)
	}
	if stats.KeyCount != 100 {
		t.Fatalf("unexpected KeyCount: %d", stats.KeyCount)
	}
}

func TestMCP_Rebalance_GetShardStats_ServiceError(t *testing.T) {
	svc := newMinimalRebalanceSvc()
	svc.shardStatsErr = errors.New("shard not found")
	tr, cleanup := connectRebalanceInProcess(t, svc)
	defer cleanup()

	_, err := tr.GetShardStats(context.Background(), 999)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_Rebalance_CreateRebalancePlan_Success(t *testing.T) {
	tr, cleanup := connectRebalanceInProcess(t, newMinimalRebalanceSvc())
	defer cleanup()

	plan, err := tr.CreateRebalancePlan(context.Background(), &transport.RebalancePlanRequest{MaxMoves: 5})
	if err != nil {
		t.Fatalf("CreateRebalancePlan: %v", err)
	}
	if len(plan.Moves) == 0 {
		t.Fatal("expected moves")
	}
}

func TestMCP_Rebalance_CreateRebalancePlan_ServiceError(t *testing.T) {
	svc := newMinimalRebalanceSvc()
	svc.createPlanErr = errors.New("cluster unhealthy")
	tr, cleanup := connectRebalanceInProcess(t, svc)
	defer cleanup()

	_, err := tr.CreateRebalancePlan(context.Background(), &transport.RebalancePlanRequest{})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_Rebalance_ExecuteRebalance_Success(t *testing.T) {
	tr, cleanup := connectRebalanceInProcess(t, newMinimalRebalanceSvc())
	defer cleanup()

	result, err := tr.ExecuteRebalance(context.Background(), &transport.RebalancePlan{
		Moves: []transport.RebalanceMove{{ShardID: 1, FromNode: "n1", ToNode: "n2"}},
	})
	if err != nil {
		t.Fatalf("ExecuteRebalance: %v", err)
	}
	if result.MovesCompleted != 1 {
		t.Fatalf("unexpected MovesCompleted: %d", result.MovesCompleted)
	}
}

func TestMCP_Rebalance_ExecuteRebalance_ServiceError(t *testing.T) {
	svc := newMinimalRebalanceSvc()
	svc.executeErr = errors.New("execute failed")
	tr, cleanup := connectRebalanceInProcess(t, svc)
	defer cleanup()

	_, err := tr.ExecuteRebalance(context.Background(), &transport.RebalancePlan{})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_Rebalance_GetImbalanceReport_Success(t *testing.T) {
	tr, cleanup := connectRebalanceInProcess(t, newMinimalRebalanceSvc())
	defer cleanup()

	report, err := tr.GetImbalanceReport(context.Background())
	if err != nil {
		t.Fatalf("GetImbalanceReport: %v", err)
	}
	if len(report.Nodes) == 0 {
		t.Fatal("expected nodes")
	}
}

func TestMCP_Rebalance_GetImbalanceReport_ServiceError(t *testing.T) {
	svc := newMinimalRebalanceSvc()
	svc.imbalanceReportErr = errors.New("unavailable")
	tr, cleanup := connectRebalanceInProcess(t, svc)
	defer cleanup()

	_, err := tr.GetImbalanceReport(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// Optional parameters, empty requests and conversions
// ---------------------------------------------------------------------------

// mockCredentialSvc stores without an error.
func TestMCP_Credential_Store_Success_WithService(t *testing.T) {
	tr, cleanup := connectCredentialInProcess(t, newMockCredentialSvc())
	defer cleanup()

	if err := tr.CredentialStore(context.Background(), "mykey", []byte("val")); err != nil {
		t.Fatalf("CredentialStore: %v", err)
	}
}

func TestMCP_Credential_Retrieve_Success_WithService(t *testing.T) {
	tr, cleanup := connectCredentialInProcess(t, newMockCredentialSvc())
	defer cleanup()

	val, err := tr.retrieveBytes(context.Background(), "mykey")
	if err != nil {
		t.Fatalf("CredentialRetrieve: %v", err)
	}
	if string(val) != "value" {
		t.Fatalf("CredentialRetrieve = %q, want %q", val, "value")
	}
}

func TestMCP_Credential_Store_Closed(t *testing.T) {
	tr := newClosedTransport()

	// CredentialStore refuses on a closed transport.
	if err := tr.CredentialStore(context.Background(), "k", []byte("v")); err == nil && tr.closed.Load() {
		t.Error("expected CredentialStore to fail on closed transport")
	}
	_ = tr.CredentialRetrieveBuffer // just ensure it's accessible
}

func TestMCP_Rebalance_CreateRebalancePlan_EmptyRequest(t *testing.T) {
	svc := newMinimalRebalanceSvc()
	tr, cleanup := connectRebalanceInProcess(t, svc)
	defer cleanup()

	plan, err := tr.CreateRebalancePlan(context.Background(), &transport.RebalancePlanRequest{})
	if err != nil {
		t.Fatalf("CreateRebalancePlan(empty): %v", err)
	}
	if want := (&service.RebalancePlanOptions{}); !reflect.DeepEqual(svc.planned, want) {
		t.Errorf("the service was asked for %+v, want %+v", svc.planned, want)
	}
	want := []transport.RebalanceMove{{ShardID: 1, FromNode: "n1", ToNode: "n2", EstimatedBytes: 512}}
	if !reflect.DeepEqual(plan.Moves, want) {
		t.Errorf("plan.Moves = %+v, want %+v", plan.Moves, want)
	}
}

// A nil plan is sent as a plan without moves.
func TestMCP_Rebalance_ExecuteRebalance_NilPlan(t *testing.T) {
	svc := newMinimalRebalanceSvc()
	tr, cleanup := connectRebalanceInProcess(t, svc)
	defer cleanup()

	result, err := tr.ExecuteRebalance(context.Background(), nil)
	if err != nil {
		t.Fatalf("ExecuteRebalance(nil): %v", err)
	}
	if svc.executed == nil || len(svc.executed.Moves) != 0 {
		t.Errorf("the service was asked to execute %+v, want a plan without moves", svc.executed)
	}
	if result.MovesCompleted != 1 {
		t.Errorf("MovesCompleted = %d, want the service's 1", result.MovesCompleted)
	}
}

func TestMCP_Backup_CreateBackup_AllParams(t *testing.T) {
	svc := newMinimalBackupSvc()
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	_, err := tr.CreateBackup(context.Background(), &transport.BackupRequest{
		Destination:   "/tmp/bk",
		Compression:   transport.CompressionZstd,
		Encryption:    transport.EncryptionAES256,
		KeyProviderID: "software",
		KeyRef:        "/etc/qrdb/backup.key",
		ShardIDs:      []uint64{1, 2, 3},
	})
	if err != nil {
		t.Fatalf("CreateBackup with all params: %v", err)
	}
	want := service.BackupOptions{
		Destination:   "/tmp/bk",
		Compression:   service.CompressionZstd,
		Encryption:    service.EncryptionAES256,
		KeyProviderID: "software",
		KeyRef:        "/etc/qrdb/backup.key",
		ShardIDs:      []uint64{1, 2, 3},
	}
	if !reflect.DeepEqual(svc.created, want) {
		t.Fatalf("the service was asked for %+v, want %+v", svc.created, want)
	}
}

func TestMCP_Backup_RestoreBackup_AllParams(t *testing.T) {
	svc := newMinimalBackupSvc()
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	_, err := tr.RestoreBackup(context.Background(), &transport.RestoreRequest{
		BackupID:         "bk-1",
		TargetShards:     []uint64{1, 2},
		ValidateFirst:    true,
		DecryptionKeyRef: "/etc/qrdb/backup.key",
		AllowPlaintext:   true,
	})
	if err != nil {
		t.Fatalf("RestoreBackup with all params: %v", err)
	}
	want := service.RestoreOptions{
		BackupID:         "bk-1",
		TargetShards:     []uint64{1, 2},
		ValidateFirst:    true,
		DecryptionKeyRef: "/etc/qrdb/backup.key",
		AllowPlaintext:   true,
	}
	if !reflect.DeepEqual(svc.restored, want) {
		t.Fatalf("the service was asked for %+v, want %+v", svc.restored, want)
	}
}

func TestMCP_Embedding_BatchEmbed_AllParams(t *testing.T) {
	svc := newMinimalEmbeddingSvc()
	tr, cleanup := connectEmbeddingInProcess(t, svc)
	defer cleanup()

	resp, err := tr.BatchEmbed(context.Background(), &transport.BatchEmbedRequest{
		Texts:     []string{"a", "b", "c"},
		Model:     "ada-002",
		Provider:  "openai",
		BatchSize: 2,
	})
	if err != nil {
		t.Fatalf("BatchEmbed with all params: %v", err)
	}
	want := &service.BatchEmbedRequest{
		Texts:     []string{"a", "b", "c"},
		Model:     "ada-002",
		Provider:  "openai",
		BatchSize: 2,
	}
	if !reflect.DeepEqual(svc.batched, want) {
		t.Errorf("the service was asked for %+v, want %+v", svc.batched, want)
	}
	if len(resp.Embeddings) == 0 {
		t.Error("BatchEmbed returned no embeddings")
	}
}

func TestMCP_Rebalance_CreateRebalancePlan_AllParams(t *testing.T) {
	svc := newMinimalRebalanceSvc()
	tr, cleanup := connectRebalanceInProcess(t, svc)
	defer cleanup()

	_, err := tr.CreateRebalancePlan(context.Background(), &transport.RebalancePlanRequest{
		MaxMoves:      10,
		DryRun:        true,
		TargetBalance: 0.2,
	})
	if err != nil {
		t.Fatalf("CreateRebalancePlan with all params: %v", err)
	}
	want := &service.RebalancePlanOptions{MaxMoves: 10, DryRun: true, TargetBalance: 0.2}
	if !reflect.DeepEqual(svc.planned, want) {
		t.Fatalf("the service was asked for %+v, want %+v", svc.planned, want)
	}
}

func TestMCP_toBackupInfo_Success(t *testing.T) {
	bi := &mcpBackupInfo{
		ID:          "bk-1",
		Status:      "complete",
		Compression: "zstd",
		Encryption:  "aes256",
	}
	info := bi.toBackupInfo()
	if info.ID != "bk-1" {
		t.Fatalf("unexpected ID: %q", info.ID)
	}
	if info.Status != transport.BackupStatusComplete {
		t.Fatalf("unexpected Status: %v", info.Status)
	}
}

// TestMCP_Backup_GetBackup_JSONDecodeError: an error of the backup service
// reaches the caller.
func TestMCP_Backup_GetBackup_JSONDecodeError(t *testing.T) {
	// Service error forces RequestError
	svc := newMinimalBackupSvc()
	svc.getErr = errDatabaseBarrierServiceError
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	_, err := tr.GetBackup(context.Background(), "bk-1")
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_UsageInfoToTransport_Nil(t *testing.T) {
	var u *mcpUsageInfo
	result := u.toTransport()
	if result != nil {
		t.Fatalf("expected nil for nil mcpUsageInfo, got %+v", result)
	}
}

func TestMCP_UsageInfoToTransport_NonNil(t *testing.T) {
	u := &mcpUsageInfo{PromptTokens: 3, TotalTokens: 5}
	result := u.toTransport()
	if result == nil {
		t.Fatal("expected non-nil UsageInfo")
	}
	if result.PromptTokens != 3 || result.TotalTokens != 5 {
		t.Fatalf("unexpected UsageInfo: %+v", result)
	}
}

func TestMCP_Rebalance_ExecuteRebalance_WithMoves(t *testing.T) {
	svc := newMinimalRebalanceSvc()
	tr, cleanup := connectRebalanceInProcess(t, svc)
	defer cleanup()

	result, err := tr.ExecuteRebalance(context.Background(), &transport.RebalancePlan{
		Moves: []transport.RebalanceMove{
			{ShardID: 1, FromNode: "n1", ToNode: "n2", EstimatedBytes: 1024},
			{ShardID: 2, FromNode: "n2", ToNode: "n3", EstimatedBytes: 2048},
		},
		EstimatedDuration: 5_000_000_000,
		CurrentImbalance:  0.45,
	})
	if err != nil {
		t.Fatalf("ExecuteRebalance with moves: %v", err)
	}
	want := &service.RebalancePlanResult{
		Moves: []service.RebalanceMovePlan{
			{ShardID: 1, FromNode: "n1", ToNode: "n2", EstimatedBytes: 1024},
			{ShardID: 2, FromNode: "n2", ToNode: "n3", EstimatedBytes: 2048},
		},
		EstimatedDuration: 5_000_000_000,
		CurrentImbalance:  0.45,
	}
	if !reflect.DeepEqual(svc.executed, want) {
		t.Errorf("the service was asked to execute %+v, want %+v", svc.executed, want)
	}
	if result.MovesCompleted != 1 {
		t.Errorf("MovesCompleted = %d, want the service's 1", result.MovesCompleted)
	}
}

// connectionRecordingSvc keeps the connection the server was asked to store.
type connectionRecordingSvc struct {
	*mockDatabaseSvc
	name string
	got  *database.DatabaseConnectionConfig
}

func (s *connectionRecordingSvc) UpdateConnectionForTenant(_ context.Context, name string, c *database.DatabaseConnectionConfig) (*database.DatabaseInfo, error) {
	s.name, s.got = name, c
	return &database.DatabaseInfo{Name: name}, nil
}

func TestMCP_Database_UpdateDatabaseConnection_AllParams(t *testing.T) {
	svc := &connectionRecordingSvc{mockDatabaseSvc: newMockDatabaseSvc()}
	tr, cleanup := connectDatabaseBarrierInProcess(t, svc)
	defer cleanup()

	req := transport.UpdateDatabaseConnectionRequest{
		Name: "mydb",
		Connection: &transport.DatabaseConnectionConfig{
			Transport: "tcp",
			Address:   "127.0.0.1:5432",
			CAFile:    "/etc/qrdb/ca.pem",
			CertFile:  "/etc/qrdb/client.pem",
			KeyFile:   "/etc/qrdb/client.key",
		},
	}
	info, err := tr.UpdateDatabaseConnection(context.Background(), req)
	if err != nil {
		t.Fatalf("UpdateDatabaseConnection: %v", err)
	}
	if info.Name != "mydb" || svc.name != "mydb" {
		t.Errorf("name = %q at the client, %q at the service, want mydb", info.Name, svc.name)
	}
	want := &database.DatabaseConnectionConfig{
		Transport: "tcp",
		Address:   "127.0.0.1:5432",
		CAFile:    "/etc/qrdb/ca.pem",
		CertFile:  "/etc/qrdb/client.pem",
		KeyFile:   "/etc/qrdb/client.key",
	}
	if !reflect.DeepEqual(svc.got, want) {
		t.Errorf("the service was asked to store %+v, want %+v", svc.got, want)
	}
}

// namedCredentialSvc answers a retrieve with the value stored under the name
// it is asked for.
type namedCredentialSvc struct {
	*mockCredentialSvc
	values map[string]string
}

func (s *namedCredentialSvc) CredentialRetrieveBuffer(_ context.Context, name string) (*secure.Buffer, error) {
	return secure.NewBufferFromBytes([]byte(s.values[name]))
}

func TestMCP_Credential_Retrieve_WithValue(t *testing.T) {
	svc := &namedCredentialSvc{
		mockCredentialSvc: newMockCredentialSvc(),
		values:            map[string]string{"mykey": "my-secret", "other": "other-secret"},
	}
	tr, cleanup := connectCredentialInProcess(t, svc)
	defer cleanup()

	val, err := tr.retrieveBytes(context.Background(), "mykey")
	if err != nil {
		t.Fatalf("CredentialRetrieve: %v", err)
	}
	if string(val) != "my-secret" {
		t.Fatalf("CredentialRetrieve = %q, want %q", val, "my-secret")
	}
}

// errDatabaseBarrierServiceError is an error used for test injection.
var errDatabaseBarrierServiceError = newTestError("test service error")

func newTestError(msg string) error {
	return testError{msg: msg}
}

type testError struct{ msg string }

func (e testError) Error() string { return e.msg }

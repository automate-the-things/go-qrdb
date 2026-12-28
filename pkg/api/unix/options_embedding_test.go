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

package unix

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Stub EmbeddingServicer
// ---------------------------------------------------------------------------

type stubEmbeddingSvc struct{}

var _ service.EmbeddingServicer = (*stubEmbeddingSvc)(nil)

func (s *stubEmbeddingSvc) Embed(_ context.Context, _ *service.EmbedRequest) (*service.EmbedResponse, error) {
	return nil, nil
}
func (s *stubEmbeddingSvc) BatchEmbed(_ context.Context, _ *service.BatchEmbedRequest) (*service.BatchEmbedResponse, error) {
	return nil, nil
}
func (s *stubEmbeddingSvc) ListModels(_ context.Context, _ *service.ListEmbeddingModelsRequest) (*service.ListEmbeddingModelsResponse, error) {
	return nil, nil
}
func (s *stubEmbeddingSvc) RegisterProvider(_ string, _ service.EmbeddingProvider) error {
	return nil
}
func (s *stubEmbeddingSvc) DeregisterProvider(_ string) error { return nil }
func (s *stubEmbeddingSvc) Close() error                      { return nil }

// ---------------------------------------------------------------------------
// Stub RAGServicer
// ---------------------------------------------------------------------------

type stubRAGSvc struct{}

var _ service.RAGServicer = (*stubRAGSvc)(nil)

func (s *stubRAGSvc) IngestDocument(_ context.Context, _ *service.IngestDocumentRequest) (*service.IngestDocumentResponse, error) {
	return nil, nil
}
func (s *stubRAGSvc) Query(_ context.Context, _ *service.RAGQueryRequest) (*service.RAGQueryResponse, error) {
	return nil, nil
}
func (s *stubRAGSvc) DeleteDocument(_ context.Context, _ *service.DeleteRAGDocumentRequest) (*service.DeleteRAGDocumentResponse, error) {
	return nil, nil
}
func (s *stubRAGSvc) ListDocuments(_ context.Context, _ *service.ListRAGDocumentsRequest) (*service.ListRAGDocumentsResponse, error) {
	return nil, nil
}
func (s *stubRAGSvc) Close() error { return nil }

// ---------------------------------------------------------------------------
// Stub BackupServicer
// ---------------------------------------------------------------------------

type stubBackupSvcUnix struct{}

var _ service.BackupServicer = (*stubBackupSvcUnix)(nil)

func (s *stubBackupSvcUnix) CreateBackup(_ context.Context, _ service.BackupOptions) (*service.BackupInfo, error) {
	return nil, nil
}
func (s *stubBackupSvcUnix) ListBackups(_ context.Context) ([]service.BackupInfo, error) {
	return nil, nil
}
func (s *stubBackupSvcUnix) GetBackup(_ context.Context, _ string) (*service.BackupInfo, error) {
	return nil, nil
}
func (s *stubBackupSvcUnix) DeleteBackup(_ context.Context, _ string) error { return nil }
func (s *stubBackupSvcUnix) RestoreBackup(_ context.Context, _ service.RestoreOptions) (*service.RestoreResult, error) {
	return nil, nil
}
func (s *stubBackupSvcUnix) VerifyBackup(_ context.Context, _ string) (*service.VerifyResult, error) {
	return nil, nil
}

// ---------------------------------------------------------------------------
// Stub RebalanceServicer
// ---------------------------------------------------------------------------

type stubRebalanceSvcUnix struct{}

var _ service.RebalanceServicer = (*stubRebalanceSvcUnix)(nil)

func (s *stubRebalanceSvcUnix) GetShardStats(_ context.Context, _ uint64) (*service.ShardStats, error) {
	return nil, nil
}
func (s *stubRebalanceSvcUnix) CreateRebalancePlan(_ context.Context, _ *service.RebalancePlanOptions) (*service.RebalancePlanResult, error) {
	return nil, nil
}
func (s *stubRebalanceSvcUnix) ExecuteRebalance(_ context.Context, _ *service.RebalancePlanResult) (*service.RebalanceExecutionResult, error) {
	return nil, nil
}
func (s *stubRebalanceSvcUnix) GetImbalanceReport(_ context.Context) (*service.ImbalanceReportResult, error) {
	return nil, nil
}

// ---------------------------------------------------------------------------
// WithEmbedding option
// ---------------------------------------------------------------------------

func TestWithEmbedding_Applied(t *testing.T) {
	embSvc := &stubEmbeddingSvc{}
	srv := NewServer(newMockKVService(), &mockAdminService{}, "/tmp/test-emb.sock",
		WithEmbedding(embSvc),
		WithTLS(selfSignedTLSConfig(t)))
	if srv.embeddingSvc == nil {
		t.Fatal("embeddingSvc not set")
	}
}

// ---------------------------------------------------------------------------
// WithRAGService option
// ---------------------------------------------------------------------------

func TestWithRAGService_Applied(t *testing.T) {
	srv := NewServer(newMockKVService(), &mockAdminService{}, "/tmp/test-rag.sock",
		WithRAGService(&stubRAGSvc{}),
		WithTLS(selfSignedTLSConfig(t)))
	if srv.ragSvc == nil {
		t.Fatal("ragSvc not set")
	}
}

// ---------------------------------------------------------------------------
// WithBackupService option
// ---------------------------------------------------------------------------

func TestWithBackupService_Applied(t *testing.T) {
	bkpSvc := &stubBackupSvcUnix{}
	srv := NewServer(newMockKVService(), &mockAdminService{}, "/tmp/test-bkp.sock",
		WithBackupService(bkpSvc),
		WithTLS(selfSignedTLSConfig(t)))
	if srv.backupSvc != bkpSvc {
		t.Fatal("backupSvc not set")
	}
}

// ---------------------------------------------------------------------------
// WithRebalanceService option
// ---------------------------------------------------------------------------

func TestWithRebalanceService_Applied(t *testing.T) {
	rbSvc := &stubRebalanceSvcUnix{}
	srv := NewServer(newMockKVService(), &mockAdminService{}, "/tmp/test-rb.sock",
		WithRebalanceService(rbSvc),
		WithTLS(selfSignedTLSConfig(t)))
	if srv.rebalanceSvc != rbSvc {
		t.Fatal("rebalanceSvc not set")
	}
}

// ---------------------------------------------------------------------------
// Start with embedding, RAG, backup, rebalance exercises all non-nil branches
// ---------------------------------------------------------------------------

func TestStart_WithEmbeddingAndRAGAndBackupAndRebalance(t *testing.T) {
	socketPath := tempSocketPath(t)
	srv := NewServer(newMockKVService(), &mockAdminService{}, socketPath,
		WithEmbedding(&stubEmbeddingSvc{}),
		WithRAGService(&stubRAGSvc{}),
		WithBackupService(&stubBackupSvcUnix{}),
		WithRebalanceService(&stubRebalanceSvcUnix{}),
		WithTLS(selfSignedTLSConfig(t)))

	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Stop()

	if srv.Addr() != socketPath {
		t.Errorf("Addr = %q, want %q", srv.Addr(), socketPath)
	}
}

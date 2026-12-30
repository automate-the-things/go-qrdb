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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd && !integration

package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Stub backup service
// ---------------------------------------------------------------------------

type stubMCPBackupService struct {
	createFn  func(ctx context.Context, opts service.BackupOptions) (*service.BackupInfo, error)
	listFn    func(ctx context.Context) ([]service.BackupInfo, error)
	getFn     func(ctx context.Context, id string) (*service.BackupInfo, error)
	deleteFn  func(ctx context.Context, id string) error
	restoreFn func(ctx context.Context, opts service.RestoreOptions) (*service.RestoreResult, error)
	verifyFn  func(ctx context.Context, id string) (*service.VerifyResult, error)
}

var _ service.BackupServicer = (*stubMCPBackupService)(nil)

func newStubMCPBackupService() *stubMCPBackupService {
	now := time.Now()
	info := &service.BackupInfo{
		ID:          "bkp-1",
		Timestamp:   now,
		Size:        1024,
		ShardCount:  2,
		Status:      "completed",
		Checksum:    "abc123",
		Destination: "/backups",
		Duration:    500 * time.Millisecond,
	}
	return &stubMCPBackupService{
		createFn: func(_ context.Context, _ service.BackupOptions) (*service.BackupInfo, error) { return info, nil },
		listFn:   func(_ context.Context) ([]service.BackupInfo, error) { return []service.BackupInfo{*info}, nil },
		getFn:    func(_ context.Context, _ string) (*service.BackupInfo, error) { return info, nil },
		deleteFn: func(_ context.Context, _ string) error { return nil },
		restoreFn: func(_ context.Context, _ service.RestoreOptions) (*service.RestoreResult, error) {
			return &service.RestoreResult{BackupID: "bkp-1", ShardsRestored: 2, Duration: time.Second}, nil
		},
		verifyFn: func(_ context.Context, _ string) (*service.VerifyResult, error) {
			return &service.VerifyResult{Valid: true, ChecksumMatch: true, ExpectedChecksum: "abc", ActualChecksum: "abc"}, nil
		},
	}
}

func (s *stubMCPBackupService) CreateBackup(ctx context.Context, opts service.BackupOptions) (*service.BackupInfo, error) {
	return s.createFn(ctx, opts)
}
func (s *stubMCPBackupService) ListBackups(ctx context.Context) ([]service.BackupInfo, error) {
	return s.listFn(ctx)
}
func (s *stubMCPBackupService) GetBackup(ctx context.Context, id string) (*service.BackupInfo, error) {
	return s.getFn(ctx, id)
}
func (s *stubMCPBackupService) DeleteBackup(ctx context.Context, id string) error {
	return s.deleteFn(ctx, id)
}
func (s *stubMCPBackupService) RestoreBackup(ctx context.Context, opts service.RestoreOptions) (*service.RestoreResult, error) {
	return s.restoreFn(ctx, opts)
}
func (s *stubMCPBackupService) VerifyBackup(ctx context.Context, id string) (*service.VerifyResult, error) {
	return s.verifyFn(ctx, id)
}

// ---------------------------------------------------------------------------
// Stub rebalance service
// ---------------------------------------------------------------------------

type stubMCPRebalanceService struct {
	statsFn   func(ctx context.Context, shardID uint64) (*service.ShardStats, error)
	planFn    func(ctx context.Context, opts *service.RebalancePlanOptions) (*service.RebalancePlanResult, error)
	executeFn func(ctx context.Context, plan *service.RebalancePlanResult) (*service.RebalanceExecutionResult, error)
	reportFn  func(ctx context.Context) (*service.ImbalanceReportResult, error)
}

var _ service.RebalanceServicer = (*stubMCPRebalanceService)(nil)

func newStubMCPRebalanceService() *stubMCPRebalanceService {
	return &stubMCPRebalanceService{
		statsFn: func(_ context.Context, shardID uint64) (*service.ShardStats, error) {
			return &service.ShardStats{ShardID: shardID, KeyCount: 100, ByteCount: 4096, LeaderID: 1, ReplicaCount: 3}, nil
		},
		planFn: func(_ context.Context, _ *service.RebalancePlanOptions) (*service.RebalancePlanResult, error) {
			return &service.RebalancePlanResult{
				Moves: []service.RebalanceMovePlan{
					{ShardID: 1, FromNode: "n1", ToNode: "n2", EstimatedBytes: 512},
				},
				EstimatedDuration: 2 * time.Second,
				CurrentImbalance:  0.25,
			}, nil
		},
		executeFn: func(_ context.Context, _ *service.RebalancePlanResult) (*service.RebalanceExecutionResult, error) {
			return &service.RebalanceExecutionResult{
				MovesCompleted: 1,
				MovesFailed:    0,
				Duration:       3 * time.Second,
				FinalImbalance: 0.05,
			}, nil
		},
		reportFn: func(_ context.Context) (*service.ImbalanceReportResult, error) {
			return &service.ImbalanceReportResult{
				Nodes: []service.NodeLoadInfo{
					{NodeID: "n1", Address: "127.0.0.1:6300", ShardCount: 2, TotalKeys: 200},
				},
				ImbalanceScore: 0.1,
			}, nil
		},
	}
}

func (s *stubMCPRebalanceService) GetShardStats(ctx context.Context, shardID uint64) (*service.ShardStats, error) {
	return s.statsFn(ctx, shardID)
}
func (s *stubMCPRebalanceService) CreateRebalancePlan(ctx context.Context, opts *service.RebalancePlanOptions) (*service.RebalancePlanResult, error) {
	return s.planFn(ctx, opts)
}
func (s *stubMCPRebalanceService) ExecuteRebalance(ctx context.Context, plan *service.RebalancePlanResult) (*service.RebalanceExecutionResult, error) {
	return s.executeFn(ctx, plan)
}
func (s *stubMCPRebalanceService) GetImbalanceReport(ctx context.Context) (*service.ImbalanceReportResult, error) {
	return s.reportFn(ctx)
}

// ---------------------------------------------------------------------------
// Stub ceremony service with controllable custodian methods
// ---------------------------------------------------------------------------

type stubMCPCeremonySvc struct {
}

var _ service.CeremonyServicer = (*stubMCPCeremonySvc)(nil)

func newStubMCPCeremonySvc() *stubMCPCeremonySvc {
	return &stubMCPCeremonySvc{}
}

// CeremonyInitialize — not used in custodian tests.
func (s *stubMCPCeremonySvc) CeremonyInitialize(_ context.Context, _ ceremony.CeremonyCA, _ *service.CeremonyInitializeOptions) (*service.CeremonyInitResult, error) {
	return nil, nil
}
func (s *stubMCPCeremonySvc) CeremonySignCSR(_ context.Context, _, _, _, _ string) (*service.CeremonySignCSRResult, error) {
	return nil, nil
}
func (s *stubMCPCeremonySvc) CeremonyStatus(_ context.Context) (*service.CeremonyStatusInfo, error) {
	return nil, nil
}

// ---------------------------------------------------------------------------
// WithBackupService server option
// ---------------------------------------------------------------------------

func TestServer_WithBackupService(t *testing.T) {
	bkpSvc := newStubMCPBackupService()
	s := NewServer(newMockKVService(), newMockAdminService(), ":0",
		WithBackupService(bkpSvc))

	if s.backupSvc != bkpSvc {
		t.Error("backupSvc not set on server")
	}

	tools := s.MCPServer().ListTools()
	for _, name := range []string{
		"qrdb_backup_create",
		"qrdb_backup_list",
		"qrdb_backup_get",
		"qrdb_backup_delete",
		"qrdb_backup_restore",
		"qrdb_backup_verify",
	} {
		if _, ok := tools[name]; !ok {
			t.Errorf("tool %s not registered", name)
		}
	}
}

// ---------------------------------------------------------------------------
// WithRebalanceService server option
// ---------------------------------------------------------------------------

func TestServer_WithRebalanceService(t *testing.T) {
	rbSvc := newStubMCPRebalanceService()
	s := NewServer(newMockKVService(), newMockAdminService(), ":0",
		WithRebalanceService(rbSvc))

	if s.rebalanceSvc != rbSvc {
		t.Error("rebalanceSvc not set on server")
	}

	tools := s.MCPServer().ListTools()
	for _, name := range []string{
		"qrdb_rebalance_shard_stats",
		"qrdb_rebalance_plan",
		"qrdb_rebalance_execute",
		"qrdb_rebalance_report",
	} {
		if _, ok := tools[name]; !ok {
			t.Errorf("tool %s not registered", name)
		}
	}
}

// ---------------------------------------------------------------------------
// parseShardIDList
// ---------------------------------------------------------------------------

func TestParseShardIDList_Empty(t *testing.T) {
	req := buildCallToolRequest(t, "test", map[string]any{})
	ids, err := parseShardIDList(req, "shard_ids")
	if err != nil || len(ids) != 0 {
		t.Errorf("got (%v, %v), want an empty list", ids, err)
	}
}

func TestParseShardIDList_NonSliceRefused(t *testing.T) {
	req := buildCallToolRequest(t, "test", map[string]any{"shard_ids": "bad"})
	ids, err := parseShardIDList(req, "shard_ids")
	if ids != nil {
		t.Errorf("a refused argument returned %v", ids)
	}
	assertToolArgumentError(t, err, "shard_ids")
}

func TestParseShardIDList_ValidSlice(t *testing.T) {
	req := buildCallToolRequest(t, "test", map[string]any{
		"shard_ids": []interface{}{float64(1), float64(3)},
	})
	ids, err := parseShardIDList(req, "shard_ids")
	if err != nil || !slices.Equal(ids, []uint64{1, 3}) {
		t.Errorf("got (%v, %v), want [1 3]", ids, err)
	}
}

func TestParseShardIDList_NonNumberRefused(t *testing.T) {
	req := buildCallToolRequest(t, "test", map[string]any{
		"shard_ids": []interface{}{float64(5), "bad", float64(7)},
	})
	ids, err := parseShardIDList(req, "shard_ids")
	if ids != nil {
		t.Errorf("a refused argument returned %v", ids)
	}
	assertToolArgumentError(t, err, "shard_ids")
}

// ---------------------------------------------------------------------------
// marshalToolResult – error path
// ---------------------------------------------------------------------------

func TestMarshalToolResult_Success(t *testing.T) {
	type payload struct {
		ID string `json:"id"`
	}
	result, err := marshalToolResult("test", payload{ID: "abc"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	text := resultText(t, result)
	var p payload
	if err := json.Unmarshal([]byte(text), &p); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if p.ID != "abc" {
		t.Errorf("id = %q, want abc", p.ID)
	}
}

// ---------------------------------------------------------------------------
// handleBackupCreate – missing destination / base64 key / success / error
// ---------------------------------------------------------------------------

func TestHandleBackupCreate_MissingDestination(t *testing.T) {
	svc := newStubMCPBackupService()
	handler := handleBackupCreate(svc)
	req := buildCallToolRequest(t, "qrdb_backup_create", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing destination")
	}
}

func TestHandleBackupCreate_Success(t *testing.T) {
	svc := newStubMCPBackupService()
	handler := handleBackupCreate(svc)

	req := buildCallToolRequest(t, "qrdb_backup_create", map[string]any{
		"destination": "/backups",
		"compression": "zstd",
		"encryption":  "aes256",
		"key_ref":     "/etc/qrdb/backup.key",
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result: %s", resultText(t, result))
	}
	text := resultText(t, result)
	if text == "" {
		t.Error("expected non-empty result text")
	}
}

func TestHandleBackupCreate_ServiceError(t *testing.T) {
	svc := newStubMCPBackupService()
	svc.createFn = func(_ context.Context, _ service.BackupOptions) (*service.BackupInfo, error) {
		return nil, errors.New("storage full")
	}
	handler := handleBackupCreate(svc)
	req := buildCallToolRequest(t, "qrdb_backup_create", map[string]any{
		"destination": "/backups",
	})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleBackupList
// ---------------------------------------------------------------------------

func TestHandleBackupList_Success(t *testing.T) {
	svc := newStubMCPBackupService()
	handler := handleBackupList(svc)
	req := buildCallToolRequest(t, "qrdb_backup_list", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result: %s", resultText(t, result))
	}
}

func TestHandleBackupList_ServiceError(t *testing.T) {
	svc := newStubMCPBackupService()
	svc.listFn = func(_ context.Context) ([]service.BackupInfo, error) {
		return nil, errors.New("list failed")
	}
	handler := handleBackupList(svc)
	req := buildCallToolRequest(t, "qrdb_backup_list", map[string]any{})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleBackupGet
// ---------------------------------------------------------------------------

func TestHandleBackupGet_MissingID(t *testing.T) {
	svc := newStubMCPBackupService()
	handler := handleBackupGet(svc)
	req := buildCallToolRequest(t, "qrdb_backup_get", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing id")
	}
}

func TestHandleBackupGet_Success(t *testing.T) {
	svc := newStubMCPBackupService()
	handler := handleBackupGet(svc)
	req := buildCallToolRequest(t, "qrdb_backup_get", map[string]any{"id": "bkp-1"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result")
	}
}

func TestHandleBackupGet_ServiceError(t *testing.T) {
	svc := newStubMCPBackupService()
	svc.getFn = func(_ context.Context, _ string) (*service.BackupInfo, error) {
		return nil, errors.New("not found")
	}
	handler := handleBackupGet(svc)
	req := buildCallToolRequest(t, "qrdb_backup_get", map[string]any{"id": "bkp-1"})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleBackupDelete
// ---------------------------------------------------------------------------

func TestHandleBackupDelete_MissingID(t *testing.T) {
	svc := newStubMCPBackupService()
	handler := handleBackupDelete(svc)
	req := buildCallToolRequest(t, "qrdb_backup_delete", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing id")
	}
}

func TestHandleBackupDelete_Success(t *testing.T) {
	svc := newStubMCPBackupService()
	handler := handleBackupDelete(svc)
	req := buildCallToolRequest(t, "qrdb_backup_delete", map[string]any{"id": "bkp-1"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result")
	}
}

func TestHandleBackupDelete_ServiceError(t *testing.T) {
	svc := newStubMCPBackupService()
	svc.deleteFn = func(_ context.Context, _ string) error { return errors.New("locked") }
	handler := handleBackupDelete(svc)
	req := buildCallToolRequest(t, "qrdb_backup_delete", map[string]any{"id": "bkp-1"})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleBackupRestore
// ---------------------------------------------------------------------------

func TestHandleBackupRestore_MissingBackupID(t *testing.T) {
	svc := newStubMCPBackupService()
	handler := handleBackupRestore(svc)
	req := buildCallToolRequest(t, "qrdb_backup_restore", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing backup_id")
	}
}

func TestHandleBackupRestore_Success(t *testing.T) {
	var got service.RestoreOptions
	svc := newStubMCPBackupService()
	svc.restoreFn = func(_ context.Context, opts service.RestoreOptions) (*service.RestoreResult, error) {
		got = opts
		return &service.RestoreResult{BackupID: opts.BackupID, ShardsRestored: 1}, nil
	}
	handler := handleBackupRestore(svc)
	req := buildCallToolRequest(t, "qrdb_backup_restore", map[string]any{
		"backup_id":          "bkp-1",
		"target_shards":      []interface{}{float64(1)},
		"validate_first":     true,
		"decryption_key_ref": "/etc/qrdb/backup.key",
		// Not an argument of the tool: the server decides it.
		"online": false,
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !got.Online {
		t.Errorf("service got options %+v, want the request marked online", got)
	}
	if result.IsError {
		t.Errorf("unexpected error result: %s", resultText(t, result))
	}
}

func TestHandleBackupRestore_ServiceError(t *testing.T) {
	svc := newStubMCPBackupService()
	svc.restoreFn = func(_ context.Context, _ service.RestoreOptions) (*service.RestoreResult, error) {
		return nil, errors.New("restore failed")
	}
	handler := handleBackupRestore(svc)
	req := buildCallToolRequest(t, "qrdb_backup_restore", map[string]any{"backup_id": "bkp-1"})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// Shard lists of handleBackupCreate and handleBackupRestore
// ---------------------------------------------------------------------------

// backupShardListTools drives the two backup tools that take a shard list.
// call returns the list the service was given and whether it was reached.
var backupShardListTools = []struct {
	tool, arg string
	call      func(t *testing.T, args map[string]any) (shards []uint64, called bool, err error)
}{
	{"qrdb_backup_create", "shard_ids", func(t *testing.T, args map[string]any) (shards []uint64, called bool, err error) {
		svc := newStubMCPBackupService()
		create := svc.createFn
		svc.createFn = func(ctx context.Context, opts service.BackupOptions) (*service.BackupInfo, error) {
			shards, called = opts.ShardIDs, true
			return create(ctx, opts)
		}
		args["destination"] = "/backups"
		_, err = handleBackupCreate(svc)(context.Background(), buildCallToolRequest(t, "qrdb_backup_create", args))
		return shards, called, err
	}},
	{"qrdb_backup_restore", "target_shards", func(t *testing.T, args map[string]any) (shards []uint64, called bool, err error) {
		svc := newStubMCPBackupService()
		restore := svc.restoreFn
		svc.restoreFn = func(ctx context.Context, opts service.RestoreOptions) (*service.RestoreResult, error) {
			shards, called = opts.TargetShards, true
			return restore(ctx, opts)
		}
		args["backup_id"] = "bkp-1"
		_, err = handleBackupRestore(svc)(context.Background(), buildCallToolRequest(t, "qrdb_backup_restore", args))
		return shards, called, err
	}},
}

// A shard list that cannot be read in full is refused before the service is
// called: a dropped element would widen the selection, up to every shard.
func TestHandleBackup_ShardListRefusals(t *testing.T) {
	for _, tc := range backupShardListTools {
		for name, list := range map[string]any{
			"string element":  []any{"3"},
			"mixed elements":  []any{float64(5), "bad", float64(7)},
			"null element":    []any{nil},
			"negative":        []any{float64(-1)},
			"fraction":        []any{1.5},
			"above 2^53":      []any{float64(1 << 54)},
			"string":          "3",
			"number":          float64(3),
			"object":          map[string]any{"0": float64(3)},
			"boolean as list": true,
		} {
			t.Run(tc.tool+"/"+name, func(t *testing.T) {
				shards, called, err := tc.call(t, map[string]any{tc.arg: list})
				if called {
					t.Errorf("the service was called with shards %v", shards)
				}
				var toolErr *ToolError
				if !errors.As(err, &toolErr) || toolErr.Tool != tc.tool {
					t.Errorf("err = %v, want a ToolError of %s", err, tc.tool)
				}
				assertToolArgumentError(t, err, tc.arg)
			})
		}
	}
}

// A valid list reaches the service unchanged; an absent argument, null and an
// empty array all select every shard.
func TestHandleBackup_ShardListAccepted(t *testing.T) {
	for _, tc := range backupShardListTools {
		for name, c := range map[string]struct {
			args map[string]any
			want []uint64
		}{
			"list":   {map[string]any{tc.arg: []any{float64(3), float64(0), float64(1 << 53)}}, []uint64{3, 0, 1 << 53}},
			"absent": {map[string]any{}, nil},
			"null":   {map[string]any{tc.arg: nil}, nil},
			"empty":  {map[string]any{tc.arg: []any{}}, nil},
		} {
			t.Run(tc.tool+"/"+name, func(t *testing.T) {
				shards, called, err := tc.call(t, c.args)
				if err != nil || !called {
					t.Fatalf("called = %v, err = %v; want the service called", called, err)
				}
				if !slices.Equal(shards, c.want) {
					t.Errorf("service was given shards %v, want %v", shards, c.want)
				}
			})
		}
	}
}

// ---------------------------------------------------------------------------
// handleBackupVerify
// ---------------------------------------------------------------------------

func TestHandleBackupVerify_MissingID(t *testing.T) {
	svc := newStubMCPBackupService()
	handler := handleBackupVerify(svc)
	req := buildCallToolRequest(t, "qrdb_backup_verify", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing id")
	}
}

func TestHandleBackupVerify_Success(t *testing.T) {
	svc := newStubMCPBackupService()
	handler := handleBackupVerify(svc)
	req := buildCallToolRequest(t, "qrdb_backup_verify", map[string]any{"id": "bkp-1"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result")
	}
}

func TestHandleBackupVerify_ServiceError(t *testing.T) {
	svc := newStubMCPBackupService()
	svc.verifyFn = func(_ context.Context, _ string) (*service.VerifyResult, error) {
		return nil, errors.New("checksum unavailable")
	}
	handler := handleBackupVerify(svc)
	req := buildCallToolRequest(t, "qrdb_backup_verify", map[string]any{"id": "bkp-1"})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleRebalanceShardStats
// ---------------------------------------------------------------------------

func TestHandleRebalanceShardStats_Success(t *testing.T) {
	svc := newStubMCPRebalanceService()
	handler := handleRebalanceShardStats(svc)
	req := buildCallToolRequest(t, "qrdb_rebalance_shard_stats", map[string]any{"shard_id": float64(3)})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result: %s", resultText(t, result))
	}
}

func TestHandleRebalanceShardStats_ServiceError(t *testing.T) {
	svc := newStubMCPRebalanceService()
	svc.statsFn = func(_ context.Context, _ uint64) (*service.ShardStats, error) {
		return nil, errors.New("shard not found")
	}
	handler := handleRebalanceShardStats(svc)
	req := buildCallToolRequest(t, "qrdb_rebalance_shard_stats", map[string]any{"shard_id": float64(1)})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleRebalancePlan
// ---------------------------------------------------------------------------

func TestHandleRebalancePlan_Success(t *testing.T) {
	svc := newStubMCPRebalanceService()
	handler := handleRebalancePlan(svc)
	req := buildCallToolRequest(t, "qrdb_rebalance_plan", map[string]any{
		"max_moves":      float64(5),
		"dry_run":        true,
		"target_balance": float64(80),
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result: %s", resultText(t, result))
	}
}

func TestHandleRebalancePlan_ServiceError(t *testing.T) {
	svc := newStubMCPRebalanceService()
	svc.planFn = func(_ context.Context, _ *service.RebalancePlanOptions) (*service.RebalancePlanResult, error) {
		return nil, errors.New("cluster unreachable")
	}
	handler := handleRebalancePlan(svc)
	req := buildCallToolRequest(t, "qrdb_rebalance_plan", map[string]any{})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleRebalanceExecute
// ---------------------------------------------------------------------------

func TestHandleRebalanceExecute_MissingPlan(t *testing.T) {
	svc := newStubMCPRebalanceService()
	handler := handleRebalanceExecute(svc)
	req := buildCallToolRequest(t, "qrdb_rebalance_execute", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing plan")
	}
}

func TestHandleRebalanceExecute_InvalidJSON(t *testing.T) {
	svc := newStubMCPRebalanceService()
	handler := handleRebalanceExecute(svc)
	req := buildCallToolRequest(t, "qrdb_rebalance_execute", map[string]any{
		"plan": "not-json",
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for invalid plan JSON")
	}
}

func TestHandleRebalanceExecute_Success(t *testing.T) {
	svc := newStubMCPRebalanceService()
	handler := handleRebalanceExecute(svc)
	planJSON, _ := json.Marshal(service.RebalancePlanResult{
		Moves: []service.RebalanceMovePlan{
			{ShardID: 1, FromNode: "n1", ToNode: "n2", EstimatedBytes: 256},
		},
	})
	req := buildCallToolRequest(t, "qrdb_rebalance_execute", map[string]any{
		"plan": string(planJSON),
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result: %s", resultText(t, result))
	}
}

func TestHandleRebalanceExecute_ServiceError(t *testing.T) {
	svc := newStubMCPRebalanceService()
	svc.executeFn = func(_ context.Context, _ *service.RebalancePlanResult) (*service.RebalanceExecutionResult, error) {
		return nil, errors.New("execution failed")
	}
	handler := handleRebalanceExecute(svc)
	planJSON, _ := json.Marshal(service.RebalancePlanResult{})
	req := buildCallToolRequest(t, "qrdb_rebalance_execute", map[string]any{
		"plan": string(planJSON),
	})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleRebalanceReport
// ---------------------------------------------------------------------------

func TestHandleRebalanceReport_Success(t *testing.T) {
	svc := newStubMCPRebalanceService()
	handler := handleRebalanceReport(svc)
	req := buildCallToolRequest(t, "qrdb_rebalance_report", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result: %s", resultText(t, result))
	}
}

func TestHandleRebalanceReport_ServiceError(t *testing.T) {
	svc := newStubMCPRebalanceService()
	svc.reportFn = func(_ context.Context) (*service.ImbalanceReportResult, error) {
		return nil, errors.New("metrics unavailable")
	}
	handler := handleRebalanceReport(svc)
	req := buildCallToolRequest(t, "qrdb_rebalance_report", map[string]any{})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleDatabaseSeal
// ---------------------------------------------------------------------------

func TestHandleDatabaseSeal_MissingName(t *testing.T) {
	svc := newStubMCPDBWithBarrier()
	handler := handleDatabaseSeal(svc)
	req := buildCallToolRequest(t, "qrdb_database_seal", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing name")
	}
}

func TestHandleDatabaseSeal_Success(t *testing.T) {
	svc := newStubMCPDBWithBarrier()
	handler := handleDatabaseSeal(svc)
	req := buildCallToolRequest(t, "qrdb_database_seal", map[string]any{"name": "mydb"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result: %s", resultText(t, result))
	}
}

func TestHandleDatabaseSeal_ServiceError(t *testing.T) {
	svc := newStubMCPDBWithBarrier()
	svc.sealFn = func(_ context.Context, _ string) error { return errors.New("seal failed") }
	handler := handleDatabaseSeal(svc)
	req := buildCallToolRequest(t, "qrdb_database_seal", map[string]any{"name": "mydb"})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleDatabaseUnseal
// ---------------------------------------------------------------------------

func TestHandleDatabaseUnseal_MissingName(t *testing.T) {
	svc := newStubMCPDBWithBarrier()
	handler := handleDatabaseUnseal(svc)
	req := buildCallToolRequest(t, "qrdb_database_unseal", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing name")
	}
}

func TestHandleDatabaseUnseal_Success(t *testing.T) {
	svc := newStubMCPDBWithBarrier()
	handler := handleDatabaseUnseal(svc)
	req := buildCallToolRequest(t, "qrdb_database_unseal", map[string]any{
		"name":   "mydb",
		"secret": "mysecret",
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result: %s", resultText(t, result))
	}
}

func TestHandleDatabaseUnseal_ServiceError(t *testing.T) {
	svc := newStubMCPDBWithBarrier()
	svc.unsealFn = func(_ context.Context, _ string, _ seal.Credentials) error {
		return errors.New("wrong secret")
	}
	handler := handleDatabaseUnseal(svc)
	req := buildCallToolRequest(t, "qrdb_database_unseal", map[string]any{
		"name":   "mydb",
		"secret": "bad",
	})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleDatabaseBarrierStatus
// ---------------------------------------------------------------------------

func TestHandleDatabaseBarrierStatus_MissingName(t *testing.T) {
	svc := newStubMCPDBWithBarrier()
	handler := handleDatabaseBarrierStatus(svc)
	req := buildCallToolRequest(t, "qrdb_database_barrier_status", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing name")
	}
}

func TestHandleDatabaseBarrierStatus_Success(t *testing.T) {
	svc := newStubMCPDBWithBarrier()
	handler := handleDatabaseBarrierStatus(svc)
	req := buildCallToolRequest(t, "qrdb_database_barrier_status", map[string]any{"name": "mydb"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result: %s", resultText(t, result))
	}
}

func TestHandleDatabaseBarrierStatus_ServiceError(t *testing.T) {
	svc := newStubMCPDBWithBarrier()
	svc.barrierStatusFn = func(_ string) (*seal.BarrierStatus, error) {
		return nil, errors.New("database not found")
	}
	handler := handleDatabaseBarrierStatus(svc)
	req := buildCallToolRequest(t, "qrdb_database_barrier_status", map[string]any{"name": "mydb"})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleCredentialStore
// ---------------------------------------------------------------------------

func TestHandleCredentialStore_MissingName(t *testing.T) {
	svc := newMockCredentialService()
	handler := handleCredentialStore(svc)
	req := buildCallToolRequest(t, "qrdb_credential_store", map[string]any{"value": "v"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing name")
	}
}

func TestHandleCredentialStore_MissingValue(t *testing.T) {
	svc := newMockCredentialService()
	handler := handleCredentialStore(svc)
	req := buildCallToolRequest(t, "qrdb_credential_store", map[string]any{"name": "mykey"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing value")
	}
}

func TestHandleCredentialStore_Success(t *testing.T) {
	svc := newMockCredentialService()
	stored := ""
	svc.storeFn = func(_ context.Context, name string, _ []byte) error {
		stored = name
		return nil
	}
	handler := handleCredentialStore(svc)
	req := buildCallToolRequest(t, "qrdb_credential_store", map[string]any{
		"name":  "mykey",
		"value": base64.StdEncoding.EncodeToString([]byte("s3cr3t")),
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result: %s", resultText(t, result))
	}
	if stored != "mykey" {
		t.Errorf("stored = %q, want mykey", stored)
	}
}

func TestHandleCredentialStore_ServiceError(t *testing.T) {
	svc := newMockCredentialService()
	svc.storeFn = func(_ context.Context, _ string, _ []byte) error {
		return errors.New("barrier sealed")
	}
	handler := handleCredentialStore(svc)
	req := buildCallToolRequest(t, "qrdb_credential_store", map[string]any{
		"name":  "k",
		"value": base64.StdEncoding.EncodeToString([]byte("v")),
	})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

// ---------------------------------------------------------------------------
// handleCredentialRetrieve
// ---------------------------------------------------------------------------

func TestHandleCredentialRetrieve_MissingName(t *testing.T) {
	svc := newMockCredentialService()
	handler := handleCredentialRetrieve(svc)
	req := buildCallToolRequest(t, "qrdb_credential_retrieve", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing name")
	}
}

func TestHandleCredentialRetrieve_Success(t *testing.T) {
	svc := newMockCredentialService()
	svc.retrieveFn = func(_ context.Context, _ string) ([]byte, error) {
		return []byte("retrieved-value"), nil
	}
	handler := handleCredentialRetrieve(svc)
	req := buildCallToolRequest(t, "qrdb_credential_retrieve", map[string]any{"name": "mykey"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Errorf("unexpected error result")
	}
	decoded, decErr := base64.StdEncoding.DecodeString(resultText(t, result))
	if decErr != nil {
		t.Fatalf("result is not valid base64: %v", decErr)
	}
	if string(decoded) != "retrieved-value" {
		t.Errorf("value = %q, want retrieved-value", string(decoded))
	}
}

func TestHandleCredentialRetrieve_ServiceError(t *testing.T) {
	svc := newMockCredentialService()
	svc.retrieveFn = func(_ context.Context, _ string) ([]byte, error) {
		return nil, errors.New("not found")
	}
	handler := handleCredentialRetrieve(svc)
	req := buildCallToolRequest(t, "qrdb_credential_retrieve", map[string]any{"name": "k"})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error from service failure")
	}
}

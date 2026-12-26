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

package sdk_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// Mock rebalance service for SDK client tests
// ---------------------------------------------------------------------------

type mockRebalanceServiceSDK struct {
	getShardStatsFn       func(ctx context.Context, shardID uint64) (*service.ShardStats, error)
	createRebalancePlanFn func(ctx context.Context, opts *service.RebalancePlanOptions) (*service.RebalancePlanResult, error)
	executeRebalanceFn    func(ctx context.Context, plan *service.RebalancePlanResult) (*service.RebalanceExecutionResult, error)
	getImbalanceReportFn  func(ctx context.Context) (*service.ImbalanceReportResult, error)
}

func (m *mockRebalanceServiceSDK) GetShardStats(ctx context.Context, shardID uint64) (*service.ShardStats, error) {
	if m.getShardStatsFn != nil {
		return m.getShardStatsFn(ctx, shardID)
	}
	return &service.ShardStats{
		ShardID:      shardID,
		KeyCount:     50,
		ByteCount:    1024,
		LeaderID:     1,
		ReplicaCount: 3,
	}, nil
}

func (m *mockRebalanceServiceSDK) CreateRebalancePlan(ctx context.Context, opts *service.RebalancePlanOptions) (*service.RebalancePlanResult, error) {
	if m.createRebalancePlanFn != nil {
		return m.createRebalancePlanFn(ctx, opts)
	}
	return &service.RebalancePlanResult{
		Moves: []service.RebalanceMovePlan{
			{ShardID: 1, FromNode: "node1:9100", ToNode: "node2:9100", EstimatedBytes: 512},
		},
		EstimatedDuration: 3 * time.Second,
		CurrentImbalance:  0.4,
	}, nil
}

func (m *mockRebalanceServiceSDK) ExecuteRebalance(ctx context.Context, plan *service.RebalancePlanResult) (*service.RebalanceExecutionResult, error) {
	if m.executeRebalanceFn != nil {
		return m.executeRebalanceFn(ctx, plan)
	}
	return &service.RebalanceExecutionResult{
		MovesCompleted: len(plan.Moves),
		MovesFailed:    0,
		Duration:       1 * time.Second,
		FinalImbalance: 0.02,
	}, nil
}

func (m *mockRebalanceServiceSDK) GetImbalanceReport(ctx context.Context) (*service.ImbalanceReportResult, error) {
	if m.getImbalanceReportFn != nil {
		return m.getImbalanceReportFn(ctx)
	}
	return &service.ImbalanceReportResult{
		Nodes: []service.NodeLoadInfo{
			{NodeID: "node-1", Address: "10.0.0.1:9100", ShardCount: 2, TotalKeys: 100, TotalBytes: 2048, LeaderCount: 1},
		},
		ImbalanceScore: 0.0,
		Hotspots:       nil,
	}, nil
}

// newRebalanceClient creates an SDK client with embedded transport and
// rebalance service wired in.
func newRebalanceClient(t *testing.T) *sdk.Client {
	t.Helper()
	kvSvc := newMockKVService()
	adminSvc := &mockAdminService{}
	rebalanceSvc := &mockRebalanceServiceSDK{}

	tr, err := embedded.New(kvSvc, adminSvc, embedded.WithRebalanceService(rebalanceSvc))
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}

	client, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client
}

// ---------------------------------------------------------------------------
// GetShardStats through SDK client
// ---------------------------------------------------------------------------

func TestClient_Rebalance_GetShardStats_Success(t *testing.T) {
	client := newRebalanceClient(t)
	defer client.Close()

	ctx := context.Background()
	stats, err := client.Rebalance().GetShardStats(ctx, 42)
	if err != nil {
		t.Fatalf("GetShardStats: %v", err)
	}
	if stats.ShardID != 42 {
		t.Fatalf("expected ShardID 42, got %d", stats.ShardID)
	}
	if stats.KeyCount != 50 {
		t.Fatalf("expected KeyCount 50, got %d", stats.KeyCount)
	}
	if stats.ByteCount != 1024 {
		t.Fatalf("expected ByteCount 1024, got %d", stats.ByteCount)
	}
	if stats.LeaderID != 1 {
		t.Fatalf("expected LeaderID 1, got %d", stats.LeaderID)
	}
	if stats.ReplicaCount != 3 {
		t.Fatalf("expected ReplicaCount 3, got %d", stats.ReplicaCount)
	}
}

func TestClient_Rebalance_GetShardStats_AfterClose(t *testing.T) {
	client := newRebalanceClient(t)
	_ = client.Close()

	_, err := client.Rebalance().GetShardStats(context.Background(), 1)
	if err == nil {
		t.Fatal("expected error after close")
	}
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// CreateRebalancePlan through SDK client
// ---------------------------------------------------------------------------

func TestClient_Rebalance_CreateRebalancePlan_Success(t *testing.T) {
	client := newRebalanceClient(t)
	defer client.Close()

	ctx := context.Background()
	plan, err := client.Rebalance().CreateRebalancePlan(ctx, &transport.RebalancePlanRequest{
		MaxMoves: 10,
		DryRun:   true,
	})
	if err != nil {
		t.Fatalf("CreateRebalancePlan: %v", err)
	}
	if len(plan.Moves) != 1 {
		t.Fatalf("expected 1 move, got %d", len(plan.Moves))
	}
	if plan.EstimatedDuration != 3*time.Second {
		t.Fatalf("expected 3s duration, got %v", plan.EstimatedDuration)
	}
	if plan.CurrentImbalance != 0.4 {
		t.Fatalf("expected CurrentImbalance 0.4, got %f", plan.CurrentImbalance)
	}
}

func TestClient_Rebalance_CreateRebalancePlan_AfterClose(t *testing.T) {
	client := newRebalanceClient(t)
	_ = client.Close()

	_, err := client.Rebalance().CreateRebalancePlan(context.Background(), &transport.RebalancePlanRequest{})
	if err == nil {
		t.Fatal("expected error after close")
	}
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// ExecuteRebalance through SDK client
// ---------------------------------------------------------------------------

func TestClient_Rebalance_ExecuteRebalance_Success(t *testing.T) {
	client := newRebalanceClient(t)
	defer client.Close()

	ctx := context.Background()
	plan := &transport.RebalancePlan{
		Moves: []transport.RebalanceMove{
			{ShardID: 1, FromNode: "a", ToNode: "b", EstimatedBytes: 256},
		},
		EstimatedDuration: 2 * time.Second,
		CurrentImbalance:  0.5,
	}

	result, err := client.Rebalance().ExecuteRebalance(ctx, plan)
	if err != nil {
		t.Fatalf("ExecuteRebalance: %v", err)
	}
	if result.MovesCompleted != 1 {
		t.Fatalf("expected 1 completed move, got %d", result.MovesCompleted)
	}
	if result.MovesFailed != 0 {
		t.Fatalf("expected 0 failed moves, got %d", result.MovesFailed)
	}
	if result.FinalImbalance != 0.02 {
		t.Fatalf("expected FinalImbalance 0.02, got %f", result.FinalImbalance)
	}
}

func TestClient_Rebalance_ExecuteRebalance_AfterClose(t *testing.T) {
	client := newRebalanceClient(t)
	_ = client.Close()

	_, err := client.Rebalance().ExecuteRebalance(context.Background(), &transport.RebalancePlan{})
	if err == nil {
		t.Fatal("expected error after close")
	}
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// GetImbalanceReport through SDK client
// ---------------------------------------------------------------------------

func TestClient_Rebalance_GetImbalanceReport_Success(t *testing.T) {
	client := newRebalanceClient(t)
	defer client.Close()

	ctx := context.Background()
	report, err := client.Rebalance().GetImbalanceReport(ctx)
	if err != nil {
		t.Fatalf("GetImbalanceReport: %v", err)
	}
	if len(report.Nodes) != 1 {
		t.Fatalf("expected 1 node, got %d", len(report.Nodes))
	}
	if report.Nodes[0].NodeID != "node-1" {
		t.Fatalf("expected NodeID node-1, got %s", report.Nodes[0].NodeID)
	}
	if report.ImbalanceScore != 0.0 {
		t.Fatalf("expected ImbalanceScore 0.0, got %f", report.ImbalanceScore)
	}
	if report.Hotspots != nil {
		t.Fatalf("expected nil hotspots, got %v", report.Hotspots)
	}
}

func TestClient_Rebalance_GetImbalanceReport_AfterClose(t *testing.T) {
	client := newRebalanceClient(t)
	_ = client.Close()

	_, err := client.Rebalance().GetImbalanceReport(context.Background())
	if err == nil {
		t.Fatal("expected error after close")
	}
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T: %v", err, err)
	}
}

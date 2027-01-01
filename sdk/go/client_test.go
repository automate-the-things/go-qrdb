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

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// Mock services (duplicated here to avoid circular test imports)
// ---------------------------------------------------------------------------

// mockKVService is the in-memory KV service the transport tests share.
type mockKVService = servicetest.KVService

func newMockKVService() *mockKVService { return servicetest.NewOrderedKVService() }

type mockAdminService struct{}

func (m *mockAdminService) Health(_ context.Context) (*service.HealthStatus, error) {
	return &service.HealthStatus{Status: "ok", Leader: true}, nil
}

func (m *mockAdminService) Status(_ context.Context) (*service.StatusInfo, error) {
	return &service.StatusInfo{
		NodeID:     "test-node",
		ShardCount: 1,
	}, nil
}

func (m *mockAdminService) Peers(_ context.Context) (*service.PeersInfo, error) {
	return &service.PeersInfo{
		Shards: []service.ShardPeers{
			{ShardID: 0, LeaderID: 1, Peers: []service.PeerInfo{
				{ReplicaID: 1, Address: "127.0.0.1:63001", IsLeader: true},
			}},
		},
	}, nil
}

func (m *mockAdminService) AddMember(_ context.Context, _, _ uint64, _, _ string) error {
	return nil
}

func (m *mockAdminService) RemoveMember(_ context.Context, _, _ uint64) error {
	return nil
}

// PromoteMember implements service.MemberPromoter.
func (m *mockAdminService) PromoteMember(_ context.Context, _, _ uint64) error {
	return nil
}

func (m *mockAdminService) RequestSnapshot(_ context.Context, _ uint64) error {
	return nil
}

func (m *mockAdminService) Drain(_ context.Context) error {
	return nil
}

func (m *mockAdminService) Capabilities(_ context.Context) (*capabilities.Capabilities, error) {
	return &capabilities.Capabilities{
		KV:          true,
		MVCC:        true,
		Transaction: true,
		Batch:       true,
		Watch:       true,
		Lease:       true,
		Index:       true,
	}, nil
}

func (m *mockAdminService) StartShard(_ context.Context, _ *service.StartShardRequest) error {
	return nil
}

func (m *mockAdminService) StopShard(_ context.Context, _ uint64) error {
	return nil
}

func (m *mockAdminService) GetShardState(_ context.Context, shardID uint64) (*service.ShardStateResponse, error) {
	return &service.ShardStateResponse{
		ShardID:           shardID,
		ConfigChangeIndex: 1,
		Term:              2,
		LeaderID:          1,
		HasLeader:         true,
	}, nil
}

func (m *mockAdminService) GetTopology(_ context.Context) (*service.TopologyResponse, error) {
	return &service.TopologyResponse{
		NodeID:      "test-node",
		RaftAddress: "127.0.0.1:63001",
		ShardCount:  1,
	}, nil
}

func (m *mockAdminService) NodeCompaction(_ context.Context) (*compaction.Policy, error) {
	return nil, nil
}

func (m *mockAdminService) SetNodeCompaction(_ context.Context, _ *compaction.Policy) error {
	return nil
}

// ---------------------------------------------------------------------------
// NewClient tests
// ---------------------------------------------------------------------------

func TestNewClient_NilTransport(t *testing.T) {
	_, err := sdk.NewClient(nil)
	if err == nil {
		t.Fatal("expected error for nil transport")
	}
	var nilErr *sdk.NilTransportError
	if !errors.As(err, &nilErr) {
		t.Errorf("expected NilTransportError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// Client lifecycle tests
// ---------------------------------------------------------------------------

func TestClient_Connect(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)

	if err := client.Connect(context.Background()); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
}

func TestClient_Connect_AfterClose(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)
	_ = client.Close()

	err := client.Connect(context.Background())
	if err == nil {
		t.Fatal("expected error connecting after close")
	}
	var closedErr *sdk.ClientClosedError
	if !errors.As(err, &closedErr) {
		t.Errorf("expected ClientClosedError, got %T", err)
	}
}

func TestClient_Healthy(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)

	if !client.Healthy(context.Background()) {
		t.Error("expected healthy")
	}
}

func TestClient_Healthy_AfterClose(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)
	_ = client.Close()

	if client.Healthy(context.Background()) {
		t.Error("expected unhealthy after close")
	}
}

func TestClient_Close_Idempotent(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)

	if err := client.Close(); err != nil {
		t.Errorf("first close failed: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Errorf("second close failed: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Client KV operations via embedded transport
// ---------------------------------------------------------------------------

func TestClient_KV_PutGetDeleteRoundtrip(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)
	defer client.Close()

	ctx := context.Background()
	kv := client.KV()

	// Put.
	if err := kv.Put(ctx, "greeting", []byte("hello")); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	// Get.
	val, err := kv.Get(ctx, "greeting")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if string(val) != "hello" {
		t.Errorf("expected 'hello', got %q", string(val))
	}

	// Delete.
	if err := kv.Delete(ctx, "greeting"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	// Verify deleted.
	_, err = kv.Get(ctx, "greeting")
	if err == nil {
		t.Fatal("expected error after delete")
	}
	var knf *transport.KeyNotFoundError
	if !errors.As(err, &knf) {
		t.Errorf("expected KeyNotFoundError, got %T", err)
	}
}

func TestClient_KV_List(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)
	defer client.Close()

	ctx := context.Background()
	kv := client.KV()

	_ = kv.Put(ctx, "ns/a", []byte("1"))
	_ = kv.Put(ctx, "ns/b", []byte("2"))
	_ = kv.Put(ctx, "other", []byte("3"))

	keys, err := kv.List(ctx, "ns/")
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(keys) != 2 {
		t.Errorf("expected 2 keys, got %d", len(keys))
	}
}

// ---------------------------------------------------------------------------
// Client Admin operations via embedded transport
// ---------------------------------------------------------------------------

func TestClient_Admin_Health(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)
	defer client.Close()

	resp, err := client.Admin().Health(context.Background())
	if err != nil {
		t.Fatalf("Health failed: %v", err)
	}
	if resp.Status != "ok" {
		t.Errorf("expected 'ok', got %q", resp.Status)
	}
}

func TestClient_Admin_Status(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)
	defer client.Close()

	resp, err := client.Admin().Status(context.Background())
	if err != nil {
		t.Fatalf("Status failed: %v", err)
	}
	if resp.NodeID != "test-node" {
		t.Errorf("expected 'test-node', got %q", resp.NodeID)
	}
}

func TestClient_Admin_Peers(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)
	defer client.Close()

	resp, err := client.Admin().Peers(context.Background())
	if err != nil {
		t.Fatalf("Peers failed: %v", err)
	}
	if len(resp.Shards) != 1 {
		t.Fatalf("expected 1 shard, got %d", len(resp.Shards))
	}
}

func TestClient_Admin_AddMember(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)
	defer client.Close()

	err := client.Admin().AddMember(context.Background(), 0, 2, "10.0.0.2:63001", "")
	if err != nil {
		t.Fatalf("AddMember failed: %v", err)
	}
}

func TestClient_Admin_RemoveMember(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)
	defer client.Close()

	err := client.Admin().RemoveMember(context.Background(), 0, 2)
	if err != nil {
		t.Fatalf("RemoveMember failed: %v", err)
	}
}

func TestClient_Admin_RequestSnapshot(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)
	defer client.Close()

	err := client.Admin().RequestSnapshot(context.Background(), 0)
	if err != nil {
		t.Fatalf("RequestSnapshot failed: %v", err)
	}
}

func TestClient_Admin_Drain(t *testing.T) {
	tr, _ := embedded.New(newMockKVService(), &mockAdminService{})
	client, _ := sdk.NewClient(tr)
	defer client.Close()

	err := client.Admin().Drain(context.Background())
	if err != nil {
		t.Fatalf("Drain failed: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Error type tests
// ---------------------------------------------------------------------------

func TestClientError_Unwrap(t *testing.T) {
	inner := errors.New("oops")
	err := &sdk.ClientError{Op: "connect", Err: inner}
	if !errors.Is(err, inner) {
		t.Error("expected Unwrap to return inner error")
	}
	expected := "sdk: connect: oops"
	if err.Error() != expected {
		t.Errorf("expected %q, got %q", expected, err.Error())
	}
}

func TestClientClosedError_Message(t *testing.T) {
	err := &sdk.ClientClosedError{}
	expected := "sdk: client is closed"
	if err.Error() != expected {
		t.Errorf("expected %q, got %q", expected, err.Error())
	}
}

func TestNilTransportError_Message(t *testing.T) {
	err := &sdk.NilTransportError{}
	expected := "sdk: transport must not be nil"
	if err.Error() != expected {
		t.Errorf("expected %q, got %q", expected, err.Error())
	}
}

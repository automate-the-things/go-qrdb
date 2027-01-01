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
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	embeddedtransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// clusterVerbClient is what the refusal table calls: every cluster and
// rebalance verb of docs/clustering/api.md, on one transport.
type clusterVerbClient interface {
	transport.AdminClient
	transport.ClusterJoinTokenMinter
	transport.ObserverMemberAdder
	transport.LeaderTransferrer
	transport.ReplicaStateHasher
	transport.FeatureWithdrawer
	transport.JoinRequestReviewer
	transport.SystemNodeSetter

	GetShardStats(ctx context.Context, shardID uint64) (*transport.ShardStatsResponse, error)
	CreateRebalancePlan(ctx context.Context, req *transport.RebalancePlanRequest) (*transport.RebalancePlan, error)
	ExecuteRebalance(ctx context.Context, plan *transport.RebalancePlan) (*transport.RebalanceResult, error)
	GetImbalanceReport(ctx context.Context) (*transport.ImbalanceReport, error)
}

// raftOnlyVerbs is every verb docs/clustering/api.md calls raft mode only.
// The node-keyspace compaction policy is not here: a standalone node serves
// it (docs/key-value/engineering.md, "Node-keyspace compaction").
var raftOnlyVerbs = []struct {
	name string
	call func(ctx context.Context, c clusterVerbClient) error
}{
	{"Peers", func(ctx context.Context, c clusterVerbClient) error { _, err := c.Peers(ctx); return err }},
	{"Drain", func(ctx context.Context, c clusterVerbClient) error { return c.Drain(ctx) }},
	{"RequestSnapshot", func(ctx context.Context, c clusterVerbClient) error { return c.RequestSnapshot(ctx, 1) }},
	{"AddMember", func(ctx context.Context, c clusterVerbClient) error {
		return c.AddMember(ctx, 1, 2, "127.0.0.1:9", refusalMemberIdentity)
	}},
	{"AddObserverMember", func(ctx context.Context, c clusterVerbClient) error {
		return c.AddObserverMember(ctx, 1, 2, "127.0.0.1:9", refusalMemberIdentity)
	}},
	{"RemoveMember", func(ctx context.Context, c clusterVerbClient) error { return c.RemoveMember(ctx, 1, 2) }},
	{"PromoteMember", func(ctx context.Context, c clusterVerbClient) error { return c.PromoteMember(ctx, 1, 2) }},
	{"TransferLeadership", func(ctx context.Context, c clusterVerbClient) error { return c.TransferLeadership(ctx, 1, 2) }},
	{"MintJoinToken", func(ctx context.Context, c clusterVerbClient) error {
		_, err := c.MintJoinToken(ctx, &transport.MintJoinTokenRequest{NodeID: "node-2"})
		return err
	}},
	{"RetireJoinIdentity", func(ctx context.Context, c clusterVerbClient) error {
		return c.RetireJoinIdentity(ctx, "node-2", "gone")
	}},
	{"ListPendingJoinRequests", func(ctx context.Context, c clusterVerbClient) error {
		_, err := c.ListPendingJoinRequests(ctx)
		return err
	}},
	{"ApproveJoinRequest", func(ctx context.Context, c clusterVerbClient) error {
		return c.ApproveJoinRequest(ctx, "request-1", "node-2", false)
	}},
	{"RejectJoinRequest", func(ctx context.Context, c clusterVerbClient) error {
		return c.RejectJoinRequest(ctx, "request-1", "no")
	}},
	{"SetSystemNode", func(ctx context.Context, c clusterVerbClient) error { return c.SetSystemNode(ctx, 2, true) }},
	{"WithdrawSystemNode", func(ctx context.Context, c clusterVerbClient) error { return c.SetSystemNode(ctx, 2, false) }},
	{"StartShard", func(ctx context.Context, c clusterVerbClient) error {
		return c.StartShard(ctx, &transport.StartShardRequest{ShardID: 7, ReplicaID: 1, Members: map[uint64]string{1: "127.0.0.1:9"}})
	}},
	{"StopShard", func(ctx context.Context, c clusterVerbClient) error { return c.StopShard(ctx, 1) }},
	{"GetShardState", func(ctx context.Context, c clusterVerbClient) error { _, err := c.GetShardState(ctx, 1); return err }},
	{"GetTopology", func(ctx context.Context, c clusterVerbClient) error { _, err := c.GetTopology(ctx); return err }},
	{"StateHashes", func(ctx context.Context, c clusterVerbClient) error { _, err := c.StateHashes(ctx, nil); return err }},
	{"WithdrawFeature", func(ctx context.Context, c clusterVerbClient) error {
		_, err := c.WithdrawFeature(ctx, "node-compaction")
		return err
	}},
	{"ReplicaStates", func(ctx context.Context, c clusterVerbClient) error { _, err := c.ReplicaStates(ctx, 0); return err }},
	{"GetShardStats", func(ctx context.Context, c clusterVerbClient) error { _, err := c.GetShardStats(ctx, 1); return err }},
	{"CreateRebalancePlan", func(ctx context.Context, c clusterVerbClient) error {
		_, err := c.CreateRebalancePlan(ctx, &transport.RebalancePlanRequest{MaxMoves: 1})
		return err
	}},
	{"ExecuteRebalance", func(ctx context.Context, c clusterVerbClient) error {
		_, err := c.ExecuteRebalance(ctx, &transport.RebalancePlan{Moves: []transport.RebalanceMove{{ShardID: 1, FromNode: "a", ToNode: "b"}}})
		return err
	}},
	{"GetImbalanceReport", func(ctx context.Context, c clusterVerbClient) error { _, err := c.GetImbalanceReport(ctx); return err }},
}

// refusalMemberIdentity is a well-formed Raft member identity.
var refusalMemberIdentity = "spki:" + strings.Repeat("ab", 32)

// TestStandalone_ClusterVerbsRefusedOnEveryTransport pins what
// docs/clustering/api.md promises: on a standalone node every cluster and
// rebalance verb is refused as unimplemented, with the remedy, on every
// transport. The network transports are served without a rebalance service,
// as the daemon composes a standalone node; the embedded one is given the
// real service over the standalone host, as the SDK's node does.
func TestStandalone_ClusterVerbsRefusedOnEveryTransport(t *testing.T) {
	host := backend.NewLocalBackend(engine.NewKVEngine(memory.NewStorage()))
	kvSvc, adminSvc := service.NewKVService(host, 1), service.NewAdminService(host)

	cfg := testConfigFull(t, protocolFlags{rest: true, grpc: true, quic: true, unix: true, mcp: true},
		filepath.Join(t.TempDir(), "qrdb.sock"))
	srv := New(cfg, kvSvc, adminSvc, WithCeremonyCA(testServerCA), WithStandaloneMode())
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	clients := dialTransports(t, srv)
	embedded, err := embeddedtransport.New(kvSvc, adminSvc,
		embeddedtransport.WithRebalanceService(service.NewRebalanceService(host)))
	if err != nil {
		t.Fatalf("embedded transport New: %v", err)
	}
	if err := embedded.Connect(context.Background()); err != nil {
		t.Fatalf("embedded transport Connect: %v", err)
	}
	t.Cleanup(func() { _ = embedded.Close() })
	clients["embedded"] = embedded

	for name, tr := range clients {
		client, ok := tr.(clusterVerbClient)
		if !ok {
			t.Fatalf("%s transport does not serve every cluster verb", name)
		}
		for _, verb := range raftOnlyVerbs {
			t.Run(verb.name+"/"+name, func(t *testing.T) {
				err := verb.call(context.Background(), client)
				if err == nil {
					t.Fatal("answered, want a refusal")
				}
				if !strings.Contains(err.Error(), capabilities.RaftOnlyHint) {
					t.Errorf("refusal %T %q does not name the remedy %q", err, err, capabilities.RaftOnlyHint)
				}
				// The SDK rebuilds this type from HTTP 501, codes.Unimplemented,
				// wire.StatusUnimplemented and the MCP UNIMPLEMENTED code alone;
				// the embedded transport answers it itself.
				var unsupported *transport.CapabilityUnsupportedError
				if !errors.As(err, &unsupported) {
					t.Errorf("refusal = %T %q, want *transport.CapabilityUnsupportedError", err, err)
				}
			})
		}
	}
}

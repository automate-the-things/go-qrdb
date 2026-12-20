// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"errors"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// AdminBinding exposes cluster administration operations to the Wails frontend.
type AdminBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewAdminBinding creates a new AdminBinding backed by the given connection.
func NewAdminBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *AdminBinding {
	return &AdminBinding{logger: log, conn: conn}
}

// Health returns the health status of the connected QRDB node.
func (b *AdminBinding) Health() (*transport.HealthResponse, error) {
	b.logger.Debug("Health called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Health failed", "error", err)
		return nil, err
	}
	resp, err := cl.Admin().Health(context.Background())
	if err != nil {
		b.logger.Error("Health failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Health completed")
	return resp, nil
}

// Status returns detailed status information about the node and its shards.
func (b *AdminBinding) Status() (*transport.StatusResponse, error) {
	b.logger.Debug("Status called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Status failed", "error", err)
		return nil, err
	}
	resp, err := cl.Admin().Status(context.Background())
	if err != nil {
		b.logger.Error("Status failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Status completed")
	return resp, nil
}

// Peers returns the peer membership for all loaded shards.
func (b *AdminBinding) Peers() (*transport.PeersResponse, error) {
	b.logger.Debug("Peers called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Peers failed", "error", err)
		return nil, err
	}
	resp, err := cl.Admin().Peers(context.Background())
	if err != nil {
		b.logger.Error("Peers failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Peers completed")
	return resp, nil
}

// GetTopology returns this node's topology: its id, Raft address and the
// shards it hosts. The desktop Topology view renders it.
func (b *AdminBinding) GetTopology() (*transport.TopologyResponse, error) {
	b.logger.Debug("GetTopology called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("GetTopology failed", "error", err)
		return nil, err
	}
	resp, err := cl.Admin().GetTopology(context.Background())
	if err != nil {
		b.logger.Error("GetTopology failed", "error", err)
		return nil, err
	}
	b.logger.Debug("GetTopology completed")
	return resp, nil
}

// AddMember adds a new replica to the specified shard.
func (b *AdminBinding) AddMember(shardID, replicaID uint64, raftAddr string) error {
	b.logger.Debug("AddMember called", "shardID", shardID, "replicaID", replicaID, "raftAddr", raftAddr)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("AddMember failed", "error", err)
		return err
	}
	// The desktop binding offers no identity field: it adds replicas whose
	// identity the cluster has already committed.
	if err := cl.Admin().AddMember(context.Background(), shardID, replicaID, raftAddr, ""); err != nil {
		b.logger.Error("AddMember failed", "error", err)
		return err
	}
	b.logger.Debug("AddMember completed")
	return nil
}

// RemoveMember removes a replica from the specified shard.
func (b *AdminBinding) RemoveMember(shardID, replicaID uint64) error {
	b.logger.Debug("RemoveMember called", "shardID", shardID, "replicaID", replicaID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("RemoveMember failed", "error", err)
		return err
	}
	if err := cl.Admin().RemoveMember(context.Background(), shardID, replicaID); err != nil {
		b.logger.Error("RemoveMember failed", "error", err)
		return err
	}
	b.logger.Debug("RemoveMember completed")
	return nil
}

// PromoteMember promotes a committed observer of the specified shard to a
// voter. Unlike MintJoinToken, its response carries no secret, so it stays
// wired through the embedded transport like every other ordinary admin verb
// (see docs/embedding.md).
func (b *AdminBinding) PromoteMember(shardID, replicaID uint64) error {
	b.logger.Debug("PromoteMember called", "shardID", shardID, "replicaID", replicaID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("PromoteMember failed", "error", err)
		return err
	}
	if err := cl.Admin().PromoteMember(context.Background(), shardID, replicaID); err != nil {
		b.logger.Error("PromoteMember failed", "error", err)
		return err
	}
	b.logger.Debug("PromoteMember completed")
	return nil
}

// AddObserver adds replicaID to shardID as a non-voting observer at raftAddr
// through the active connection (embedded or remote). identity is the
// observer's certificate identity; "" leaves it unbound. A transport that
// does not implement transport.ObserverMemberAdder yields a
// *transport.CapabilityUnsupportedError.
func (b *AdminBinding) AddObserver(shardID, replicaID uint64, raftAddr, identity string) error {
	b.logger.Debug("AddObserver called", "shardID", shardID, "replicaID", replicaID, "raftAddr", raftAddr)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("AddObserver failed", "error", err)
		return err
	}
	adder, ok := cl.Admin().(transport.ObserverMemberAdder)
	if !ok {
		err := &transport.CapabilityUnsupportedError{Message: "the connected transport cannot add observer members"}
		b.logger.Error("AddObserver failed", "error", err)
		return err
	}
	if err := adder.AddObserverMember(context.Background(), shardID, replicaID, raftAddr, identity); err != nil {
		b.logger.Error("AddObserver failed", "error", err)
		return err
	}
	b.logger.Debug("AddObserver completed")
	return nil
}

// TransferLeadership hands shardID's leadership to replicaID through the
// active connection. A transport that does not implement
// transport.LeaderTransferrer yields a *transport.CapabilityUnsupportedError.
func (b *AdminBinding) TransferLeadership(shardID, replicaID uint64) error {
	b.logger.Debug("TransferLeadership called", "shardID", shardID, "replicaID", replicaID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("TransferLeadership failed", "error", err)
		return err
	}
	transferrer, ok := cl.Admin().(transport.LeaderTransferrer)
	if !ok {
		err := &transport.CapabilityUnsupportedError{Message: "the connected transport cannot transfer shard leadership"}
		b.logger.Error("TransferLeadership failed", "error", err)
		return err
	}
	if err := transferrer.TransferLeadership(context.Background(), shardID, replicaID); err != nil {
		b.logger.Error("TransferLeadership failed", "error", err)
		return err
	}
	b.logger.Debug("TransferLeadership completed")
	return nil
}

// StartShard starts the shard req describes through the active connection.
func (b *AdminBinding) StartShard(req *transport.StartShardRequest) error {
	if req == nil {
		req = &transport.StartShardRequest{}
	}
	b.logger.Debug("StartShard called", "shardID", req.ShardID, "replicaID", req.ReplicaID, "join", req.Join)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("StartShard failed", "error", err)
		return err
	}
	if err := cl.Admin().StartShard(context.Background(), req); err != nil {
		b.logger.Error("StartShard failed", "error", err)
		return err
	}
	b.logger.Debug("StartShard completed")
	return nil
}

// StopShard stops shardID on the connected node through the active
// connection.
func (b *AdminBinding) StopShard(shardID uint64) error {
	b.logger.Debug("StopShard called", "shardID", shardID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("StopShard failed", "error", err)
		return err
	}
	if err := cl.Admin().StopShard(context.Background(), shardID); err != nil {
		b.logger.Error("StopShard failed", "error", err)
		return err
	}
	b.logger.Debug("StopShard completed")
	return nil
}

// StateHashes reads the applied index and state digest of the connected
// node's replicas of shardIDs (every local replica when empty) through the
// active connection. A transport that does not implement
// transport.ReplicaStateHasher yields a *transport.CapabilityUnsupportedError.
func (b *AdminBinding) StateHashes(shardIDs []uint64) (*transport.StateHashesResponse, error) {
	b.logger.Debug("StateHashes called", "shardIDs", shardIDs)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("StateHashes failed", "error", err)
		return nil, err
	}
	hasher, ok := cl.Admin().(transport.ReplicaStateHasher)
	if !ok {
		err := &transport.CapabilityUnsupportedError{Message: "the connected transport cannot read replica state hashes"}
		b.logger.Error("StateHashes failed", "error", err)
		return nil, err
	}
	resp, err := hasher.StateHashes(context.Background(), shardIDs)
	if err != nil {
		b.logger.Error("StateHashes failed", "error", err)
		return nil, err
	}
	b.logger.Debug("StateHashes completed")
	return resp, nil
}

// Metrics returns the connected node's Prometheus metrics in the text
// exposition format, as GET /metrics serves them; the frontend parses it with
// the TypeScript SDK's parsePrometheusText. On an embedded profile it gathers
// the process's own registries (the desktop process owns the embedded
// server); on a remote profile it reads through the connection's transport.
// A transport that does not implement transport.MetricsReader yields a
// *transport.CapabilityUnsupportedError.
func (b *AdminBinding) Metrics() (string, error) {
	b.logger.Debug("Metrics called")
	text, err := b.metricsText()
	if err != nil {
		b.logger.Error("Metrics failed", "error", err)
		return "", err
	}
	b.logger.Debug("Metrics completed")
	return text, nil
}

// metricsText resolves the active connection once: its embedded server when
// it has one, else its client's transport.
func (b *AdminBinding) metricsText() (string, error) {
	var cl *sdk.Client
	if b.conn.manager != nil {
		conn, err := b.conn.manager.activeConnection()
		if err != nil {
			return "", err
		}
		if conn.server != nil {
			return conn.server.metricsText()
		}
		cl = conn.client
	} else {
		loaded, err := b.conn.loadClient()
		if err != nil {
			return "", err
		}
		cl = loaded
	}
	reader, ok := cl.Admin().(transport.MetricsReader)
	if !ok {
		return "", &transport.CapabilityUnsupportedError{Message: "the connected transport cannot read node metrics; connect over REST"}
	}
	return reader.MetricsText(context.Background())
}

// RequestSnapshot triggers an asynchronous snapshot for the specified shard.
func (b *AdminBinding) RequestSnapshot(shardID uint64) error {
	b.logger.Debug("RequestSnapshot called", "shardID", shardID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("RequestSnapshot failed", "error", err)
		return err
	}
	if err := cl.Admin().RequestSnapshot(context.Background(), shardID); err != nil {
		b.logger.Error("RequestSnapshot failed", "error", err)
		return err
	}
	b.logger.Debug("RequestSnapshot completed")
	return nil
}

// Drain transitions the host into drain mode where new proposals are
// rejected while in-flight operations complete.
func (b *AdminBinding) Drain() error {
	b.logger.Debug("Drain called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Drain failed", "error", err)
		return err
	}
	if err := cl.Admin().Drain(context.Background()); err != nil {
		b.logger.Error("Drain failed", "error", err)
		return err
	}
	b.logger.Debug("Drain completed")
	return nil
}

// Capabilities returns the compile-time feature set of the QRDB binary.
func (b *AdminBinding) Capabilities() (*transport.CapabilitiesResponse, error) {
	b.logger.Debug("Capabilities called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Capabilities failed", "error", err)
		return nil, err
	}
	resp, err := cl.Admin().Capabilities(context.Background())
	if err != nil {
		b.logger.Error("Capabilities failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Capabilities completed")
	return resp, nil
}

// NodeCompaction returns the platform's node-keyspace compaction policy, nil
// when none is set.
func (b *AdminBinding) NodeCompaction() (*transport.DatabaseCompactionConfig, error) {
	b.logger.Debug("NodeCompaction called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("NodeCompaction failed", "error", err)
		return nil, err
	}
	policy, err := cl.Admin().NodeCompaction(context.Background())
	if err != nil {
		b.logger.Error("NodeCompaction failed", "error", err)
		return nil, err
	}
	b.logger.Debug("NodeCompaction completed")
	return policy, nil
}

// SetNodeCompaction sets the platform's node-keyspace compaction policy; nil
// turns it off. It returns the policy now in force, nil when off.
func (b *AdminBinding) SetNodeCompaction(policy *transport.DatabaseCompactionConfig) (*transport.DatabaseCompactionConfig, error) {
	b.logger.Debug("SetNodeCompaction called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("SetNodeCompaction failed", "error", err)
		return nil, err
	}
	inForce, err := cl.Admin().SetNodeCompaction(context.Background(), policy)
	if err != nil {
		b.logger.Error("SetNodeCompaction failed", "error", err)
		return nil, err
	}
	b.logger.Debug("SetNodeCompaction completed")
	return inForce, nil
}

// ErrRemoteConnectionRequired refuses a platform-only admin verb (minting a
// cluster join token) on a connection that is not an authenticated external
// one: the embedded server's transport carries no authorization of its own.
var ErrRemoteConnectionRequired = errors.New("join tokens are minted only over an authenticated remote connection")

// loadRemoteClient returns the active client only when it is an
// authenticated external (remote) connection. Without a connection manager
// the binding cannot prove that, so it refuses.
func (c *ConnectionBinding) loadRemoteClient() (*sdk.Client, error) {
	if c.manager == nil {
		return nil, ErrRemoteConnectionRequired
	}
	return c.manager.ActiveRemoteClient()
}

// JoinTokenMintable reports whether the active connection can mint a join
// token: true only for an authenticated external (remote) connection.
func (b *AdminBinding) JoinTokenMintable() bool {
	_, err := b.conn.loadRemoteClient()
	return err == nil
}

// MintJoinToken mints a single-use cluster join token for nodeID over the
// active authenticated remote connection; ttlSeconds 0 takes the server
// default. It is refused on the embedded connection.
func (b *AdminBinding) MintJoinToken(nodeID string, ttlSeconds int64) (*transport.MintJoinTokenResponse, error) {
	b.logger.Debug("MintJoinToken called", "nodeID", nodeID, "ttlSeconds", ttlSeconds)
	cl, err := b.conn.loadRemoteClient()
	if err != nil {
		b.logger.Error("MintJoinToken failed", "error", err)
		return nil, err
	}
	minter, ok := cl.Admin().(transport.ClusterJoinTokenMinter)
	if !ok {
		err := &JoinTokenMintUnsupportedError{}
		b.logger.Error("MintJoinToken failed", "error", err)
		return nil, err
	}
	resp, err := minter.MintJoinToken(context.Background(), &transport.MintJoinTokenRequest{
		NodeID:     nodeID,
		TTLSeconds: ttlSeconds,
	})
	if err != nil {
		b.logger.Error("MintJoinToken failed", "error", err)
		return nil, err
	}
	b.logger.Debug("MintJoinToken completed")
	return resp, nil
}

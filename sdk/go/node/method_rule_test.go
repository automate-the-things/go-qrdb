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

//go:build !integration

package node

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// TestNewStandaloneNode_MethodRuleRefusedWithoutAuthentication: an SDK node
// with authentication disabled refuses a method rule, even a misspelled one,
// instead of starting with the rule silently dropped (#2632).
func TestNewStandaloneNode_MethodRuleRefusedWithoutAuthentication(t *testing.T) {
	const misspelt = "/acme.widgets.v1.WidgetService/GetWidgt"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(misspelt, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	cfg := qrdbconfig.DefaultConfig()
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST = true
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.AdminPort = freeTCPPort(t)

	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *UnauthenticatedMethodRuleError
	require.True(t, errors.As(err, &e), "NewStandaloneNode = %T(%v), want *UnauthenticatedMethodRuleError", err, err)
	require.Equal(t, misspelt, e.Method)
	require.Nil(t, n)
}

// TestNewClusteredNode_MethodRuleRefusalStopsClusterJoin: a clustered node
// whose boot is refused on a method rule after its cluster join listener
// started stops that listener, so its port is free for a corrected retry in
// the same process (#2632).
func TestNewClusteredNode_MethodRuleRefusalStopsClusterJoin(t *testing.T) {
	ca := newOperatorCA(t)
	raftPorts, err := qrdbdharness.ReserveUDPPorts(1)
	require.NoError(t, err)
	joinPort, err := qrdbdharness.ReserveTCPPort()
	require.NoError(t, err)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[0])
	certPEM, keyPEM := ca.nodeIdentity(t, raftAddr)
	provider, err := cakey.NewStaticProvider(ca.key, ca.cert)
	require.NoError(t, err)

	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Raft.ReplicaID = 1
	cfg.Raft.RaftAddress = raftAddr
	cfg.Raft.ListenAddress = raftAddr
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}}
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false, false
	cfg.ClusterJoin.Enabled = true
	cfg.ClusterJoin.ListenHost = "127.0.0.1"
	cfg.ClusterJoin.ListenPort = joinPort

	const misspelt = "/acme.widgets.v1.WidgetService/GetWidgt"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(misspelt, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	n, err := NewClusteredNode(context.Background(), cfg, map[uint64]string{1: raftAddr}, nil,
		WithRaftMTLS(&RaftMTLSConfig{CACert: ca.certPEM, Cert: certPEM, Key: keyPEM}),
		WithClusterCAKeyProvider(provider),
		WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *UnknownMethodError
	require.True(t, errors.As(err, &e), "NewClusteredNode = %T(%v), want *UnknownMethodError", err, err)
	require.Nil(t, n)

	ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(joinPort)))
	require.NoError(t, err, "the refused boot left its cluster join listener on port %d", joinPort)
	_ = ln.Close()
}

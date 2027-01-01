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

package node

import (
	"encoding/pem"
	"testing"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

func tuningTestConfig(t *testing.T) *qrdbconfig.Config {
	t.Helper()
	cfg := &qrdbconfig.Config{}
	cfg.Raft.DataDir = t.TempDir()
	cfg.Raft.ShardID = 1
	cfg.Raft.ReplicaID = 1
	return cfg
}

func singleMember() map[uint64]string {
	return map[uint64]string{1: "127.0.0.1:63901"}
}

func threeMembers() map[uint64]string {
	return map[uint64]string{
		1: "127.0.0.1:63901",
		2: "127.0.0.1:63902",
		3: "127.0.0.1:63903",
	}
}

func TestBuildClusteredRaftConfigs_SingleMemberAppliesTransportlessTunings(t *testing.T) {
	hostCfg, shardCfg, _, err := buildClusteredRaftConfigs(tuningTestConfig(t), singleMember(), nil, nil)
	if err != nil {
		t.Fatalf("buildClusteredRaftConfigs: %v", err)
	}

	if hostCfg.RTTMillisecond != cluster.TransportlessRTTMillisecond {
		t.Errorf("RTTMillisecond = %d, want %d",
			hostCfg.RTTMillisecond, cluster.TransportlessRTTMillisecond)
	}
	if shardCfg.ElectionRTT != cluster.SingleNodeElectionRTT {
		t.Errorf("ElectionRTT = %d, want %d",
			shardCfg.ElectionRTT, cluster.SingleNodeElectionRTT)
	}
}

func TestBuildClusteredRaftConfigs_MultiMemberKeepsQuicraftDefaults(t *testing.T) {
	hostCfg, shardCfg, opts, err := buildClusteredRaftConfigs(tuningTestConfig(t), threeMembers(), nil, nil)
	if err != nil {
		t.Fatalf("buildClusteredRaftConfigs: %v", err)
	}

	if len(opts) != 0 {
		t.Fatalf("host options = %d, want 0 (a clustered host keeps its transport; the WAL options come from database.NewRaftWAL)", len(opts))
	}
	// Zero means "let go-quicraft apply its own default". A clustered host has
	// a real network, and the multi-node lease margin must not be shortened.
	if hostCfg.RTTMillisecond != 0 {
		t.Errorf("RTTMillisecond = %d, want 0 (go-quicraft's default preserved)",
			hostCfg.RTTMillisecond)
	}
	if shardCfg.ElectionRTT != 0 {
		t.Errorf("ElectionRTT = %d, want 0 (go-quicraft's default preserved)",
			shardCfg.ElectionRTT)
	}
}

// TestBuildClusteredRaftConfigs_JoinHasATransport: a node that joins has a
// Raft transport even when its members map names itself alone, so it keeps
// go-quicraft's timing.
func TestBuildClusteredRaftConfigs_JoinHasATransport(t *testing.T) {
	cfg := tuningTestConfig(t)
	cfg.Raft.Join = true
	requireTransport(t, cfg, nil, true)
}

// TestBuildClusteredRaftConfigs_FounderTransport: a founder alone in its
// members map has a transport, and go-quicraft's timing with it, when it holds
// a certificate and signs joins or has a Raft address another host can dial.
func TestBuildClusteredRaftConfigs_FounderTransport(t *testing.T) {
	der, _ := selfSignedIdentity(t)
	mtls := &RaftMTLSConfig{Cert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}

	signs := tuningTestConfig(t)
	signs.ClusterJoin.Enabled = true
	requireTransport(t, signs, mtls, true)
	requireTransport(t, signs, nil, false)

	routable := tuningTestConfig(t)
	routable.Raft.RaftAddress = "192.0.2.10:63001"
	requireTransport(t, routable, mtls, true)
	requireTransport(t, routable, nil, false)

	requireTransport(t, tuningTestConfig(t), mtls, false)
}

// TestBuildClusteredRaftConfigs_FounderSigningJoinsNeedsAFixedPort: a founder
// that signs joins is refused on port 0 as a multi-member node is, also when it
// holds no Raft certificate and so has no transport yet. One that signs none has
// no transport there, so its port is never bound.
func TestBuildClusteredRaftConfigs_FounderSigningJoinsNeedsAFixedPort(t *testing.T) {
	der, _ := selfSignedIdentity(t)
	mtls := &RaftMTLSConfig{Cert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}

	for _, tc := range []struct{ field, raft, listen string }{
		{field: "raft.raft_address", raft: "127.0.0.1:0", listen: "127.0.0.1:63901"},
		{field: "raft.listen_address", raft: "127.0.0.1:63901", listen: "0.0.0.0:0"},
	} {
		cfg := tuningTestConfig(t)
		cfg.Raft.RaftAddress, cfg.Raft.ListenAddress = tc.raft, tc.listen
		requireTransport(t, cfg, mtls, false)

		cfg.ClusterJoin.Enabled = true
		for _, material := range []*RaftMTLSConfig{mtls, nil} {
			_, _, _, err := buildClusteredRaftConfigs(cfg, singleMember(), material, nil)
			var cfgErr *ConfigError
			require.ErrorAs(t, err, &cfgErr)
			require.Equal(t, tc.field, cfgErr.Field)
		}
	}
}

// requireTransport builds the Raft configuration of a node alone in its
// members map and requires that the host options, the mTLS material and both
// timing settings all follow whether it has a transport.
func requireTransport(t *testing.T, cfg *qrdbconfig.Config, mtls *RaftMTLSConfig, want bool) {
	t.Helper()
	hostCfg, shardCfg, opts, err := buildClusteredRaftConfigs(cfg, singleMember(), mtls, nil)
	if err != nil {
		t.Fatalf("buildClusteredRaftConfigs: %v", err)
	}
	wantOpts, wantRTT, wantElection := 1, cluster.TransportlessRTTMillisecond, cluster.SingleNodeElectionRTT
	var wantMTLS *RaftMTLSConfig
	if want {
		// Zero means "let go-quicraft apply its own default".
		wantOpts, wantRTT, wantElection, wantMTLS = 0, 0, 0, mtls
	}
	if len(opts) != wantOpts {
		t.Errorf("host options = %d, want %d (WithoutTransport)", len(opts), wantOpts)
	}
	if hostCfg.RTTMillisecond != wantRTT || shardCfg.ElectionRTT != wantElection {
		t.Errorf("RTTMillisecond, ElectionRTT = %d, %d; want %d, %d",
			hostCfg.RTTMillisecond, shardCfg.ElectionRTT, wantRTT, wantElection)
	}
	if hostCfg.TransportConfig.MTLSConfig != wantMTLS {
		t.Errorf("transport mTLS material set = %v, want %v", hostCfg.TransportConfig.MTLSConfig != nil, wantMTLS != nil)
	}
}

func TestBuildClusteredRaftConfigs_SingleMemberPassesQuicraftValidation(t *testing.T) {
	hostCfg, shardCfg, opts, err := buildClusteredRaftConfigs(tuningTestConfig(t), singleMember(), nil, nil)
	if err != nil {
		t.Fatalf("buildClusteredRaftConfigs: %v", err)
	}

	if len(opts) != 1 {
		t.Fatalf("host options = %d, want 1 (WithoutTransport) for a single-member cluster", len(opts))
	}

	hostCfg.TransportConfig.TransportDisabled = true // models WithoutTransport
	hostCfg.SetDefaults()
	if err := hostCfg.Validate(); err != nil {
		t.Errorf("HostConfig.Validate(): %v", err)
	}

	if !shardCfg.LeaseRead {
		t.Error("LeaseRead = false, want lease_read on by default")
	}
	shardCfg.SetDefaults()
	if err := shardCfg.Validate(); err != nil {
		t.Errorf("Config.Validate(): %v", err)
	}
	var _ quicraftconfig.Config = shardCfg
}

// TestBuildClusteredRaftConfigs_TakesRaftSettings reads the embedded node's
// system shard configuration: every per-shard setting of the raft section is
// in it, lease reads and the quorum check included.
func TestBuildClusteredRaftConfigs_TakesRaftSettings(t *testing.T) {
	for _, on := range []bool{true, false} {
		cfg := tuningTestConfig(t)
		cfg.Raft.SnapshotEntries, cfg.Raft.CompactionOverhead, cfg.Raft.MaxInMemLogSize = 40, 10, 1<<20
		cfg.Raft.LeaseRead, cfg.Raft.CheckQuorum = qrdbconfig.BoolPtr(on), qrdbconfig.BoolPtr(on)

		_, got, _, err := buildClusteredRaftConfigs(cfg, threeMembers(), nil, nil)
		if err != nil {
			t.Fatalf("buildClusteredRaftConfigs: %v", err)
		}
		if got.SnapshotEntries != 40 || got.CompactionOverhead != 10 || got.MaxInMemLogSize != 1<<20 {
			t.Errorf("snapshot, overhead, in-memory log = %d, %d, %d; want 40, 10, %d",
				got.SnapshotEntries, got.CompactionOverhead, got.MaxInMemLogSize, 1<<20)
		}
		if got.LeaseRead != on || got.CheckQuorum == nil || *got.CheckQuorum != on {
			t.Errorf("LeaseRead = %v, CheckQuorum = %v; want both %v", got.LeaseRead, got.CheckQuorum, on)
		}
	}
}

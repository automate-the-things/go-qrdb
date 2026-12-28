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

package main

import (
	"testing"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
)

// singleNodeFlags returns start flags describing a single-node daemon: static
// discovery naming only this node. initializeNode builds such a host with
// quicraft.WithoutTransport(), which is the precondition for both tunings.
func singleNodeFlags() *startFlags {
	return &startFlags{
		dataDir:         "/tmp/data",
		raftAddress:     "127.0.0.1:63001",
		listen:          "127.0.0.1:63001",
		deploymentID:    1,
		shardID:         1,
		replicaID:       1,
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		checkQuorum:     true,
	}
}

// multiNodeFlags returns start flags describing a three-node cluster, which
// keeps a live QUIC transport and must retain go-quicraft's defaults.
func multiNodeFlags() *startFlags {
	f := singleNodeFlags()
	f.peers = []string{
		"1=127.0.0.1:63001",
		"2=127.0.0.1:63002",
		"3=127.0.0.1:63003",
	}
	return f
}

func TestBuildHostConfig_SingleNodeGetsTransportlessRTT(t *testing.T) {
	f := singleNodeFlags()
	if !isSingleNode(f) {
		t.Fatalf("precondition: isSingleNode = false, want true")
	}

	cfg := buildHostConfig(f, nil)

	if cfg.RTTMillisecond != cluster.TransportlessRTTMillisecond {
		t.Errorf("RTTMillisecond = %d, want %d",
			cfg.RTTMillisecond, cluster.TransportlessRTTMillisecond)
	}
}

func TestBuildHostConfig_MultiNodeKeepsQuicraftRTTDefault(t *testing.T) {
	f := multiNodeFlags()
	if isSingleNode(f) {
		t.Fatalf("precondition: isSingleNode = true, want false")
	}

	cfg := buildHostConfig(f, nil)

	// Zero means "let go-quicraft apply its own default", which is the WAN
	// estimate. A clustered host has a real network and must keep it.
	if cfg.RTTMillisecond != 0 {
		t.Errorf("RTTMillisecond = %d, want 0 (go-quicraft's default preserved)",
			cfg.RTTMillisecond)
	}
}

func TestBuildShardConfig_SingleNodeGetsShortElectionRTT(t *testing.T) {
	f := singleNodeFlags()

	cfg := buildShardConfig(f)

	if cfg.ElectionRTT != cluster.SingleNodeElectionRTT {
		t.Errorf("ElectionRTT = %d, want %d",
			cfg.ElectionRTT, cluster.SingleNodeElectionRTT)
	}
}

func TestBuildShardConfig_MultiNodeKeepsQuicraftElectionDefault(t *testing.T) {
	f := multiNodeFlags()

	cfg := buildShardConfig(f)

	// The 2-tick lease margin is a fixed constant, so shortening ElectionRTT
	// on a multi-node shard trades 2.67x of lease validity for 2x of election
	// speed. That must never happen here.
	if cfg.ElectionRTT != 0 {
		t.Errorf("ElectionRTT = %d, want 0 (go-quicraft's default preserved)",
			cfg.ElectionRTT)
	}
}

// TestFounderTransport_DecidesTheRaftTiming: a daemon alone in its peer list
// keeps go-quicraft's timing exactly when it has a Raft transport: it joins,
// or it holds a certificate and signs joins or has a Raft address another host
// can dial.
func TestFounderTransport_DecidesTheRaftTiming(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(f *startFlags)
		want   bool
	}{
		{"loopback, certificate", func(f *startFlags) { f.raftCertificate = true }, false},
		{"signs joins, certificate", func(f *startFlags) { f.raftCertificate, f.clusterJoinEnabled = true, true }, true},
		{"routable, certificate", func(f *startFlags) { f.raftCertificate, f.raftAddress = true, "192.0.2.10:63001" }, true},
		{"signs joins, routable, no certificate", func(f *startFlags) {
			f.clusterJoinEnabled, f.raftAddress = true, "192.0.2.10:63001"
		}, false},
		{"joins", func(f *startFlags) { f.join = true }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := singleNodeFlags()
			tc.change(f)
			if got := hasRaftTransport(f); got != tc.want {
				t.Fatalf("hasRaftTransport = %v, want %v", got, tc.want)
			}
			// Zero means "let go-quicraft apply its own default".
			wantRTT, wantElection := cluster.TransportlessRTTMillisecond, cluster.SingleNodeElectionRTT
			if tc.want {
				wantRTT, wantElection = 0, 0
			}
			if got := buildHostConfig(f, nil).RTTMillisecond; got != wantRTT {
				t.Errorf("RTTMillisecond = %d, want %d", got, wantRTT)
			}
			if got := buildShardConfig(f).ElectionRTT; got != wantElection {
				t.Errorf("ElectionRTT = %d, want %d", got, wantElection)
			}
		})
	}
}

// TestSingleNodeDaemonConfigsValidate runs the pair the daemon would actually
// hand to quicraft through quicraft's own validators, with LeaseRead on as it
// is by default.
func TestSingleNodeDaemonConfigsValidate(t *testing.T) {
	f := singleNodeFlags()
	f.leaseRead = true

	hostCfg := buildHostConfig(f, nil)
	hostCfg.TransportConfig.TransportDisabled = true // models WithoutTransport
	hostCfg.SetDefaults()
	if err := hostCfg.Validate(); err != nil {
		t.Errorf("HostConfig.Validate(): %v", err)
	}

	shardCfg := buildShardConfig(f)
	shardCfg.SetDefaults()
	if err := shardCfg.Validate(); err != nil {
		t.Errorf("Config.Validate(): %v", err)
	}
	if !shardCfg.LeaseRead {
		t.Fatal("LeaseRead = false; this test is vacuous unless lease reads are on")
	}
	var _ quicraftconfig.Config = shardCfg
}

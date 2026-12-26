//go:build qrdb_embedded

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
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
)

func TestBuildEmbeddedRaftConfigs_AppliesTransportlessTunings(t *testing.T) {
	hostCfg, shardCfg := buildEmbeddedRaftConfigs("/tmp/embedded", "127.0.0.1:63901", 7, 3)

	if hostCfg.RTTMillisecond != cluster.TransportlessRTTMillisecond {
		t.Errorf("RTTMillisecond = %d, want %d",
			hostCfg.RTTMillisecond, cluster.TransportlessRTTMillisecond)
	}
	if shardCfg.ElectionRTT != cluster.SingleNodeElectionRTT {
		t.Errorf("ElectionRTT = %d, want %d",
			shardCfg.ElectionRTT, cluster.SingleNodeElectionRTT)
	}
}

func TestBuildEmbeddedRaftConfigs_CarriesIdentityAndPaths(t *testing.T) {
	hostCfg, shardCfg := buildEmbeddedRaftConfigs("/tmp/embedded", "127.0.0.1:63901", 7, 3)

	if want := filepath.Join("/tmp/embedded", "wal"); hostCfg.WALDir != want {
		t.Errorf("WALDir = %q, want %q", hostCfg.WALDir, want)
	}
	if want := filepath.Join("/tmp/embedded", "nodehost"); hostCfg.NodeHostDir != want {
		t.Errorf("NodeHostDir = %q, want %q", hostCfg.NodeHostDir, want)
	}
	if hostCfg.RaftAddress != "127.0.0.1:63901" {
		t.Errorf("RaftAddress = %q, want %q", hostCfg.RaftAddress, "127.0.0.1:63901")
	}
	if hostCfg.ListenAddress != hostCfg.RaftAddress {
		t.Errorf("ListenAddress = %q, want it to mirror RaftAddress %q",
			hostCfg.ListenAddress, hostCfg.RaftAddress)
	}
	if !hostCfg.AllowZeroDeploymentID {
		t.Error("AllowZeroDeploymentID = false, want true for embedded mode")
	}
	if shardCfg.ShardID != 7 {
		t.Errorf("ShardID = %d, want 7", shardCfg.ShardID)
	}
	if shardCfg.ReplicaID != 3 {
		t.Errorf("ReplicaID = %d, want 3", shardCfg.ReplicaID)
	}
}

func TestBuildEmbeddedRaftConfigs_PassQuicraftValidation(t *testing.T) {
	hostCfg, shardCfg := buildEmbeddedRaftConfigs("/tmp/embedded", "127.0.0.1:63901", 7, 3)

	hostCfg.TransportConfig.TransportDisabled = true // models WithoutTransport
	hostCfg.SetDefaults()
	if err := hostCfg.Validate(); err != nil {
		t.Errorf("HostConfig.Validate(): %v", err)
	}

	shardCfg.SetDefaults()
	if err := shardCfg.Validate(); err != nil {
		t.Errorf("Config.Validate(): %v", err)
	}
}

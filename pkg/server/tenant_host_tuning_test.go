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

package server

import (
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

func TestBuildTenantRaftConfigs_AppliesTransportlessTunings(t *testing.T) {
	hostCfg, shardCfg := buildTenantRaftConfigs(t.TempDir(), qrdbconfig.RaftConfig{})

	if hostCfg.RTTMillisecond != cluster.TransportlessRTTMillisecond {
		t.Errorf("RTTMillisecond = %d, want %d",
			hostCfg.RTTMillisecond, cluster.TransportlessRTTMillisecond)
	}
	if shardCfg.ElectionRTT != cluster.SingleNodeElectionRTT {
		t.Errorf("ElectionRTT = %d, want %d",
			shardCfg.ElectionRTT, cluster.SingleNodeElectionRTT)
	}
}

func TestBuildTenantRaftConfigs_RootsStateUnderDatabases(t *testing.T) {
	root := t.TempDir()

	hostCfg, shardCfg := buildTenantRaftConfigs(root, qrdbconfig.RaftConfig{})

	hostRoot := filepath.Join(root, "databases")
	if want := filepath.Join(hostRoot, "wal"); hostCfg.WALDir != want {
		t.Errorf("WALDir = %q, want %q", hostCfg.WALDir, want)
	}
	if want := filepath.Join(hostRoot, "nodehost"); hostCfg.NodeHostDir != want {
		t.Errorf("NodeHostDir = %q, want %q", hostCfg.NodeHostDir, want)
	}
	if shardCfg.ShardID != tenantHostShardID {
		t.Errorf("ShardID = %d, want %d", shardCfg.ShardID, tenantHostShardID)
	}
	if shardCfg.ReplicaID != 1 {
		t.Errorf("ReplicaID = %d, want 1", shardCfg.ReplicaID)
	}
}

func TestBuildTenantRaftConfigs_PassQuicraftValidation(t *testing.T) {
	hostCfg, shardCfg := buildTenantRaftConfigs(t.TempDir(), qrdbconfig.RaftConfig{})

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

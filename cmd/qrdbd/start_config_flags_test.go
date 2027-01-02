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
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestApplyConfigToFlags_JoinAndAdvertiseFields covers the config fields
// that only reach the flags when the file sets them: the SM storage, the
// member identities, the advertise host, the bootstrap join settings and the
// cluster-join listener.
func TestApplyConfigToFlags_JoinAndAdvertiseFields(t *testing.T) {
	cfg := &qrdbconfig.Config{}
	cfg.Raft.SMStorage = "file"
	cfg.Raft.MemberIdentities = "spiffe://a,spiffe://b"
	cfg.Server.AdvertiseHost = "db.example.com"
	cfg.Bootstrap.JoinAddr = "db.example.com:7000"
	cfg.Bootstrap.JoinKey = "join-key"
	cfg.Bootstrap.JoinHTTPURL = "https://db.example.com/join"
	cfg.Bootstrap.JoinTokenFile = "/run/secrets/join-token"
	cfg.Bootstrap.JoinApprovalPollInterval = 3 * time.Second
	cfg.Bootstrap.JoinTokenEnv = "QRDB_JOIN_TOKEN"
	cfg.ClusterJoin.ListenHost = "10.0.0.5"
	cfg.ClusterJoin.ListenPort = 7443

	f := &startFlags{}
	applyConfigToFlags(newStartCmd(), f, cfg)

	checks := []struct {
		name      string
		got, want any
	}{
		{"smStorage", f.smStorage, "file"},
		{"advertiseHost", f.advertiseHost, "db.example.com"},
		{"bootstrapJoinAddr", f.bootstrapJoinAddr, "db.example.com:7000"},
		{"bootstrapJoinKey", f.bootstrapJoinKey, "join-key"},
		{"bootstrapJoinHTTPURL", f.bootstrapJoinHTTPURL, "https://db.example.com/join"},
		{"bootstrapJoinTokenFile", f.bootstrapJoinTokenFile, "/run/secrets/join-token"},
		{"bootstrapJoinApprovalPollInterval", f.bootstrapJoinApprovalPollInterval, 3 * time.Second},
		{"bootstrapJoinTokenEnv", f.bootstrapJoinTokenEnv, "QRDB_JOIN_TOKEN"},
		{"clusterJoinListenHost", f.clusterJoinListenHost, "10.0.0.5"},
		{"clusterJoinListenPort", f.clusterJoinListenPort, 7443},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if !slices.Equal(f.memberIdentities, []string{"spiffe://a", "spiffe://b"}) {
		t.Errorf("memberIdentities = %v, want [spiffe://a spiffe://b]", f.memberIdentities)
	}
}

// TestApplyConfigToFlags_WatchSection pins that the YAML watch section reaches
// the start flags, from which runStart builds every watch hub's options.
func TestApplyConfigToFlags_WatchSection(t *testing.T) {
	cfg := &qrdbconfig.Config{}
	cfg.Watch.BufferSize = 64
	cfg.Watch.MaxWatchers = 3

	f := &startFlags{}
	applyConfigToFlags(newStartCmd(), f, cfg)

	if f.watchConfig.BufferSize != 64 || f.watchConfig.MaxWatchers != 3 {
		t.Fatalf("watchConfig = %+v, want BufferSize 64, MaxWatchers 3", f.watchConfig)
	}
}

// TestApplyConfigToFlags_NoWatchSectionIsUncapped pins the zero value: with no
// watch section the hubs keep the package default buffer and no cap.
func TestApplyConfigToFlags_NoWatchSectionIsUncapped(t *testing.T) {
	f := &startFlags{}
	applyConfigToFlags(newStartCmd(), f, &qrdbconfig.Config{})

	if f.watchConfig != (qrdbconfig.WatchConfig{}) {
		t.Fatalf("watchConfig = %+v, want the zero value", f.watchConfig)
	}
}

// TestApplyConfigToFlags_ExplicitFlagsWin proves a flag the operator set
// is not overwritten by the same setting in the config file.
func TestApplyConfigToFlags_ExplicitFlagsWin(t *testing.T) {
	cmd := newStartCmd()
	for name, value := range map[string]string{
		"sm-storage":               "memory",
		"advertise-host":           "flag.example.com",
		"bootstrap-join-addr":      "flag.example.com:7000",
		"cluster-join-listen-port": "9443",
	} {
		if err := cmd.Flags().Set(name, value); err != nil {
			t.Fatalf("Set(%q): %v", name, err)
		}
	}
	cfg := &qrdbconfig.Config{}
	cfg.Raft.SMStorage = "file"
	cfg.Server.AdvertiseHost = "db.example.com"
	cfg.Bootstrap.JoinAddr = "db.example.com:7000"
	cfg.ClusterJoin.ListenPort = 7443

	f := &startFlags{smStorage: "memory", advertiseHost: "flag.example.com", bootstrapJoinAddr: "flag.example.com:7000", clusterJoinListenPort: 9443}
	applyConfigToFlags(cmd, f, cfg)

	if f.smStorage != "memory" || f.advertiseHost != "flag.example.com" ||
		f.bootstrapJoinAddr != "flag.example.com:7000" || f.clusterJoinListenPort != 9443 {
		t.Fatalf("config overwrote explicit flags: %+v", f)
	}
}

// TestResolveAutoConfig_PortProbeFailure covers each auto-selected listener
// port whose probe fails. The host is from TEST-NET-1 (RFC 5737), which no
// interface holds, so every bind is refused locally without any traffic.
// Each case marks the earlier ports as explicit so the probe under test is
// the first one to run.
func TestResolveAutoConfig_PortProbeFailure(t *testing.T) {
	const unboundHost = "192.0.2.1"
	tests := []struct {
		name     string
		explicit []string
		quic     bool
	}{
		{name: "admin port", explicit: []string{"listen"}},
		{name: "grpc port", explicit: []string{"listen", "admin-port"}},
		{name: "quic port", explicit: []string{"listen", "admin-port", "grpc-port"}, quic: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := newStartCmd()
			for _, name := range tt.explicit {
				value := "1"
				if name == "listen" {
					value = "0.0.0.0:1"
				}
				if err := cmd.Flags().Set(name, value); err != nil {
					t.Fatalf("Set(%q): %v", name, err)
				}
			}
			f := &startFlags{
				discoveryMethod: "multicast",
				host:            unboundHost,
				enableQUIC:      tt.quic,
				dataDir:         t.TempDir(),
			}
			err := resolveAutoConfig(cmd, f)
			var portErr *netport.NoFreePortError
			if !errors.As(err, &portErr) {
				t.Fatalf("resolveAutoConfig() error = %v (%T), want *netport.NoFreePortError", err, err)
			}
			if portErr.Host != unboundHost {
				t.Fatalf("NoFreePortError.Host = %q, want %q", portErr.Host, unboundHost)
			}
		})
	}
}

// TestRun_ExitCodes drives the daemon's root command through run() for a
// command that succeeds and for one cobra rejects.
func TestRun_ExitCodes(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want int
	}{
		{name: "version", args: []string{"qrdbd", "version"}, want: 0},
		{name: "unknown command", args: []string{"qrdbd", "no-such-command"}, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			saved := os.Args
			t.Cleanup(func() { os.Args = saved })
			os.Args = tt.args
			if got := run(); got != tt.want {
				t.Fatalf("run() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestResolveAutoConfig_QUICAutoSelectsPort(t *testing.T) {
	cmd := newStartCmd()
	f := &startFlags{
		discoveryMethod: "multicast",
		enableQUIC:      true,
		quicPort:        63004, // default
		host:            testBindHost,
	}

	err := resolveAutoConfig(cmd, f)
	require.NoError(t, err)

	// QUIC port should have been auto-selected (not the default 63004,
	// though it may coincidentally be 63004 if that port is free).
	assert.NotEqual(t, 0, f.quicPort)
	// Verify other auto-config fields were set.
	assert.NotEqual(t, uint64(1), f.replicaID)
	assert.Contains(t, f.dataDir, "/data/")
}

func TestResolveAutoConfig_QUICDisabledSkipsAutoPort(t *testing.T) {
	cmd := newStartCmd()
	f := &startFlags{
		discoveryMethod: "multicast",
		enableQUIC:      false,
		quicPort:        63004,
		host:            testBindHost,
	}

	err := resolveAutoConfig(cmd, f)
	require.NoError(t, err)

	// QUIC port should remain at the default when QUIC is disabled.
	assert.Equal(t, 63004, f.quicPort)
}

func TestResolveAutoConfig_ExplicitQUICPortPreserved(t *testing.T) {
	cmd := newStartCmd()
	require.NoError(t, cmd.Flags().Set("quic-port", "55555"))
	f := &startFlags{
		discoveryMethod: "dns",
		enableQUIC:      true,
		quicPort:        55555,
		dnsDomain:       "example.com",
	}

	err := resolveAutoConfig(cmd, f)
	require.NoError(t, err)
	assert.Equal(t, 55555, f.quicPort)
}

// The YAML file named by --config is applied, and an explicit CLI flag
// overrides it.
//
// The assertion is on the RESOLVED FLAGS, not on which error a failed startup
// happened to reach first. The earlier form set --sm to an unknown value, ran
// the whole command, and required the resulting error to be *UnknownSMError,
// reasoning that this proved the config had been read "without actually
// starting a node". It started one: --sm is not validated until
// resolveCreateFunc, deep inside runStart, so the command first resolved TLS,
// created the data directory and bound the bootstrap Noise port -- all of
// which can fail on their own. Under three concurrent copies of this package
// it failed two runs in three, on
//
//	*clusterenroll.ServerError: bootstrap server (noise) failed to start:
//	listen tcp 0.0.0.0:63006: bind: address already in use
//
// because 63006 is a fixed default port that every concurrent copy wants. The
// test then read as a config-loading bug (go-qrdb#84). Resolving the flags and
// reading them binds nothing and cannot lose a race; the unknown-SM error is
// asserted directly, and deterministically, by
// TestResolveCreateFunc_UnknownType_NoBackend_IncludesType.
func TestNewStartCmd_ValidConfigFileApplied(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.yaml")
	yaml := `
server:
  host: "0.0.0.0"
  admin_port: 9100
  grpc_port: 9200
  quic_port: 9300
raft:
  raft_address: "10.0.0.99:63001"
  data_dir: "` + filepath.Join(dir, "data") + `"
  deployment_id: 5
  shard_id: 3
  replica_id: 7
  sm_type: "memory"
  peers: "1=10.0.0.1:63001,2=10.0.0.2:63001"
protocols:
  rest: true
  grpc: false
  quic: true
discovery:
  method: "static"
logging:
  format: "json"
  level: "debug"
tls:
  enabled: false
`
	require.NoError(t, os.WriteFile(cfgFile, []byte(yaml), 0o600))

	cmd, f := newStartCmdWithFlags()
	require.NoError(t, cmd.ParseFlags([]string{"--config", cfgFile, "--sm", "nonexistent"}))
	require.NoError(t, resolveStartFlags(cmd, f))

	// Every section of the file reached the flags it feeds.
	assert.Equal(t, filepath.Join(dir, "data"), f.dataDir)
	assert.Equal(t, "10.0.0.99:63001", f.raftAddress)
	// listen has no dedicated YAML key here, so it follows raft_address --
	// the Raft transport bind, never the admin port.
	assert.Equal(t, "10.0.0.99:63001", f.listen)
	assert.Equal(t, uint64(5), f.deploymentID)
	assert.Equal(t, uint64(3), f.shardID)
	assert.Equal(t, uint64(7), f.replicaID)
	assert.Equal(t, []string{"1=10.0.0.1:63001", "2=10.0.0.2:63001"}, f.peers)
	assert.Equal(t, "static", f.discoveryMethod)
	assert.Equal(t, 9100, f.adminPort)
	assert.Equal(t, 9200, f.grpcPort)
	assert.Equal(t, 9300, f.quicPort)
	assert.True(t, f.enableREST)
	assert.False(t, f.enableGRPC)
	assert.True(t, f.enableQUIC)
	assert.Equal(t, "json", f.logFormat)
	assert.Equal(t, "debug", f.logLevel)

	// The flag the operator set wins over the file's sm_type: "memory".
	assert.Equal(t, "nonexistent", f.smType)
}

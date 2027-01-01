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

//go:build !integration

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// configFile writes yaml to a file of its own and returns its path.
func configFile(t *testing.T, yaml string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "qrdbd.yaml")
	require.NoError(t, os.WriteFile(path, []byte(yaml), 0o600))
	return path
}

// wholeConfigYAML sets a key of every section that reaches the node through
// the loaded configuration alone.
const wholeConfigYAML = `
server:
  host: 10.0.0.5
  advertise_host: db.example.com
  admin_port: 9443
  grpc_port: 9444
  grpc_web:
    enabled: true
    allowed_origins: [https://app.example.com]
protocols:
  rest: false
raft:
  raft_address: 10.0.0.5:63001
  listen_address: 0.0.0.0:63001
  data_dir: /var/data/qrdb
  deployment_id: 42
  sm_type: disk
  sm_storage: file
  shard_id: 7
  replica_id: 3
  peers: 1=10.0.0.1:63001,2=10.0.0.2:63001
  member_identities: 1=spiffe://a/node/1,2=spiffe://a/node/2
  max_in_mem_log_size: 4096
  snapshot_entries: 10000
  lease_read: false
replica_forwarding:
  enabled: false
  timeout: 4s
logging:
  format: json
  level: debug
discovery:
  method: dns
  dns_domain: example.com
  min_peers: 5
tls:
  client_auth: request
auth:
  cluster_trust_domain: test.example.cluster
  mtls_binding_policy: required
  revocation_cache_ttl: 5s
  peer_admin_urls:
    - raft_addr: 10.0.0.1:7946
      admin_url: https://10.0.0.1:8443
bootstrap:
  noise_port: 63007
  join_approval_poll_interval: 3s
seal:
  enabled: true
  strategy: shamir
  shamir_threshold: 3
  shamir_total: 5
watch:
  buffer_size: 64
  max_watchers: 3
cors:
  allowed_origins: [https://app.example.com]
  max_age: 600
storage:
  allow_degraded_volume_boot: true
sql:
  query_timeout: 7s
`

// TestStartFlags_CarryTheWholeFile proves the node runs on the configuration
// the loader built, every key of it, and serves with the same one.
func TestStartFlags_CarryTheWholeFile(t *testing.T) {
	path := configFile(t, wholeConfigYAML)
	want, err := qrdbconfig.Load(path)
	require.NoError(t, err)

	f := resolveWithArgs(t, "--config", path)
	got := f.Config
	assert.Equal(t, capabilities.ModeRaft, got.Mode)
	want.Mode = got.Mode
	assert.Equal(t, *want, got)
	assert.Equal(t, []string{"1=10.0.0.1:63001", "2=10.0.0.2:63001"}, f.peers())
	assert.Equal(t, []string{"1=spiffe://a/node/1", "2=spiffe://a/node/2"}, f.memberIdentities())

	served, err := buildServerConfig(f)
	require.NoError(t, err)
	assert.True(t, served.TLS.Enabled)
	want.TLS.Enabled = true
	assert.Equal(t, want, served)
}

// TestStartFlags_Precedence proves, for the settings an operator most often
// overrides, that a flag beats the environment, which beats the file.
func TestStartFlags_Precedence(t *testing.T) {
	for _, tc := range []struct {
		key             string
		file, env, flag string
		read            func(f *startFlags) string
	}{
		{"mode", "raft", "standalone", "raft", func(f *startFlags) string { return f.Mode }},
		{"server.host", "10.0.0.1", "10.0.0.2", "10.0.0.3", func(f *startFlags) string { return f.Server.Host }},
		{"server.advertise_host", "a", "b", "c", func(f *startFlags) string { return f.Server.AdvertiseHost }},
		{"raft.listen_address", "10.0.0.1:1", "10.0.0.1:2", "10.0.0.1:3", func(f *startFlags) string { return f.Raft.ListenAddress }},
		{"raft.raft_address", "10.0.0.1:1", "10.0.0.1:2", "10.0.0.1:3", func(f *startFlags) string { return f.Raft.RaftAddress }},
		{"raft.data_dir", "/a", "/b", "/c", func(f *startFlags) string { return f.Raft.DataDir }},
		{"raft.peers", "1=a:1", "1=b:1", "1=c:1", func(f *startFlags) string { return strings.Join(f.peers(), ",") }},
		{"raft.sm_type", "memory", "mvcc", "disk", func(f *startFlags) string { return f.Raft.SMType }},
		{"logging.level", "debug", "error", "warn", func(f *startFlags) string { return f.Logging.Level }},
		{"auth.cluster_trust_domain", "file.cluster", "env.cluster", "flag.cluster", func(f *startFlags) string { return f.Auth.ClusterTrustDomain }},
		{"tls.ca_file", "/a", "/b", "/c", func(f *startFlags) string { return f.TLS.CAFile }},
		{"bootstrap.noise_addr", "a:1", "b:1", "c:1", func(f *startFlags) string { return f.Bootstrap.NoiseAddr }},
		{"replica_forwarding.timeout", "1s", "2s", "3s", func(f *startFlags) string { return f.ReplicaForwarding.Timeout }},
	} {
		t.Run(tc.key, func(t *testing.T) {
			section, name, nested := strings.Cut(tc.key, ".")
			yaml := section + ": " + tc.file + "\n"
			if nested {
				yaml = section + ":\n  " + name + ": " + tc.file + "\n"
			}
			file := []string{"--config", configFile(t, yaml)}
			flag := "--" + strings.NewReplacer(".", "-", "_", "-").Replace(tc.key) + "=" + tc.flag

			assert.Equal(t, tc.file, tc.read(resolveWithArgs(t, file...)), "file")
			assert.Equal(t, tc.flag, tc.read(resolveWithArgs(t, append(file, flag)...)), "flag over file")
			t.Setenv("QRDB_"+strings.ToUpper(strings.ReplaceAll(tc.key, ".", "_")), tc.env)
			assert.Equal(t, tc.env, tc.read(resolveWithArgs(t)), "environment with no file")
			assert.Equal(t, tc.env, tc.read(resolveWithArgs(t, file...)), "environment over file")
			assert.Equal(t, tc.flag, tc.read(resolveWithArgs(t, append(file, flag)...)), "flag over environment")
		})
	}
}

// TestStartFlags_BooleanFlagTurnsOff proves a boolean flag counts when it is
// set to false.
func TestStartFlags_BooleanFlagTurnsOff(t *testing.T) {
	path := configFile(t, "storage:\n  allow_degraded_volume_boot: true\nreplica_forwarding:\n  enabled: true\n")
	f := resolveWithArgs(t, "--config", path)
	assert.True(t, f.Storage.AllowDegradedVolumeBoot)
	assert.True(t, f.ReplicaForwarding.On())

	f = resolveWithArgs(t, "--config", path, "--storage-allow-degraded-volume-boot=false", "--replica-forwarding-enabled=false")
	assert.False(t, f.Storage.AllowDegradedVolumeBoot)
	assert.False(t, f.ReplicaForwarding.On())
}

// TestStartFlags_RaftDefaults proves where Raft binds and which peers it lists
// when nothing names them: a start with no file binds every interface and
// lists none, a start with a file binds the Raft address.
func TestStartFlags_RaftDefaults(t *testing.T) {
	f := resolveWithArgs(t, "--raft-raft-address", "10.0.0.5:7000")
	assert.Equal(t, "0.0.0.0:63001", f.Raft.ListenAddress)
	assert.Empty(t, f.peers())

	path := configFile(t, "raft:\n  raft_address: 10.0.0.5:7000\n")
	f = resolveWithArgs(t, "--config", path)
	assert.Equal(t, "10.0.0.5:7000", f.Raft.ListenAddress)
	assert.Equal(t, []string{qrdbconfig.DefaultConfig().Raft.Peers}, f.peers())

	t.Setenv("QRDB_RAFT_LISTEN_ADDRESS", "10.0.0.5:7001")
	t.Setenv("QRDB_RAFT_PEERS", "1=10.0.0.5:7000")
	f = resolveWithArgs(t)
	assert.Equal(t, "10.0.0.5:7001", f.Raft.ListenAddress)
	assert.Equal(t, []string{"1=10.0.0.5:7000"}, f.peers())
}

// TestStartFlags_SealWithAuthOff proves which starts without authentication
// run a seal barrier: those that configure the seal.
func TestStartFlags_SealWithAuthOff(t *testing.T) {
	const off = "--auth-enabled=false"
	assert.Equal(t, qrdbconfig.SealConfig{}, resolveWithArgs(t, off).Seal, "no seal setting")
	assert.Equal(t, qrdbconfig.DefaultConfig().Seal, resolveWithArgs(t).Seal, "auth on")
	assert.True(t, resolveWithArgs(t, off, "--seal-enabled").Seal.Enabled, "seal flag")
	path := configFile(t, "raft:\n  data_dir: /a\n")
	assert.Equal(t, qrdbconfig.DefaultConfig().Seal, resolveWithArgs(t, off, "--config", path).Seal, "file")
	t.Setenv("QRDB_SEAL_STRATEGY", "none")
	assert.Equal(t, "none", resolveWithArgs(t, off).Seal.Strategy, "seal variable")
}

// TestStartFlags_JoinListenerNeedsASeal proves a start that drops the seal
// barrier still refuses the join listener.
func TestStartFlags_JoinListenerNeedsASeal(t *testing.T) {
	cmd, f := newStartCmdWithFlags()
	require.NoError(t, cmd.ParseFlags([]string{"--auth-enabled=false", "--cluster-join-enabled"}))
	err := resolveStartFlags(cmd, f)
	var invalid *qrdbconfig.InvalidConfigError
	var failed *qrdbconfig.ValidationError
	require.True(t, assert.ErrorAs(t, err, &invalid) || assert.ErrorAs(t, err, &failed))
	assert.ErrorContains(t, err, "cluster_join")
}

// TestStartFlags_OnlyTheKeysNamesExist proves a flag is named from its key and
// has no second name.
func TestStartFlags_OnlyTheKeysNamesExist(t *testing.T) {
	for _, args := range [][]string{
		{"--listen", "0.0.0.0:1"}, {"--peers", "1=a:1"}, {"--data-dir", "/a"}, {"--host", "a"}, {"--enable-rest"},
	} {
		cmd, _ := newStartCmdWithFlags()
		assert.ErrorContains(t, cmd.ParseFlags(args), "unknown flag", args[0])
	}
	cmd, _ := newStartCmdWithFlags()
	listen := cmd.Flags().Lookup("raft-listen-address")
	require.NotNil(t, listen)
	assert.Equal(t, qrdbconfig.DefaultConfig().Raft.ListenAddress, listen.DefValue)
}

// TestStartCmd_TwoHelpForms proves --help shows the settings of this node
// alone and --help-all the cluster settings too.
func TestStartCmd_TwoHelpForms(t *testing.T) {
	help := func(arg string) string {
		cmd := newStartCmd()
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetArgs([]string{arg})
		require.NoError(t, cmd.Execute())
		return out.String()
	}
	node, all := help("--help"), help("--help-all")
	for _, flag := range []string{"--raft-listen-address", "--server-host", "--config", "--help-all"} {
		assert.Contains(t, node, flag)
		assert.Contains(t, all, flag)
	}
	cluster := 0
	newStartCmd().Flags().VisitAll(func(flag *pflag.Flag) {
		if !flag.Hidden {
			return
		}
		cluster++
		assert.NotContains(t, node, "--"+flag.Name+" ")
		assert.Contains(t, all, "--"+flag.Name)
	})
	assert.NotZero(t, cluster)
}

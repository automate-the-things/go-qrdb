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
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/discovery"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// declaredDefault returns the default tag of the config key named by key.
func declaredDefault(t *testing.T, key string) string {
	t.Helper()
	typ := reflect.TypeFor[qrdbconfig.Config]()
	var def string
	for name := range strings.SplitSeq(key, ".") {
		found := false
		for f := range typ.Fields() {
			if tag, _, _ := strings.Cut(f.Tag.Get("yaml"), ","); tag == name {
				typ, def, found = f.Type, f.Tag.Get("default"), true
				break
			}
		}
		if !found {
			t.Fatalf("no config key %s", key)
		}
	}
	if def == "" {
		t.Fatalf("%s declares no default", key)
	}
	return def
}

// TestConfigDefaults_MatchTheNode holds the declared default of each key the
// config package leaves zero to the value the node uses when it is unset.
func TestConfigDefaults_MatchTheNode(t *testing.T) {
	t.Parallel()
	f := resolveWithArgs(t)
	shard := buildShardConfig(f)
	caps := (&qrdbconfig.Config{}).EffectiveCapabilities()
	auditPolicy, err := audit.ParseFailurePolicy("")
	if err != nil {
		t.Fatal(err)
	}
	bindingPolicy, err := auth.ParseMTLSBindingPolicy("")
	if err != nil {
		t.Fatal(err)
	}
	binding, err := database.ResolveBinding(
		&database.DatabaseConfig{Name: "db", Backend: database.BackendRaft},
		database.BindingTenant{ID: "t"},
		database.BindingNode{DataDir: t.TempDir(), RaftMode: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	resolved := new(database.Manager).ResolveDefaults(database.DatabaseConfig{Name: "db", Backend: database.BackendRaft})

	for key, used := range map[string]string{
		"mode":              f.Mode,
		"raft.lease_read":   strconv.FormatBool(shard.LeaseRead),
		"raft.check_quorum": strconv.FormatBool(*shard.CheckQuorum),
		"mvcc.enabled":      strconv.FormatBool(caps.MVCC),
		"watch.enabled":     strconv.FormatBool(caps.Watch),
		"lease.enabled":     strconv.FormatBool(caps.Lease),

		"discovery.dns_service":     f.Discovery.DNSService,
		"discovery.dns_proto":       f.Discovery.DNSProto,
		"discovery.multicast_group": discovery.DefaultMulticastGroup,

		"auth.cluster_trust_domain": f.Auth.ClusterTrustDomain,
		"auth.audit_failure_policy": auditPolicy.String(),
		"auth.mtls_binding_policy":  bindingPolicy.String(),

		"cluster_join.listen_port": strconv.Itoa(f.ClusterJoin.ListenPort),

		"database_defaults.replicas":           strconv.Itoa(binding.Raft.Replicas),
		"database_defaults.raft.cluster_mode":  string(resolved.Raft.ClusterMode),
		"database_defaults.raft.state_storage": string(resolved.Raft.StateStorage),
	} {
		if got := declaredDefault(t, key); got != used {
			t.Errorf("%s declares %q, the node uses %q", key, got, used)
		}
	}

	poll, err := time.ParseDuration(declaredDefault(t, "bootstrap.join_approval_poll_interval"))
	if err != nil {
		t.Fatal(err)
	}
	if poll != clusterenroll.DefaultJoinApprovalPollInterval {
		t.Errorf("bootstrap.join_approval_poll_interval declares %s, the node uses %s", poll, clusterenroll.DefaultJoinApprovalPollInterval)
	}
}

// TestConfigDefaults_MinPeers: a bootstrap given no discovery.min_peers waits
// for as many peers as the key declares.
func TestConfigDefaults_MinPeers(t *testing.T) {
	t.Parallel()
	declared, err := strconv.Atoi(declaredDefault(t, "discovery.min_peers"))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cluster.NewBootstrapper(cluster.Config{}, nil),
		cluster.NewBootstrapper(cluster.Config{MinPeers: declared}, nil)) {
		t.Errorf("discovery.min_peers declares %d, the bootstrap uses another number", declared)
	}
}

// TestConfigDefaults_SMStorage: the declared raft.sm_storage is the storage an
// unset key selects, the only one a state machine with its own store accepts.
func TestConfigDefaults_SMStorage(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"", declaredDefault(t, "raft.sm_storage")} {
		if _, err := resolveCreateFunc("pebble", "", statemachine.StorageConfig{Root: t.TempDir(), Kind: kind}); err != nil {
			t.Errorf("raft.sm_storage %q: %v", kind, err)
		}
	}
}

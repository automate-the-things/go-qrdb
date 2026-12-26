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

//go:build integration

// run_modes_capability_gates_cli_test.go starts qrdbd with mvcc.enabled,
// watch.enabled and lease.enabled set to false in its configuration file and
// drives the client binary against it: the capability report and the refusals
// agree on every transport, standalone and raft
// (docs/run-modes/engineering.md, Capability gates).
package integration_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// gatedKeysYAML turns off each service a config key can turn off.
const gatedKeysYAML = "mvcc:\n  enabled: false\nwatch:\n  enabled: false\nlease:\n  enabled: false\n"

// TestCapabilityGates_CLI_PerProtocol: with the three keys false a daemon
// reports mvcc, watch, lease and lock off, refuses a call to each naming the
// key, and serves the key-value calls, on each transport.
func TestCapabilityGates_CLI_PerProtocol(t *testing.T) {
	t.Parallel()
	for _, mode := range []struct {
		name  string
		start func(t *testing.T) *multiProtoNode
	}{
		{"standalone", func(t *testing.T) *multiProtoNode {
			return startStandaloneModeNodeWithConfig(t, "pebble", gatedKeysYAML)
		}},
		{"raft", func(t *testing.T) *multiProtoNode {
			return startMultiProtocolNodeWithConfig(t, "mvcc", gatedKeysYAML)
		}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			node := mode.start(t)
			for _, proto := range multiProtocols {
				t.Run(proto.name, func(t *testing.T) { assertGatedDaemon(t, node, proto) })
			}
		})
	}
}

// assertGatedDaemon checks the report, and one call per service, over proto.
func assertGatedDaemon(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	out, err := runCLIProto(t, node, proto, "--output", "json", "admin", "capabilities")
	if err != nil {
		t.Fatalf("admin capabilities: %v\n%s", err, out)
	}
	start := strings.Index(out, "{")
	if start < 0 {
		t.Fatalf("admin capabilities output carries no JSON: %s", out)
	}
	var caps struct {
		KV          bool `json:"kv"`
		Transaction bool `json:"transaction"`
		MVCC        bool `json:"mvcc"`
		Watch       bool `json:"watch"`
		Lease       bool `json:"lease"`
		Lock        bool `json:"lock"`
	}
	if err := json.Unmarshal([]byte(out[start:]), &caps); err != nil {
		t.Fatalf("decode capabilities %q: %v", out, err)
	}
	if !caps.KV || !caps.Transaction {
		t.Errorf("kv %v, transaction %v: want both reported on", caps.KV, caps.Transaction)
	}
	if caps.MVCC || caps.Watch || caps.Lease || caps.Lock {
		t.Errorf("mvcc %v, watch %v, lease %v, lock %v: want all reported off", caps.MVCC, caps.Watch, caps.Lease, caps.Lock)
	}

	key := "gated-" + proto.name
	if out, err := runCLIProto(t, node, proto, "kv", "put", key, "v1"); err != nil {
		t.Errorf("kv put must stay served: %v\n%s", err, out)
	}
	for _, call := range []struct {
		keys []string
		args []string
	}{
		{[]string{"mvcc.enabled"}, []string{"kv", "revision"}},
		{[]string{"watch.enabled"}, []string{"watch", key}},
		{[]string{"lease.enabled"}, []string{"lease", "grant", "--ttl", "30"}},
		{[]string{"lease.enabled", "watch.enabled"}, []string{"lock", "trylock", key, "--ttl", "30", "--holder", "h"}},
	} {
		out, err := runCLIProto(t, node, proto, call.args...)
		// The client command prints a watch the server ended as "watch
		// canceled: <reason>" and exits 0, so there the printed reason counts.
		refused := err != nil || (call.args[0] == "watch" && strings.Contains(out, "watch canceled: "))
		if !refused {
			t.Errorf("%v succeeded, want a refusal naming %v\n%s", call.args, call.keys, out)
			continue
		}
		for _, name := range call.keys {
			if !strings.Contains(out, name) {
				t.Errorf("the refusal of %v does not name %s: %v\n%s", call.args, name, err, out)
			}
		}
	}
}

// TestCapabilityGates_EtcdWithoutMVCCRefusedAtLoad: a daemon configured with
// mvcc.enabled false and an etcd listener does not start, and says which two
// keys disagree.
func TestCapabilityGates_EtcdWithoutMVCCRefusedAtLoad(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "qrdbd.yaml")
	yaml := "mvcc:\n  enabled: false\ndatabases:\n  - name: \"default\"\n    backend: \"raft\"\n" +
		"    etcd:\n      enabled: true\n      listen_addr: \"127.0.0.1:0\"\n"
	if err := os.WriteFile(cfgPath, []byte(yaml), 0o600); err != nil {
		t.Fatalf("write the configuration: %v", err)
	}
	out, err := exec.CommandContext(t.Context(), buildBinary(t), "start", "--config", cfgPath, "--data-dir", filepath.Join(dir, "data")).CombinedOutput()
	if err == nil {
		t.Fatalf("qrdbd started with mvcc.enabled false and an etcd listener\n%s", out)
	}
	for _, name := range []string{"mvcc.enabled", "etcd.enabled"} {
		if !strings.Contains(string(out), name) {
			t.Errorf("the refusal does not name %s:\n%s", name, out)
		}
	}
}

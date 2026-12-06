// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

package integration_test

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestCLI_RaftTenant_DatabaseCreate_HonorsRequestedBackend drives `qrdb
// database create` as a raft-isolated tenant through the CLI and pins that
// the tenant's isolation and the requested backend compose
// (docs/databases/architecture.md, "Tenant isolation × backend composition"):
// no --backend gets the raft default, memory and pebble are created as
// requested -- pebble under the tenant's data root and encrypted by the
// tenant's barrier -- and file and objstore are refused, never converted to
// raft.
func TestCLI_RaftTenant_DatabaseCreate_HonorsRequestedBackend(t *testing.T) {
	bin := buildBinary(t)
	cli := buildCLIBinary(t)

	adminPort, poolDir, ca, sysConnArgs := startDataRootTenantNode(t, bin, cli, "[tenant-raft-backend] ")

	tenantID := fmt.Sprintf("raft-backend-%d", time.Now().UnixNano())
	tenantRoot := filepath.Join(poolDir, tenantID)
	adminArgs := adminCSRArgsForDataRootTenant(t, cli, sysConnArgs, tenantID+"-admin")
	adminKeyPath := filepath.Join(filepath.Dir(adminArgs[3]), "key.pem")
	adminCertDir := t.TempDir()

	out, err := runQRDB(t, cli, sysConnArgs, append([]string{"--output", "json", "tenant", "create",
		"--id", tenantID,
		"--name", "Raft Backend Tenant",
		"--isolation-type", "raft",
		"--barrier-auto-unseal",
		"--out", adminCertDir,
	}, adminArgs...)...)
	if err != nil {
		t.Fatalf("tenant create: %v\noutput: %s", err, out)
	}
	tenantConnArgs := provisionTenantCLIIdentity(t, ca, adminPort, filepath.Join(adminCertDir, "admin-cert.pem"), adminKeyPath, tenantID)

	type dbInfo struct {
		Backend string           `json:"backend"`
		DataDir string           `json:"dataDir"`
		Raft    *json.RawMessage `json:"raft"`
	}
	create := func(t *testing.T, args ...string) dbInfo {
		t.Helper()
		out, err := runQRDB(t, cli, tenantConnArgs, append([]string{"--output", "json", "database", "create"}, args...)...)
		if err != nil {
			t.Fatalf("database create %v: %v\noutput: %s", args, err, out)
		}
		var info dbInfo
		if decErr := json.Unmarshal([]byte(out), &info); decErr != nil {
			t.Fatalf("decode database create JSON: %v\noutput: %s", decErr, out)
		}
		return info
	}

	if info := create(t, "dflt"); info.Backend != "raft" || info.Raft == nil {
		t.Fatalf("no-backend create = backend %q raft %v, want the raft default", info.Backend, info.Raft)
	}

	if info := create(t, "cache", "--backend", "memory"); info.Backend != "memory" || info.Raft != nil {
		t.Fatalf("memory create = backend %q raft %v, want a memory database", info.Backend, info.Raft)
	}

	info := create(t, "orders", "--backend", "pebble")
	if info.Backend != "pebble" || info.Raft != nil {
		t.Fatalf("pebble create = backend %q raft %v, want a pebble database", info.Backend, info.Raft)
	}
	if !strings.HasPrefix(info.DataDir, tenantRoot) {
		t.Fatalf("pebble DataDir = %q, want it under the tenant's data root %q", info.DataDir, tenantRoot)
	}
	key, value := "greeting", "hello-raft-tenant-pebble-plaintext-marker"
	if out, err := runQRDB(t, cli, tenantConnArgs, "--database", "orders", "kv", "put", key, value); err != nil {
		t.Fatalf("kv put: %v\noutput: %s", err, out)
	}
	out, err = runQRDB(t, cli, tenantConnArgs, "--database", "orders", "kv", "get", key)
	if err != nil {
		t.Fatalf("kv get: %v\noutput: %s", err, out)
	}
	if strings.TrimSpace(out) != value {
		t.Fatalf("kv get %s = %q, want %q", key, strings.TrimSpace(out), value)
	}
	assertPlaintextAbsentInDir(t, tenantRoot, []byte(value))

	for _, backend := range []string{"file", "objstore"} {
		name := "named-" + backend
		out, err := runQRDB(t, cli, tenantConnArgs, "database", "create", name, "--backend", backend)
		if err == nil {
			t.Fatalf("database create --backend %s succeeded on a raft-isolated tenant\noutput: %s", backend, out)
		}
		if !strings.Contains(out, "exposes key names outside the encryption") {
			t.Fatalf("database create --backend %s refusal = %q, want the backend/isolation conflict", backend, out)
		}
		if out, err := runQRDB(t, cli, tenantConnArgs, "database", "info", name); err == nil {
			t.Fatalf("refused %s create left database %q behind\noutput: %s", backend, name, out)
		}
	}
}

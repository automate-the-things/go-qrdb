//go:build integration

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

package integration_test

import (
	"strings"
	"testing"
	"time"
)

// TestTenantHome_EnableEncryption_Standalone: a barrier tenant on a
// standalone node keeps its databases in its own home engine. The tenant's
// own identity runs `qrdb barrier enable-encryption --tenant` through the
// real binaries. The tenant's barrier moves to an unsealed passphrase
// barrier, and every key the tenant wrote before the migration reads back
// from the re-encrypted home.
func TestTenantHome_EnableEncryption_Standalone(t *testing.T) {
	node := startStandaloneModeNodeWithConfig(t, "pebble", withHarnessVolumePool(t, ""))
	proto := multiProtocols[0]
	createVolumePoolCLI(t, node.cli, node.cliArgsFor(proto), "harness")

	const tenantID, db = "enc-home", "ledger"
	createTenant(t, node, proto, tenantID, "Encrypted Home", "barrier", true)
	perms := append(append([]string(nil), dataPlanePermissions...),
		"tenant_barrier:status", "tenant_barrier:enable_encryption")
	certPath, keyPath := provisionTenantIdentity(t, node, tenantID, "kv-user", perms)
	conn := tenantCLIArgsForProto(node, proto, certPath, keyPath)
	if out, err := runQRDB(t, node.cli, conn, "database", "create", db); err != nil {
		t.Fatalf("database create %s: %v\noutput: %s", db, err, out)
	}
	written := map[string]string{"k1": "before-encryption-1", "k2": "before-encryption-2", "k3": "before-encryption-3"}
	for key, value := range written {
		if out, err := runQRDBRetryingUnavailable(t, node.cli, conn, "--database", db, "kv", "put", key, value); err != nil {
			t.Fatalf("kv put %s: %v\noutput: %s", key, err, out)
		}
	}

	out, err := runQRDB(t, node.cli, restConnArgs(node.ca, certPath, keyPath, node.restPort),
		"barrier", "enable-encryption",
		"--tenant", tenantID,
		"--strategy", "passphrase",
		"--passphrase", "enc-home-tenant-passphrase",
		"-y",
	)
	if err != nil {
		t.Fatalf("barrier enable-encryption --tenant: %v\noutput: %s", err, out)
	}
	if !strings.Contains(out, "migration_started") || !strings.Contains(out, "scope: tenant") {
		t.Fatalf("barrier enable-encryption --tenant: unexpected output: %s", out)
	}

	client := mtlsHTTPClientFromFiles(t, node.ca, certPath, keyPath, 15*time.Second)
	if !pollUntil(120*time.Second, 300*time.Millisecond, func() bool {
		strategy, sealed, ok := tenantBarrierStatusJSON(t, client, node.restPort, tenantID)
		return ok && strategy == "passphrase" && !sealed
	}) {
		strategy, sealed, ok := tenantBarrierStatusJSON(t, client, node.restPort, tenantID)
		t.Fatalf("tenant barrier after enable-encryption: strategy=%q sealed=%v (ok=%v), want an unsealed passphrase barrier",
			strategy, sealed, ok)
	}

	for key, value := range written {
		got, err := runQRDBRetryingUnavailable(t, node.cli, conn, "--database", db, "kv", "get", key)
		if err != nil || strings.TrimSpace(got) != value {
			t.Fatalf("after enable-encryption, kv get %s = %q (err=%v), want %q (DATA LOSS)", key, got, err, value)
		}
	}
}

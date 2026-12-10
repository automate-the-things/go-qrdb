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
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestSystemTenantIsolation_CustomerCannotReachSystem_StandaloneAndRaft is
// row 1729 slice 6 (ruling 1897: "the system tenant should also be isolated
// and protected from any other tenants"). A customer tenant's identity, over
// every transport and in both modes, cannot read, write, list or route to the
// system tenant's store or the cluster metadata: naming the system tenant
// (--tenant-id) or one of its databases is refused, and the customer's own
// writes never land where the system tenant reads. The customer is a barrier
// tenant (the default once the prefix type is removed); both nodes carry the
// entitlement for a system-managed barrier.
func TestSystemTenantIsolation_CustomerCannotReachSystem_StandaloneAndRaft(t *testing.T) {
	t.Parallel()
	modes := []struct {
		name  string
		start func(t *testing.T) *multiProtoNode
	}{
		{"standalone", func(t *testing.T) *multiProtoNode {
			n := startStandaloneModeNodeWithConfig(t, "pebble", standaloneBarrierTenantYAML(t.TempDir()))
			for _, proto := range multiProtocols {
				waitForCLIProtoReady(t, n, proto, 60*time.Second)
			}
			// Barrier tenants register through the pooled path; the
			// catalog holds no pool until one is created.
			createVolumePoolCLI(t, n.cli, n.cliArgsFor(multiProtocols[0]), "default")
			return n
		}},
		{"raft", func(t *testing.T) *multiProtoNode {
			n := startMultiProtocolNodeWithConfig(t, "mvcc", standaloneBarrierTenantYAML(t.TempDir()))
			createVolumePoolCLI(t, n.cli, n.cliArgsFor(multiProtocols[0]), "default")
			return n
		}},
	}
	for _, mode := range modes {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			node := mode.start(t)
			for _, proto := range multiProtocols {
				proto := proto
				t.Run(proto.name, func(t *testing.T) {
					testCustomerCannotReachSystemTenant(t, node, proto)
				})
			}
		})
	}
}

func testCustomerCannotReachSystemTenant(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()

	suffix := fmt.Sprintf("%s-%d", proto.name, time.Now().UnixNano())
	customer := "cust-" + suffix
	sysDB := "sysdata-" + suffix
	ownDB := "custdata-" + suffix
	const key = "greeting"
	sysValue := "system-secret-" + suffix
	custValue := "customer-value-" + suffix

	// The system tenant's own database and record, written by the system
	// administrator.
	if out, err := runCLIProto(t, node, proto, "database", "create", sysDB, "--backend", "pebble"); err != nil {
		t.Fatalf("[%s] system database create: %v\n%s", proto.name, err, out)
	}
	if out, err := runCLIProto(t, node, proto, "--database", sysDB, "kv", "put", key, sysValue); err != nil {
		t.Fatalf("[%s] system kv put: %v\n%s", proto.name, err, out)
	}

	adminCert, adminKey := createTenantWithAdminCert(t, node, proto, customer, "Customer", "barrier", false, customer+"-admin")
	registerTenantAdminCred(customer, adminCert, adminKey)
	adminConn := tenantCLIArgsForProto(node, proto, adminCert, adminKey)
	if out, err := runCLI(t, node.cli, append(adminConn, "tenant", "barrier-init", "--id", customer, "--strategy", "none")...); err != nil {
		t.Fatalf("[%s] customer barrier-init: %v\n%s", proto.name, err, out)
	}
	perms := append(append([]string{}, dataPlanePermissions...), iamPermissions...)
	cert, keyPath := provisionTenantIdentity(t, node, customer, "cust-admin-"+suffix, perms)
	conn := tenantCLIArgsForProto(node, proto, cert, keyPath)

	// Route: the system tenant's database is not reachable by name. It
	// resolves inside the customer's own tenant, where it does not exist.
	for _, args := range [][]string{
		{"--database", sysDB, "kv", "get", key},
		{"--database", sysDB, "kv", "list", ""},
		{"--database", sysDB, "kv", "put", key, "hostile"},
	} {
		out, err := runQRDB(t, node.cli, conn, args...)
		if err == nil {
			t.Fatalf("[%s] customer %v reached the system tenant's database: %s", proto.name, args, out)
		}
		if strings.Contains(out, sysValue) {
			t.Fatalf("[%s] customer %v leaked the system tenant's record: %s", proto.name, args, out)
		}
	}

	// IAM and cluster metadata: naming the system tenant is refused on every
	// read, list and write.
	for _, args := range [][]string{
		{"users", "list", "--tenant-id", "system"},
		{"roles", "list", "--tenant-id", "system"},
		{"users", "create", "--without-email-login-key", "--username", "intruder-" + suffix, "--tenant-id", "system"},
		{"roles", "create", "--name", "intruder-role-" + suffix, "--permissions", "kv:get", "--tenant-id", "system"},
		{"tenant", "list"},
		{"tenant", "get", "system"},
	} {
		out, err := runQRDB(t, node.cli, conn, args...)
		if err == nil {
			t.Fatalf("[%s] customer %v reached the system tenant or the cluster metadata: %s", proto.name, args, out)
		}
		if strings.Contains(out, sysValue) {
			t.Fatalf("[%s] customer %v leaked a system record: %s", proto.name, args, out)
		}
	}

	// The customer's own writes stay its own: the identical key written in
	// its database is not what the system tenant reads, and the system
	// tenant's record is unchanged.
	if out, err := runQRDB(t, node.cli, conn, "database", "create", ownDB, "--backend", "pebble"); err != nil {
		t.Fatalf("[%s] customer database create: %v\n%s", proto.name, err, out)
	}
	if out, err := runQRDB(t, node.cli, conn, "--database", ownDB, "kv", "put", key, custValue); err != nil {
		t.Fatalf("[%s] customer kv put: %v\n%s", proto.name, err, out)
	}
	if out, err := runQRDB(t, node.cli, conn, "--database", ownDB, "kv", "get", key); err != nil || strings.TrimSpace(out) != custValue {
		t.Fatalf("[%s] customer kv get = %q (err=%v), want %q", proto.name, out, err, custValue)
	}
	out, err := runCLIProto(t, node, proto, "--database", sysDB, "kv", "get", key)
	if err != nil || strings.TrimSpace(out) != sysValue {
		t.Fatalf("[%s] system kv get after the customer's attempts = %q (err=%v), want unchanged %q", proto.name, out, err, sysValue)
	}
	if out, err := runCLIProto(t, node, proto, "users", "list"); err != nil || strings.Contains(out, "intruder-"+suffix) {
		t.Fatalf("[%s] system users after the customer's attempts = %q (err=%v): an intruder reached the system tenant", proto.name, out, err)
	}
}

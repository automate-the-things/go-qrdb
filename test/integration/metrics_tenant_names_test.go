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

package integration_test

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// metricsNameMarker is part of every name a tenant chooses in
// TestMetricsEndpoint_ShowsNoTenantDataName and of nothing else in it: no
// tenant ID, path or metric family carries it.
const metricsNameMarker = "zqmarker"

// metricsTenantPermissions is what the tenant identity needs to write under
// every kind of name the test covers.
var metricsTenantPermissions = append([]string{
	"vector:namespace_create", "vector:namespace_info", "vector:upsert", "vector:get", "vector:search_similar",
	"timeseries:write", "timeseries:write_point",
	"index:create",
	"locks:acquire",
}, dataPlanePermissions...)

// TestMetricsEndpoint_ShowsNoTenantDataName has a barrier and a raft tenant
// create a database, a vector namespace, a time series, an index, a lock,
// keys and a user under marker names on every CLI transport, and scrapes
// /metrics: no sample, label or help text carries a marker. The system tenant
// creates the collections, because no built-in role of another tenant holds
// a collections:* permission, so none can be granted there. The
// names a tenant gives its data are the tenant's, and any authenticated
// caller may scrape. The barrier tenant's vector total must be on its scrape,
// so an exposition that recorded nothing of the tenant cannot pass.
func TestMetricsEndpoint_ShowsNoTenantDataName(t *testing.T) {
	t.Parallel()
	node := startTenantEntitlementNode(t)

	for _, proto := range multiProtocols {
		collection := metricsNameMarker + "-collection-" + proto.name
		for _, args := range [][]string{
			{"collection", "create", collection},
			{"collection", "doc", "insert", collection, "--data", `{"name":"` + metricsNameMarker + `"}`},
		} {
			if out, err := runCLIProto(t, node, proto, args...); err != nil {
				t.Fatalf("[%s] qrdb %s: %v\noutput: %s", proto.name, strings.Join(args, " "), err, out)
			}
		}
	}

	for _, tc := range []struct{ isolation, backend string }{
		{isolation: "barrier", backend: "pebble"},
		{isolation: "raft", backend: "raft"},
	} {
		t.Run(tc.isolation, func(t *testing.T) {
			tenantID := fmt.Sprintf("metrics-%s-%d", tc.isolation, time.Now().UnixNano())
			createTenant(t, node, multiProtocols[0], tenantID, "Metrics Names", tc.isolation, true)
			certPath, keyPath := provisionTenantIdentity(t, node, tenantID, metricsNameMarker+"-role", metricsTenantPermissions)

			for _, proto := range multiProtocols {
				writeUnderMarkerNames(t, node, proto, tenantID, tc.backend, certPath, keyPath)
			}

			exposition := scrapeMetrics(t, node.ca, node.restPort)
			// One vector per transport, in one namespace each. A raft tenant
			// has no vectors and no other series of its own.
			total := fmt.Sprintf("qrdb_vector_vector_count{tenant=%q} %d", tenantID, len(multiProtocols))
			if tc.backend != "raft" && !strings.Contains(exposition, total+"\n") {
				t.Errorf("/metrics lacks %q: the tenant's writes were not recorded", total)
			}
			for line := range strings.Lines(exposition) {
				if strings.Contains(strings.ToLower(line), metricsNameMarker) {
					t.Errorf("/metrics shows a name the tenant chose: %s", strings.TrimSpace(line))
				}
			}
		})
	}
}

// writeUnderMarkerNames creates one of each named thing in tenantID over
// proto, every name carrying metricsNameMarker, and has one read fail so the
// error series are recorded too.
func writeUnderMarkerNames(t *testing.T, node *multiProtoNode, proto multiProtocol, tenantID, backend, certPath, keyPath string) {
	t.Helper()
	conn := tenantCLIArgsForProto(node, proto, certPath, keyPath)
	// name is unique per kind and transport.
	name := func(kind string) string { return metricsNameMarker + "-" + kind + "-" + proto.name }
	run := func(args ...string) {
		t.Helper()
		// A new raft database elects its leader after the create answers.
		if out, err := runQRDBRetryingUnavailable(t, node.cli, conn, args...); err != nil {
			t.Fatalf("[%s] qrdb %s: %v\noutput: %s", proto.name, strings.Join(args, " "), err, out)
		}
	}

	db, ns := name("db"), name("ns")
	run("database", "create", db, "--backend", backend)
	// Everything else goes to that database: a raft tenant has no default one.
	conn = append(conn, "--database", db)
	run("kv", "put", name("key"), name("value"))
	run("kv", "get", name("key"))
	createNamespace := []string{"vector", "namespace", "create", "--namespace", ns, "--dimension", "2", "--distance-metric", "cosine", "--index-type", "hnsw"}
	if backend == "raft" {
		// A dedicated-raft database has no vector service: the refused
		// request still named the namespace.
		out, err := runQRDB(t, node.cli, conn, createNamespace...)
		if err == nil || !strings.Contains(out, "not implemented") {
			t.Fatalf("[%s] vector namespace create in a raft database = %v, want not implemented\noutput: %s", proto.name, err, out)
		}
	} else {
		run(createNamespace...)
		run("vector", "upsert", "--namespace", ns, "--id", "1", "--vector", "1,0", "--metadata", `{"`+metricsNameMarker+`":"v"}`)
	}
	run("ts", "write", "--metric", name("series"), "--value", "1", "--tag", metricsNameMarker+"="+metricsNameMarker)
	run("index", "create", name("index"), "--field", metricsNameMarker+"_"+proto.name)
	// The MCP lock tools carry no database, so over MCP the lock goes to the
	// default database, which a raft tenant does not have.
	if proto.name != "mcp" || backend != "raft" {
		run("lock", "acquire", name("lock"), "--ttl", "30", "--holder", name("holder"))
	}

	if out, err := runQRDB(t, node.cli, conn, "vector", "namespace", "info", "--namespace", name("absent")); err == nil {
		t.Fatalf("[%s] vector namespace info of an absent namespace succeeded: %s", proto.name, out)
	}

	cred, ok := lookupTenantAdminCred(tenantID)
	if !ok {
		t.Fatalf("[%s] no registered admin credential for tenant %s", proto.name, tenantID)
	}
	adminConn := tenantCLIArgsForProto(node, proto, cred.certPath, cred.keyPath)
	if out, err := runQRDB(t, node.cli, adminConn, "users", "create", "--without-email-login-key",
		"--username", name("user"), "--tenant-id", tenantID); err != nil {
		t.Fatalf("[%s] users create: %v\noutput: %s", proto.name, err, out)
	}
}

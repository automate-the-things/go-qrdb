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

//go:build integration

// tenant_enrollment_cli_test.go drives `qrdb tenant enrollment get|set`
// (#2165) end to end through the real qrdb and qrdbd binaries, on every
// transport:
//
//   - TestTenantEnrollment_CLI_StandaloneAndRaft: on a standalone and on a
//     raft node, the default, a round trip, the refusals, an operator's change
//     to another tenant, and the audit record of every change.
//   - TestTenantEnrollment_Cluster_StrictTenant: on three nodes under a strict
//     floor, a barrier and a raft tenant's change made on one node reads back
//     on every node, every change is in the tenant's replicated trail, and the
//     operator is refused both the read and the change.
//
// That no copy of an isolated tenant's settings is in the system shard is
// TestTenantHome_RecordsLiveOnlyInTheHomeStore, which runs in process: a
// daemon offers no raw read of the system shard to probe.

package integration_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// enrollmentWindow bounds the wait for a change to reach another node.
const enrollmentWindow = 60 * time.Second

// enrollmentChange is one audited change: the value it replaced and the one
// it stored.
type enrollmentChange struct {
	previous, value bool
}

// runEnrollmentCLI runs `qrdb tenant enrollment args` over proto and decodes
// the settings it prints.
func runEnrollmentCLI(t *testing.T, node *multiProtoNode, conn []string, args ...string) (transport.TenantEnrollment, string, error) {
	t.Helper()
	out, err := runQRDB(t, node.cli, conn, append([]string{"--output", "json", "tenant", "enrollment"}, args...)...)
	var got transport.TenantEnrollment
	if err == nil {
		err = json.Unmarshal([]byte(out), &got)
	}
	return got, out, err
}

// setEnrollmentCLI sets tenantID's ek_required and fails unless the answer is
// the settings as stored.
func setEnrollmentCLI(t *testing.T, node *multiProtoNode, proto multiProtocol, conn []string, tenantID string, required bool) {
	t.Helper()
	got, out, err := runEnrollmentCLI(t, node, conn, "set", tenantID, fmt.Sprintf("--ek-required=%t", required))
	if err != nil {
		t.Fatalf("[%s] tenant enrollment set %s %t: %v\noutput: %s", proto.name, tenantID, required, err, out)
	}
	if got.TenantID != tenantID || got.EKRequired != required || !got.EKRequiredSet || got.UpdatedAt.IsZero() || got.UpdatedBy == "" {
		t.Fatalf("[%s] tenant enrollment set %s %t answered %+v, want the settings as stored", proto.name, tenantID, required, got)
	}
}

// requireEnrollmentCLI fails unless tenantID's settings read back as wanted.
func requireEnrollmentCLI(t *testing.T, node *multiProtoNode, proto multiProtocol, conn []string, tenantID string, required, stored bool) {
	t.Helper()
	got, out, err := runEnrollmentCLI(t, node, conn, "get", tenantID)
	if err != nil {
		t.Fatalf("[%s] tenant enrollment get %s: %v\noutput: %s", proto.name, tenantID, err, out)
	}
	if got.TenantID != tenantID || got.EKRequired != required || got.EKRequiredSet != stored {
		t.Fatalf("[%s] tenant enrollment get %s = %+v, want ek_required %t, stored %t", proto.name, tenantID, got, required, stored)
	}
}

// enrollmentChanges answers the changes of tenantID's settings the audit
// trail records as succeeded, oldest first; extra adds query flags.
func enrollmentChanges(t *testing.T, node *multiProtoNode, conn []string, tenantID string, extra ...string) ([]enrollmentChange, string, error) {
	t.Helper()
	args := append([]string{"--output", "json", "audit", "query",
		"--action", enrollpolicy.AuditActionSet, "--outcome", "success", "--limit", "1000"}, extra...)
	out, err := runQRDB(t, node.cli, conn, args...)
	if err != nil {
		return nil, out, err
	}
	var page transport.AuditPage
	if err := json.Unmarshal([]byte(out), &page); err != nil {
		return nil, out, err
	}
	slices.SortStableFunc(page.Events, func(a, b transport.AuditEvent) int { return a.Timestamp.Compare(b.Timestamp) })
	var changes []enrollmentChange
	for _, ev := range page.Events {
		if ev.TenantID != tenantID {
			continue
		}
		// gRPC answers attributes as strings, the other transports as JSON.
		previous, errPrevious := strconv.ParseBool(fmt.Sprint(ev.Attributes["previous"]))
		value, errValue := strconv.ParseBool(fmt.Sprint(ev.Attributes["value"]))
		if errPrevious != nil || errValue != nil || ev.Resource != enrollpolicy.AuditResource || ev.Actor == "" {
			t.Fatalf("audit record of %s's change lacks its actor, resource, previous or new value: %+v", tenantID, ev)
		}
		changes = append(changes, enrollmentChange{previous: previous, value: value})
	}
	return changes, out, nil
}

func TestTenantEnrollment_CLI_StandaloneAndRaft(t *testing.T) {
	t.Parallel()
	modes := []struct {
		name  string
		start func(t *testing.T) *multiProtoNode
	}{
		{"standalone", func(t *testing.T) *multiProtoNode {
			n := startStandaloneModeNode(t, "pebble")
			for _, proto := range multiProtocols {
				waitForCLIProtoReady(t, n, proto, 60*time.Second)
			}
			return n
		}},
		{"raft", startMultiProtocolNode},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			node := mode.start(t)
			for _, proto := range multiProtocols {
				t.Run(proto.name, func(t *testing.T) {
					testTenantEnrollmentOverProtocol(t, node, proto)
				})
			}
		})
	}
}

func testTenantEnrollmentOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	suffix := fmt.Sprintf("%s-%d", proto.name, time.Now().UnixNano())
	tenantID, other := "enr-"+suffix, "eno-"+suffix
	admin := tenantAdminConn(t, node, proto, tenantID)
	otherAdmin := tenantAdminConn(t, node, proto, other)
	system := node.cliArgsFor(proto)

	// A new tenant needs the endorsement key and has stored nothing.
	requireEnrollmentCLI(t, node, proto, admin, tenantID, enrollpolicy.DefaultEKRequired, false)

	// The tenant's Admin changes it both ways and reads each change back.
	for _, required := range []bool{false, true, false} {
		setEnrollmentCLI(t, node, proto, admin, tenantID, required)
		requireEnrollmentCLI(t, node, proto, admin, tenantID, required, true)
	}

	// A set that names no setting is refused.
	if out, err := runQRDB(t, node.cli, admin, "tenant", "enrollment", "set", tenantID); err == nil || !strings.Contains(out, "ek-required") {
		t.Fatalf("[%s] a set naming no setting: err=%v output=%s, want a refusal naming --ek-required", proto.name, err, out)
	}

	// Another tenant's Admin neither reads nor changes it.
	assertCrossTenantIAMForbidden(t, node, proto, otherAdmin, "", "tenant", "enrollment", "get", tenantID)
	assertCrossTenantIAMForbidden(t, node, proto, otherAdmin, "", "tenant", "enrollment", "set", tenantID, "--ek-required=true")

	// tenants:read reads the settings and does not change them.
	certPath, keyPath := provisionTenantIdentity(t, node, tenantID, "enr-reader-"+suffix, []string{"admin:health", "tenants:read"})
	reader := tenantCLIArgsForProto(node, proto, certPath, keyPath)
	requireEnrollmentCLI(t, node, proto, reader, tenantID, false, true)
	assertCrossTenantIAMForbidden(t, node, proto, reader, "", "tenant", "enrollment", "set", tenantID, "--ek-required=true")
	requireEnrollmentCLI(t, node, proto, admin, tenantID, false, true)

	// The operator holds the cross permission, and this tenant admits it.
	setEnrollmentCLI(t, node, proto, system, tenantID, true)
	requireEnrollmentCLI(t, node, proto, admin, tenantID, true, true)
	requireEnrollmentCLI(t, node, proto, otherAdmin, other, enrollpolicy.DefaultEKRequired, false)

	// Each change that was made is recorded with the value it replaced, and no
	// refused one is.
	want := []enrollmentChange{{true, false}, {false, true}, {true, false}, {false, true}}
	got, out, err := enrollmentChanges(t, node, admin, tenantID)
	if err != nil {
		t.Fatalf("[%s] audit query: %v\noutput: %s", proto.name, err, out)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("[%s] audited changes of %s = %+v, want %+v\noutput: %s", proto.name, tenantID, got, want, out)
	}
}

// strictEnrollmentYAML entitles tenants to barrier and raft isolation and a
// replicated trail, under a strict cluster floor. The cluster's fixture writes
// the seal section itself.
func strictEnrollmentYAML(volumePoolDir string) string {
	yaml := strings.TrimPrefix(tenantEntitlementYAML("passphrase", volumePoolDir), "seal:\n  enabled: true\n  strategy: passphrase\n")
	yaml = strings.Replace(yaml, "    allow_dedicated_wal: true\n", "    allow_dedicated_wal: true\n    allow_replicated_audit: true\n", 1)
	return yaml + "  isolation_policy: strict\n"
}

func TestTenantEnrollment_Cluster_StrictTenant(t *testing.T) {
	var poolDirs [3]string
	for i := range poolDirs {
		poolDirs[i] = t.TempDir()
	}
	nodes, _ := startMultiProtocolClusterWithNodeConfig(t, 0, func(i int) string { return strictEnrollmentYAML(poolDirs[i]) })
	logs := make([]*nodeLog, len(nodes))
	for i, n := range nodes {
		logs[i] = n.log
	}
	waitForFeatureActive(t, logs, featuregate.AuditAppend, 12*featuregate.DefaultRefreshInterval)
	setup := multiProtocols[0]
	createVolumePoolCLI(t, nodes[0].cli, nodes[0].cliArgsFor(setup), "default")

	for _, isolation := range []string{"barrier", "raft"} {
		t.Run(isolation, func(t *testing.T) {
			tenantID := fmt.Sprintf("ens-%s-%d", isolation, time.Now().UnixNano())
			createTenant(t, nodes[0], setup, tenantID, "Strict "+isolation, isolation, true)
			cred, ok := lookupTenantAdminCred(tenantID)
			if !ok {
				t.Fatalf("no registered admin credential for tenant %s", tenantID)
			}
			for _, n := range nodes {
				client := mtlsHTTPClientFromFiles(t, n.ca, cred.certPath, cred.keyPath, 15*time.Second)
				waitForNodeToTrustClient(t, client, n.restPort, tenantAdminCompletionWindow)
				awaitTenantAdminID(t, n.restPort, tenantID, client)
			}

			// Each transport changes the settings on the next node.
			var want []enrollmentChange
			current := enrollpolicy.DefaultEKRequired
			for i, proto := range multiProtocols {
				writer := nodes[i%len(nodes)]
				next := !current
				setEnrollmentCLI(t, writer, proto, tenantCLIArgsForProto(writer, proto, cred.certPath, cred.keyPath), tenantID, next)
				want = append(want, enrollmentChange{previous: current, value: next})
				current = next

				for j, reader := range nodes {
					conn := tenantCLIArgsForProto(reader, proto, cred.certPath, cred.keyPath)
					var got transport.TenantEnrollment
					var out string
					var err error
					if !pollUntil(enrollmentWindow, 250*time.Millisecond, func() bool {
						got, out, err = runEnrollmentCLI(t, reader, conn, "get", tenantID)
						return err == nil && got.EKRequired == current && got.EKRequiredSet
					}) {
						t.Fatalf("[%s] node %d does not read back the change made on node %d: %+v, %v\noutput: %s",
							proto.name, j+1, i%len(nodes)+1, got, err, out)
					}
				}

				// A strict tenant refuses the operator, read and change.
				system := writer.cliArgsFor(proto)
				for _, args := range [][]string{
					{"tenant", "enrollment", "get", tenantID},
					{"tenant", "enrollment", "set", tenantID, fmt.Sprintf("--ek-required=%t", !current)},
				} {
					out, err := runQRDB(t, writer.cli, system, args...)
					if err == nil || !strings.Contains(out, "isolation policy is strict") {
						t.Fatalf("[%s] %v by the operator = %v, want refused by the strict policy\noutput: %s", proto.name, args, err, out)
					}
				}
			}

			// Every node reads every change, and only those, from the
			// tenant's replicated trail.
			for j, n := range nodes {
				conn := tenantCLIArgsForProto(n, setup, cred.certPath, cred.keyPath)
				var got []enrollmentChange
				var out string
				var err error
				if !pollUntil(auditHomeWindow, 250*time.Millisecond, func() bool {
					got, out, err = enrollmentChanges(t, n, conn, tenantID, "--replicated")
					return err == nil && slices.Equal(got, want)
				}) {
					t.Fatalf("node %d: audited changes of %s = %+v, %v, want %+v\noutput: %s", j+1, tenantID, got, err, want, out)
				}
			}
		})
	}
}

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
// (#2165, #3295) end to end through the real qrdb and qrdbd binaries, on every
// transport:
//
//   - TestTenantEnrollment_CLI_StandaloneAndRaft: on a standalone and on a
//     raft node, the defaults, a round trip of each setting that leaves the
//     other, the refusals, an operator's change to another tenant, and the
//     audit record of every change.
//   - TestTenantEnrollment_Cluster_StrictTenant: on three nodes under a strict
//     floor, two writers on two nodes change one setting each of a barrier
//     and a raft tenant at once, both changes read back on every node, every
//     change is in the tenant's replicated trail, and the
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
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// enrollmentWindow bounds the wait for a change to reach another node.
const enrollmentWindow = 60 * time.Second

// enrollmentChange is one audited change of a setting: the value it replaced
// and the one it stored.
type enrollmentChange struct {
	setting         string
	previous, value bool
}

// bySetting orders changes by setting and keeps each setting's own order: two
// settings changed at once have no order between them.
func bySetting(changes []enrollmentChange) []enrollmentChange {
	slices.SortStableFunc(changes, func(a, b enrollmentChange) int { return strings.Compare(a.setting, b.setting) })
	return changes
}

// enrollmentState is a tenant's two settings, and whether each is stored.
type enrollmentState struct {
	ekRequired, ekRequiredSet                 bool
	endorsementEnabled, endorsementEnabledSet bool
}

// defaultEnrollment is the state of a tenant that has stored nothing.
var defaultEnrollment = enrollmentState{
	ekRequired:         enrollpolicy.DefaultEKRequired,
	endorsementEnabled: enrollpolicy.DefaultEndorsementEnabled,
}

func enrollmentStateOf(got transport.TenantEnrollment) enrollmentState {
	return enrollmentState{got.EKRequired, got.EKRequiredSet, got.EndorsementEnabled, got.EndorsementEnabledSet}
}

func ekRequiredArg(value bool) string { return fmt.Sprintf("--ek-required=%t", value) }

func endorsementEnabledArg(value bool) string { return fmt.Sprintf("--endorsement-enabled=%t", value) }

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

// setEnrollmentCLI sets the settings args name and fails unless the answer is
// want, as stored.
func setEnrollmentCLI(t *testing.T, node *multiProtoNode, proto multiProtocol, conn []string, tenantID string, want enrollmentState, args ...string) {
	t.Helper()
	got, out, err := runEnrollmentCLI(t, node, conn, append([]string{"set", tenantID}, args...)...)
	if err != nil {
		t.Fatalf("[%s] tenant enrollment set %s %v: %v\noutput: %s", proto.name, tenantID, args, err, out)
	}
	if got.TenantID != tenantID || enrollmentStateOf(got) != want || got.UpdatedAt.IsZero() || got.UpdatedBy == "" {
		t.Fatalf("[%s] tenant enrollment set %s %v answered %+v, want %+v as stored", proto.name, tenantID, args, got, want)
	}
}

// requireEnrollmentCLI fails unless tenantID's settings read back as want.
func requireEnrollmentCLI(t *testing.T, node *multiProtoNode, proto multiProtocol, conn []string, tenantID string, want enrollmentState) {
	t.Helper()
	got, out, err := runEnrollmentCLI(t, node, conn, "get", tenantID)
	if err != nil {
		t.Fatalf("[%s] tenant enrollment get %s: %v\noutput: %s", proto.name, tenantID, err, out)
	}
	if got.TenantID != tenantID || enrollmentStateOf(got) != want {
		t.Fatalf("[%s] tenant enrollment get %s = %+v, want %+v", proto.name, tenantID, got, want)
	}
}

// enrollmentChanges answers the changes of tenantID's settings the audit
// trail records as succeeded, by setting and then oldest first; extra adds query flags.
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
		setting := fmt.Sprint(ev.Attributes["setting"])
		if errPrevious != nil || errValue != nil || ev.Resource != enrollpolicy.AuditResource || ev.Actor == "" {
			t.Fatalf("audit record of %s's change lacks its actor, resource, previous or new value: %+v", tenantID, ev)
		}
		changes = append(changes, enrollmentChange{setting: setting, previous: previous, value: value})
	}
	return bySetting(changes), out, nil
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
		{"raft", func(t *testing.T) *multiProtoNode {
			n := startMultiProtocolNode(t)
			waitForReportedFeatures(t, mtlsHTTPClientFromFiles(t, n.ca, n.clientCert, n.clientKey, 15*time.Second),
				[]int{n.restPort}, 90*time.Second, featuregate.EnrollmentEndorsement)
			return n
		}},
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

	// A new tenant needs the endorsement key, has endorsement off and has
	// stored nothing.
	state := defaultEnrollment
	requireEnrollmentCLI(t, node, proto, admin, tenantID, state)

	// The tenant's Admin changes each setting both ways, one at a time, and
	// reads each change back beside the other setting as it was.
	for _, value := range []bool{false, true, false} {
		state.ekRequired, state.ekRequiredSet = value, true
		setEnrollmentCLI(t, node, proto, admin, tenantID, state, ekRequiredArg(value))
		requireEnrollmentCLI(t, node, proto, admin, tenantID, state)

		state.endorsementEnabled, state.endorsementEnabledSet = !value, true
		setEnrollmentCLI(t, node, proto, admin, tenantID, state, endorsementEnabledArg(!value))
		requireEnrollmentCLI(t, node, proto, admin, tenantID, state)
	}

	// A set that names no setting is refused.
	if out, err := runQRDB(t, node.cli, admin, "tenant", "enrollment", "set", tenantID); err == nil ||
		!strings.Contains(out, "ek-required") || !strings.Contains(out, "endorsement-enabled") {
		t.Fatalf("[%s] a set naming no setting: err=%v output=%s, want a refusal naming both flags", proto.name, err, out)
	}

	// Another tenant's Admin neither reads nor changes them.
	assertCrossTenantIAMForbidden(t, node, proto, otherAdmin, "", "tenant", "enrollment", "get", tenantID)
	assertCrossTenantIAMForbidden(t, node, proto, otherAdmin, "", "tenant", "enrollment", "set", tenantID, ekRequiredArg(true))
	assertCrossTenantIAMForbidden(t, node, proto, otherAdmin, "", "tenant", "enrollment", "set", tenantID, endorsementEnabledArg(false))

	// tenants:read reads the settings and does not change them.
	certPath, keyPath := provisionTenantIdentity(t, node, tenantID, "enr-reader-"+suffix, []string{"admin:health", "tenants:read"})
	reader := tenantCLIArgsForProto(node, proto, certPath, keyPath)
	requireEnrollmentCLI(t, node, proto, reader, tenantID, state)
	assertCrossTenantIAMForbidden(t, node, proto, reader, "", "tenant", "enrollment", "set", tenantID, ekRequiredArg(true))
	assertCrossTenantIAMForbidden(t, node, proto, reader, "", "tenant", "enrollment", "set", tenantID, endorsementEnabledArg(false))
	requireEnrollmentCLI(t, node, proto, admin, tenantID, state)

	// The operator holds the cross permission, and this tenant admits it. One
	// set names both settings.
	state.ekRequired, state.endorsementEnabled = true, false
	setEnrollmentCLI(t, node, proto, system, tenantID, state, ekRequiredArg(true), endorsementEnabledArg(false))
	requireEnrollmentCLI(t, node, proto, admin, tenantID, state)
	requireEnrollmentCLI(t, node, proto, otherAdmin, other, defaultEnrollment)

	// Each change that was made is recorded with the value it replaced, and no
	// refused one is.
	ek, endorsement := enrollpolicy.SettingEKRequired, enrollpolicy.SettingEndorsementEnabled
	want := bySetting([]enrollmentChange{
		{ek, true, false}, {ek, false, true}, {ek, true, false}, {ek, false, true},
		{endorsement, false, true}, {endorsement, true, false}, {endorsement, false, true}, {endorsement, true, false},
	})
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
	for _, f := range []feature.Feature{featuregate.AuditAppend, featuregate.EnrollmentEndorsement} {
		waitForFeatureActive(t, logs, f, 12*featuregate.DefaultRefreshInterval)
	}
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

			for _, n := range nodes {
				requireEnrollmentCLI(t, n, setup, tenantCLIArgsForProto(n, setup, cred.certPath, cred.keyPath), tenantID, defaultEnrollment)
			}

			// On each transport two writers, on two nodes, change one setting
			// each at once. Both succeed, and neither undoes the other.
			var want []enrollmentChange
			state := defaultEnrollment
			for i, proto := range multiProtocols {
				writer, second := nodes[i%len(nodes)], nodes[(i+1)%len(nodes)]
				next := enrollmentState{!state.ekRequired, true, !state.endorsementEnabled, true}
				want = append(want,
					enrollmentChange{enrollpolicy.SettingEKRequired, state.ekRequired, next.ekRequired},
					enrollmentChange{enrollpolicy.SettingEndorsementEnabled, state.endorsementEnabled, next.endorsementEnabled})
				state = next

				var wg sync.WaitGroup
				for _, w := range []struct {
					node *multiProtoNode
					arg  string
				}{{writer, ekRequiredArg(next.ekRequired)}, {second, endorsementEnabledArg(next.endorsementEnabled)}} {
					conn := tenantCLIArgsForProto(w.node, proto, cred.certPath, cred.keyPath)
					wg.Go(func() {
						if _, out, err := runEnrollmentCLI(t, w.node, conn, "set", tenantID, w.arg); err != nil {
							t.Errorf("[%s] set %s beside a set of the other setting: %v\noutput: %s", proto.name, w.arg, err, out)
						}
					})
				}
				wg.Wait()
				if t.Failed() {
					return
				}

				for j, reader := range nodes {
					conn := tenantCLIArgsForProto(reader, proto, cred.certPath, cred.keyPath)
					var got transport.TenantEnrollment
					var out string
					var err error
					if !pollUntil(enrollmentWindow, 250*time.Millisecond, func() bool {
						got, out, err = runEnrollmentCLI(t, reader, conn, "get", tenantID)
						return err == nil && enrollmentStateOf(got) == state
					}) {
						t.Fatalf("[%s] node %d does not read back the changes made on nodes %d and %d: %+v, %v, want %+v\noutput: %s",
							proto.name, j+1, i%len(nodes)+1, (i+1)%len(nodes)+1, got, err, state, out)
					}
				}

				// A strict tenant refuses the operator, read and change.
				system := writer.cliArgsFor(proto)
				for _, args := range [][]string{
					{"tenant", "enrollment", "get", tenantID},
					{"tenant", "enrollment", "set", tenantID, ekRequiredArg(!state.ekRequired)},
					{"tenant", "enrollment", "set", tenantID, endorsementEnabledArg(!state.endorsementEnabled)},
				} {
					out, err := runQRDB(t, writer.cli, system, args...)
					if err == nil || !strings.Contains(out, "isolation policy is strict") {
						t.Fatalf("[%s] %v by the operator = %v, want refused by the strict policy\noutput: %s", proto.name, args, err, out)
					}
				}
			}

			want = bySetting(want)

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

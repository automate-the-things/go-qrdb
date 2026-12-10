//go:build integration

package integration_test

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// noIsolatedStoreType names an isolation type that no store backs: only
// barrier, volume and raft tenants have an isolated store (row 1729).
// The create is stated through it rather than through a removed type's
// name, so the refusal it shows does not depend on which shared type a
// release still knows.
const noIsolatedStoreType = "shared"

// noIsolatedStoreRefusal is the text of tenant.InvalidIsolationTypeError
// the daemon answers a refused create with: the type is checked before
// admission, so a type no store backs is refused as invalid.
const noIsolatedStoreRefusal = "invalid isolation type"

// systemManagedBarrierYAML is the daemon config for a system-managed
// (auto-unseal) barrier tenant, the isolated type the admitted creates
// use: a "default" volume pool in a directory of its own, which holds the
// tenant barrier, and the entitlements to it; the other built-in
// entitlement defaults stay as they are. policy, when set, is the
// cluster isolation floor.
func systemManagedBarrierYAML(t *testing.T, policy string) string {
	t.Helper()
	yaml := "storage:\n  volume_pools:\n    - name: default\n      path: " + t.TempDir() + "\ntenant:\n"
	if policy != "" {
		yaml += "  isolation_policy: " + policy + "\n"
	}
	return yaml + "  default_entitlements:\n    allow_system_managed_barrier: true\n    allowed_volume_pools:\n      - default\n"
}

// isolationFloorModes starts a standalone daemon or a three-node Raft
// cluster, each node with the extra YAML yaml returns for it, and returns
// the node a client drives and every node that must agree on the outcome.
var isolationFloorModes = []struct {
	name  string
	start func(t *testing.T, yaml func() string) (driver *multiProtoNode, all []*multiProtoNode)
}{
	{"standalone", func(t *testing.T, yaml func() string) (*multiProtoNode, []*multiProtoNode) {
		n := startStandaloneModeNodeWithConfig(t, "pebble", yaml())
		createDefaultVolumePool(t, n, 1)
		return n, []*multiProtoNode{n}
	}},
	{"raft", func(t *testing.T, yaml func() string) (*multiProtoNode, []*multiProtoNode) {
		nodes, _ := startMultiProtocolClusterWithNodeConfig(t, 0, func(int) string { return yaml() })
		createDefaultVolumePool(t, nodes[0], len(nodes))
		return nodes[0], nodes[:]
	}},
}

// createDefaultVolumePool registers the "default" pool every node maps to a
// directory in its config: the replicated catalog holds no pool until the
// operator creates one (docs/volume-pools/architecture.md D2), and a barrier
// tenant registers through the pooled path. It returns once all nodes
// report the pool ready.
func createDefaultVolumePool(t *testing.T, n *multiProtoNode, nodes int) {
	t.Helper()
	createVolumePoolCLI(t, n.cli, n.cliArgsFor(multiProtocols[0]), "default")
	client := mtlsHTTPClientFromFiles(t, n.ca, n.clientCert, n.clientKey, 15*time.Second)
	waitForVolumePoolReady(t, client, n.restPort, "default", nodes, 60*time.Second)
}

// TestTenantIsolation_StrictFloorAdmitsOnlyIsolatedStores_StandaloneAndRaft:
// under the strict cluster isolation floor, set in the daemon's YAML, a
// barrier tenant is admitted and a create without an isolated store is
// refused with the typed error, leaving no tenant record on any node.
func TestTenantIsolation_StrictFloorAdmitsOnlyIsolatedStores_StandaloneAndRaft(t *testing.T) {
	t.Parallel()
	for _, mode := range isolationFloorModes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			driver, all := mode.start(t, func() string { return systemManagedBarrierYAML(t, "strict") })
			assertFloorAdmitsOnlyIsolatedStores(t, driver, all)
		})
	}
}

// TestTenantIsolation_FIPSFloorAdmitsOnlyIsolatedStores_StandaloneAndRaft:
// a daemon in FIPS 140-3 mode runs the strict floor with no isolation
// policy configured, so the same admission holds. GODEBUG is process-wide
// and every daemon and CLI the test starts inherits it, so this top-level
// test is not parallel (no parallel test runs beside it) and its modes run
// one after the other.
func TestTenantIsolation_FIPSFloorAdmitsOnlyIsolatedStores_StandaloneAndRaft(t *testing.T) {
	setGODEBUG(t, "fips140=on")
	for _, mode := range isolationFloorModes {
		t.Run(mode.name, func(t *testing.T) {
			driver, all := mode.start(t, func() string { return systemManagedBarrierYAML(t, "") })
			assertFloorAdmitsOnlyIsolatedStores(t, driver, all)
		})
	}
}

func assertFloorAdmitsOnlyIsolatedStores(t *testing.T, driver *multiProtoNode, all []*multiProtoNode) {
	t.Helper()
	proto := multiProtocols[0]

	// A create without an isolated store: refused with the typed error.
	const refused = "floor-shared"
	args := []string{"tenant", "create", "--id", refused, "--name", "Floor Shared", "--isolation-type", noIsolatedStoreType}
	args = append(args, adminCSRArgsForTenant(t, driver, proto, refused+"-admin")...)
	soCSR := tenantSOCSR(t, driver, proto, refused+"-so")
	args = append(args, "--so-username", refused+"-so", "--so-csr", filepath.Join(soCSR, "csr.pem"), "--so-pin-file", pinFile(t, "so-pin-1234"))
	args = append(args, "--out", t.TempDir(), "--timeout", tenantCreateResponseBound.String())
	full := append(append([]string{}, driver.cliArgsFor(proto)...), args...)
	out, err := runCLIWithin(t, tenantCreateResponseBound+cliWaitDelay, driver.cli, full...)
	if err == nil {
		t.Fatalf("[%s] tenant create %s (isolation=%s) succeeded under the strict floor; want refusal\noutput: %s", proto.name, refused, noIsolatedStoreType, out)
	}
	if !strings.Contains(out, noIsolatedStoreRefusal) {
		t.Fatalf("[%s] tenant create %s refused without the invalid-isolation-type error: %v\noutput: %s", proto.name, refused, err, out)
	}

	// An isolated tenant: admitted, and every node serves its record.
	const admitted = "floor-barrier"
	createTenant(t, driver, proto, admitted, "Floor Barrier", "barrier", true)
	for i, n := range all {
		waitForTenantGet(t, n, proto, admitted, 30*time.Second, i)
		if out, err := runCLIProto(t, n, proto, "tenant", "get", refused); err == nil {
			t.Fatalf("[%s] node %d: refused tenant %s has a record\noutput: %s", proto.name, i, refused, out)
		}
	}
}

// waitForTenantGet polls `tenant get id` on node until it answers, so a
// follower that has not applied the create yet is not read as a failure.
func waitForTenantGet(t *testing.T, node *multiProtoNode, proto multiProtocol, id string, within time.Duration, idx int) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		out, err := runCLIProto(t, node, proto, "tenant", "get", id)
		if err == nil && strings.Contains(out, id) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("[%s] node %d: tenant get %s: %v\noutput: %s", proto.name, idx, id, err, out)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

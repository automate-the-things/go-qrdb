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

// audit_home_cluster_test.go proves where an isolated tenant's replicated
// audit trail lives (docs/audit/architecture.md#cluster-wide-replicated-trail):
// in the tenant's home group, behind the tenant's own barrier.
//
//   - TestAuditHome_Cluster_IsolatedTenantTrail runs three real qrdbd nodes and
//     the real qrdb CLI: a barrier and a raft tenant's trail reads and verifies
//     from every node, before and after a full restart, and is refused on every
//     node once the tenant's barrier is sealed.
//   - TestAuditHome_SystemStoreHoldsNoTrail reads what the system shard holds
//     under such tenants' ids, which no daemon surface does.
package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	auditHomePassphrase = "audit-home-integration-secret"
	auditHomeWindow     = 60 * time.Second
)

// auditHomeTenant is one isolated tenant and the identities that read its
// trail and seal its barrier.
type auditHomeTenant struct {
	id string
	// certPath and keyPath are the auditor's, for the CLI.
	certPath, keyPath string
	// owner administers the tenant's barrier.
	owner *http.Client
}

// writeAuditHomeConfig writes one node's config, with a volume pool of its own
// and default entitlements that let a tenant be barrier- or raft-isolated and
// keep a replicated trail.
func writeAuditHomeConfig(t *testing.T, peerAdminURLs map[string]string) string {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, `seal:
  enabled: true
  strategy: passphrase
storage:
  volume_pools:
    - name: default
      path: %q
tenant:
  default_entitlements:
    allowed_isolation_modes: [prefix, barrier, raft]
    allow_dedicated_raft: true
    allow_dedicated_wal: true
    allow_system_managed_barrier: true
    allow_replicated_audit: true
    allowed_volume_pools: [default]
  default_quotas:
    max_databases: -1
    max_raft_groups: -1
    max_replicas_per_group: -1
    max_total_replicas: -1
    max_dedicated_wal_groups: -1
auth:
  peer_admin_urls:
`, t.TempDir())
	for raftAddr, adminURL := range peerAdminURLs {
		fmt.Fprintf(&b, "    - raft_addr: %q\n      admin_url: %q\n", raftAddr, adminURL)
	}
	path := filepath.Join(t.TempDir(), "qrdbd.yaml")
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatalf("writeAuditHomeConfig: %v", err)
	}
	return path
}

// onboardAuditHomeTenant creates a tenant of isolation with a system-managed
// barrier, and an auditor inside it. A create the cluster undid retires its
// id, so every attempt names a fresh one.
func onboardAuditHomeTenant(t *testing.T, ca *testCA, sysClient *http.Client, leaderPort int, adminPorts []int, isolation tenant.IsolationType) auditHomeTenant {
	t.Helper()
	var tn auditHomeTenant
	var keyPEM, body []byte
	var status, attempt int
	pollUntil(tenantCreateWindow, 500*time.Millisecond, func() bool {
		attempt++
		tn.id = fmt.Sprintf("aud-%s-%d", isolation, attempt)
		key, csrPEM, err := certtest.NewCSR(tn.id + "-admin")
		if err != nil {
			t.Fatalf("NewCSR: %v", err)
		}
		keyPEM = key
		body, status = iraftAPIPost(t, tenantCreateClient(sysClient), fmt.Sprintf("https://127.0.0.1:%d/v1/tenants", leaderPort),
			map[string]any{
				"id":                  tn.id,
				"name":                "Audit " + tn.id,
				"isolation_type":      string(isolation),
				"barrier_auto_unseal": true,
				"admin_username":      tn.id + "-admin",
				"admin_csr_pem":       string(csrPEM),
			})
		return status != http.StatusServiceUnavailable
	})
	if status != http.StatusCreated && status != http.StatusOK {
		t.Fatalf("create tenant %s: status %d, body: %s", tn.id, status, body)
	}

	admin := raftTenantAdminClient(t, ca, keyPEM, body)
	for _, port := range adminPorts {
		waitForNodeToTrustClient(t, admin, port, tenantAdminCompletionWindow)
	}
	// audit:verify_replicated is the SO's, so the provisioner holds SO too.
	tn.owner = seatTenantProvisioner(t, ca, leaderPort, tn.id, admin, true)

	roleBody, roleStatus := postRetryingRetryable(t, tn.owner, fmt.Sprintf("https://127.0.0.1:%d/roles", leaderPort),
		retryableCreateWindow, map[string]any{
			"name":        "home-trail-reader",
			"tenant_id":   tn.id,
			"permissions": []string{"audit:query", "audit:verify_replicated"},
		})
	var role struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(roleBody, &role); err != nil || role.ID == "" {
		t.Fatalf("create role in %s: status %d, err %v, body: %s", tn.id, roleStatus, err, roleBody)
	}
	// generateClientCertForTenant mints CN=admin, so the user it binds to is
	// named admin.
	tn.certPath, tn.keyPath = ca.generateClientCertForTenant(t, tn.id)
	createBoundUser(t, tn.owner, leaderPort, map[string]any{
		"username": "admin", "email": "auditor@" + tn.id + ".example.com", "tenant_id": tn.id, "role_ids": []string{role.ID},
	}, tn.certPath)
	return tn
}

// assertAuditHomeTrail fails unless every node returns the tenant's onboarding
// record from the replicated trail and verifies the chain.
func assertAuditHomeTrail(t *testing.T, cli string, ca *testCA, adminPorts []int, tn auditHomeTenant, when string) {
	t.Helper()
	for i, port := range adminPorts {
		conn := restConnArgs(ca, tn.certPath, tn.keyPath, port)
		var out string
		var err error
		if !pollUntil(auditHomeWindow, 250*time.Millisecond, func() bool {
			out, err = runQRDB(t, cli, conn, "--output", "json", "audit", "query", "--replicated", "--action", service.ActionTenantOnboard)
			var page transport.AuditPage
			if err != nil || json.Unmarshal([]byte(out), &page) != nil {
				return false
			}
			for _, ev := range page.Events {
				if ev.Outcome == "success" && ev.TenantID == tn.id {
					return true
				}
			}
			return false
		}) {
			t.Fatalf("[%s] node %d: %s's trail lacks its onboarding record: %v, output: %s", when, i+1, tn.id, err, out)
		}
		var res transport.ChainContinuityResult
		if !pollUntil(auditHomeWindow, 250*time.Millisecond, func() bool {
			out, err = runQRDB(t, cli, conn, "--output", "json", "audit", "verify", "--replicated")
			return err == nil && json.Unmarshal([]byte(out), &res) == nil
		}) {
			t.Fatalf("[%s] node %d: verify %s: %v, output: %s", when, i+1, tn.id, err, out)
		}
		if !res.Verified {
			t.Fatalf("[%s] node %d: %s's chain does not verify: %s", when, i+1, tn.id, out)
		}
	}
}

func TestAuditHome_Cluster_IsolatedTenantTrail(t *testing.T) {
	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	ca := generateTestCA(t)

	const nodeCount = 3
	raftPorts := allocatePorts(t, nodeCount)
	adminPorts := allocateTCPPorts(t, nodeCount)
	grpcPorts := allocateTCPPorts(t, nodeCount)
	certPaths, keyPaths := make([]string, nodeCount), make([]string, nodeCount)
	dataDirs := make([]string, nodeCount)
	peerAdminURLs := make(map[string]string, nodeCount)
	for i := range nodeCount {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[i])
		certPaths[i], keyPaths[i] = ca.generateNodeCertWithSPIFFE(t, raftAddr, iraftTrustDomain)
		peerAdminURLs[raftAddr] = fmt.Sprintf("https://127.0.0.1:%d", adminPorts[i])
		dataDirs[i] = t.TempDir()
	}
	cfgPaths := make([]string, nodeCount)
	for i := range nodeCount {
		cfgPaths[i] = writeAuditHomeConfig(t, peerAdminURLs)
	}

	cmds := make([]*exec.Cmd, nodeCount)
	logs := make([]*nodeLog, nodeCount)
	start := func(run string) {
		for i := range nodeCount {
			logs[i] = &nodeLog{}
			cmds[i] = startNode(t, bin, []string{
				"start",
				"--config", cfgPaths[i],
				"--listen", fmt.Sprintf("0.0.0.0:%d", raftPorts[i]),
				"--raft-address", fmt.Sprintf("127.0.0.1:%d", raftPorts[i]),
				"--data-dir", dataDirs[i],
				"--sm", "pebble",
				"--discovery", "static",
				"--peers", buildPeersFlag(raftPorts),
				"--member-identities", memberIdentitiesFlag(t, certPaths),
				"--shard-id", "1",
				"--replica-id", fmt.Sprintf("%d", i+1),
				"--admin-port", fmt.Sprintf("%d", adminPorts[i]),
				"--grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
				"--cluster-trust-domain", iraftTrustDomain,
				"--tls-ca-file", ca.CertPath,
				"--tls-cert-file", certPaths[i],
				"--tls-key-file", keyPaths[i],
			}, fmt.Sprintf("[node%d-%s] ", i+1, run), logs[i])
		}
	}
	// open brings every node's system barrier up with openBarrier and returns
	// the leader's admin port.
	open := func(openBarrier func(port int)) int {
		var wg sync.WaitGroup
		for _, port := range adminPorts {
			wg.Go(func() {
				waitForBarrierStatusReachable(t, ca, port, 90*time.Second)
				openBarrier(port)
			})
		}
		wg.Wait()
		for i, dir := range dataDirs {
			waitForHealthy(t, dir, 60*time.Second)
			waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
		}
		leaderPort := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)
		warmupWrite(t, ca, leaderPort, 15*time.Second)
		return leaderPort
	}

	start("R1")
	leaderPort := open(func(port int) { initAndUnsealBarrier(t, ca, port, auditHomePassphrase) })
	waitForFeatureActive(t, logs, featuregate.AuditAppend, 12*featuregate.DefaultRefreshInterval)
	waitForRaftTenantFeatures(t, logs)

	sysClient := mtlsHTTPClient(t, ca, 30*time.Second)
	createVolumePoolREST(t, sysClient, leaderPort, "default")
	tenants := []auditHomeTenant{
		onboardAuditHomeTenant(t, ca, sysClient, leaderPort, adminPorts, tenant.IsolationBarrier),
		onboardAuditHomeTenant(t, ca, sysClient, leaderPort, adminPorts, tenant.IsolationRaft),
	}
	for _, tn := range tenants {
		assertAuditHomeTrail(t, cli, ca, adminPorts, tn, "before restart")
	}

	for i := range nodeCount {
		stopNode(t, cmds[i], 30*time.Second)
	}
	start("R2")
	open(func(port int) {
		body, status := iraftAPIPost(t, mtlsHTTPClient(t, ca, 30*time.Second),
			fmt.Sprintf("https://127.0.0.1:%d/v1/barrier/unseal", port), map[string]any{"secret": []byte(auditHomePassphrase)})
		if status != http.StatusNoContent && status != http.StatusOK {
			t.Errorf("unseal on port %d: status %d, body: %s", port, status, body)
		}
	})
	for _, tn := range tenants {
		assertAuditHomeTrail(t, cli, ca, adminPorts, tn, "after restart")
	}

	// A sealed barrier takes the trail with it, on every node. The auditor's
	// account is in the same home, so authentication meets the seal first; the
	// route's own refusal is TestHomeAuditResolver_FailsClosedWithoutAHome.
	for _, tn := range tenants {
		if body, status := postRetryingRetryable(t, tn.owner,
			fmt.Sprintf("https://127.0.0.1:%d/v1/tenants/%s/barrier/seal", adminPorts[0], tn.id),
			retryableCreateWindow, map[string]any{}); status != http.StatusOK && status != http.StatusNoContent {
			t.Fatalf("seal %s: status %d, body: %s", tn.id, status, body)
		}
		for i, port := range adminPorts {
			var out string
			var err error
			if !pollUntil(auditHomeWindow, 250*time.Millisecond, func() bool {
				out, err = runQRDB(t, cli, restConnArgs(ca, tn.certPath, tn.keyPath, port),
					"--output", "json", "audit", "query", "--replicated", "--action", service.ActionTenantOnboard)
				return err != nil && strings.Contains(out, "sealed")
			}) {
				t.Fatalf("node %d: the sealed tenant %s's trail was not refused as sealed: %v, output: %s", i+1, tn.id, err, out)
			}
			t.Logf("node %d refused %s: %v, output: %s", i+1, tn.id, err, out)
		}
	}
}

// TestAuditHome_SystemStoreHoldsNoTrail reads the system shard's trail under
// an isolated tenant's id. An id with no tenant record routes to the system
// shard, so once the tenant is deleted a query by its id answers from there.
func TestAuditHome_SystemStoreHoldsNoTrail(t *testing.T) {
	ctx := context.Background()
	cfg := homeNodeConfig(t)
	cfg.Seal.Strategy = string(seal.StrategyPassphrase)
	addr := fmt.Sprintf("127.0.0.1:%d", allocatePorts(t, 1)[0])
	cfg.Raft.ReplicaID = 1
	cfg.Raft.RaftAddress = addr
	cfg.Raft.ListenAddress = addr
	n := openHomeNode(t, homeNodeMode{
		name:       "raft",
		raft:       true,
		passphrase: auditHomePassphrase,
		open: func(ctx context.Context, cfg *qrdbconfig.Config) (*qrdbnode.Node, error) {
			opts := append(homeNodeOptions(), qrdbnode.WithDefaultTenantEntitlements(&quota.Entitlements{
				AllowedIsolationModes:     []string{quota.IsolationModePrefix, quota.IsolationModeBarrier, quota.IsolationModeRaft},
				AllowDedicatedRaft:        true,
				AllowDedicatedWAL:         true,
				AllowSystemManagedBarrier: true,
				AllowedVolumePools:        []string{"default"},
				AllowReplicatedAudit:      true,
			}))
			return qrdbnode.NewClusteredNode(ctx, cfg, map[uint64]string{1: addr}, nil, opts...)
		},
	}, cfg)
	pools, ok := n.BarrierRegistry().VolumeService()
	if !ok {
		t.Fatal("the node attached no volume catalog")
	}
	if _, err := pools.CreatePool(ctx, volume.CreatePoolRequest{Name: "default"}); err != nil {
		t.Fatalf("CreatePool: %v", err)
	}
	trail := n.Services().ReplicatedAudit
	// emit appends one event under id, once the group it routes to has
	// activated the audit opcode.
	emit := func(id, action string) {
		t.Helper()
		var err error
		if !pollUntil(auditHomeWindow, 250*time.Millisecond, func() bool {
			err = trail.Emit(ctx, audit.AuditEvent{TenantID: id, Resource: "probe", Action: action, Outcome: audit.OutcomeSuccess})
			return err == nil
		}) {
			t.Fatalf("emit %s for %s: %v", action, id, err)
		}
	}
	// assertTrail fails unless a query by id answers exactly the want actions.
	assertTrail := func(id, when string, want ...string) {
		t.Helper()
		page, err := trail.Query(ctx, audit.Filter{TenantID: id})
		if err != nil {
			t.Fatalf("query %s %s: %v", id, when, err)
		}
		var got []string
		for _, ev := range page.Events {
			if ev.Resource == "probe" {
				got = append(got, ev.Action)
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("%s %s: trail holds %q, want %q", id, when, got, want)
		}
	}

	const early, own = "before.create", "while.registered"
	for _, tc := range []struct {
		isolation tenant.IsolationType
		// registered is the tenant's own trail; system is what the system
		// shard holds under its id.
		registered, system []string
	}{
		// The control: a shared tenant's trail is in the system shard, found
		// by the probe the isolated tenants' own events must escape.
		{tenant.IsolationPrefix, []string{early, own}, []string{early, own}},
		{tenant.IsolationBarrier, []string{own}, []string{early}},
		{tenant.IsolationRaft, []string{own}, []string{early}},
	} {
		id := "probe-" + string(tc.isolation)
		emit(id, early)
		onboardHomeTenant(t, n, id, tc.isolation)
		emit(id, own)
		assertTrail(id, "while registered", tc.registered...)
		if err := n.Services().Tenant.DeleteTenant(ctx, id); err != nil {
			t.Fatalf("DeleteTenant(%s): %v", id, err)
		}
		assertTrail(id, "in the system shard", tc.system...)
	}
}

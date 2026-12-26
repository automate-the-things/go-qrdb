//go:build integration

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

package integration_test

// role_fields_raft_test.go proves a role's descriptive fields (attributes,
// display name, description, metadata) on a real three-node cluster: written
// through one node and read through the others, kept when every group's leader
// changes and every node restarts, for a tenant that shares the system group
// and for one with a home group of its own, and read by no other tenant.

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// roleFieldsWindow bounds each wait for a node to answer as expected: an
// election, a barrier opening and a replica catching up all fit in it.
const roleFieldsWindow = 90 * time.Second

// roleFieldsRole is the part of the server's role answer this test compares.
type roleFieldsRole struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	TenantID    string            `json:"tenant_id"`
	Attributes  map[string]string `json:"attributes"`
	DisplayName string            `json:"display_name"`
	Description string            `json:"description"`
	Metadata    map[string]string `json:"metadata"`
}

func (r roleFieldsRole) equal(o roleFieldsRole) bool {
	return r.ID == o.ID && r.Name == o.Name && r.TenantID == o.TenantID &&
		r.DisplayName == o.DisplayName && r.Description == o.Description &&
		maps.Equal(r.Attributes, o.Attributes) && maps.Equal(r.Metadata, o.Metadata)
}

// roleFieldsTenant is one tenant, the client that manages its roles, and the
// role the cluster must hold for it.
type roleFieldsTenant struct {
	id     string
	client *http.Client
	want   roleFieldsRole
}

// onboardRoleFieldsTenant creates a tenant of isolation with an admin and a
// Security Officer, and returns it with the officer's client: under strict
// separation of duties, which a FIPS build always enforces, only the tenant's
// own Security Officer creates and updates its roles.
func onboardRoleFieldsTenant(t *testing.T, c *iraftCluster, id string, isolation tenant.IsolationType) *roleFieldsTenant {
	t.Helper()
	_, adminCSR, err := certtest.NewCSR(id + "-admin")
	if err != nil {
		t.Fatalf("NewCSR: %v", err)
	}
	soKey, soCSR, err := certtest.NewCSR(id + "-so")
	if err != nil {
		t.Fatalf("NewCSR: %v", err)
	}
	req := map[string]any{
		"id":             id,
		"name":           "Role fields " + id,
		"isolation_type": string(isolation),
		"admin_username": id + "-admin",
		"admin_csr_pem":  string(adminCSR),
		"so_username":    id + "-so",
		"so_csr_pem":     string(soCSR),
		"so_pin":         "so-pin-1234",
	}
	if isolation == tenant.IsolationRaft {
		req["barrier_auto_unseal"] = true
	}
	body, status := postRetryingRetryable(t, tenantCreateClient(c.sysClient),
		fmt.Sprintf("https://127.0.0.1:%d/v1/tenants", c.leaderPort), tenantCreateWindow, req)
	if status != http.StatusCreated && status != http.StatusOK {
		t.Fatalf("create %s tenant %s: status %d, body: %s", isolation, id, status, body)
	}
	var created struct {
		SO struct {
			CertPEM string `json:"cert_pem"`
		} `json:"so"`
	}
	if err := json.Unmarshal(body, &created); err != nil || created.SO.CertPEM == "" {
		t.Fatalf("create %s tenant %s: no Security Officer certificate: err %v, body: %s", isolation, id, err, body)
	}
	cert, err := tls.X509KeyPair([]byte(created.SO.CertPEM), soKey)
	if err != nil {
		t.Fatalf("Security Officer key pair of %s: %v", id, err)
	}
	so := qrdbdharness.HTTPSClient(c.ca.Pool, &cert, 15*time.Second)
	// The account behind the certificate is completed just after the create
	// answers, and each node learns of it in its own time.
	for _, port := range c.adminPorts {
		var status int
		var body []byte
		if !pollUntil(tenantAdminCompletionWindow, 250*time.Millisecond, func() bool {
			body, status = roleFieldsCall(t, so, http.MethodGet, fmt.Sprintf("https://127.0.0.1:%d/roles/list", port), nil)
			return status == http.StatusOK
		}) {
			t.Fatalf("the Security Officer of %s is not accepted on port %d: status %d, body: %s", id, port, status, body)
		}
	}
	return &roleFieldsTenant{id: id, client: so}
}

// roleFieldsCall sends one request and returns status 0 when it got no answer.
func roleFieldsCall(t *testing.T, client *http.Client, method, rawURL string, body any) ([]byte, int) {
	t.Helper()
	var payload io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal %s %s: %v", method, rawURL, err)
		}
		payload = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, rawURL, payload)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Logf("%s %s: %v (trying again)", method, rawURL, err)
		return nil, 0
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Logf("%s %s: read the answer: %v (trying again)", method, rawURL, err)
		return nil, 0
	}
	return out, resp.StatusCode
}

// settledCall is roleFieldsCall repeated while the answer is the server's
// typed "retry" or no answer at all.
func settledCall(t *testing.T, client *http.Client, method, rawURL string, body any) ([]byte, int) {
	t.Helper()
	var out []byte
	var status int
	pollUntil(roleFieldsWindow, 250*time.Millisecond, func() bool {
		out, status = roleFieldsCall(t, client, method, rawURL, body)
		return status != 0 && !retryableStatus(status)
	})
	return out, status
}

// create creates tn's role with every field set, through the node on port.
func (tn *roleFieldsTenant) create(t *testing.T, port int) {
	t.Helper()
	tn.want = roleFieldsRole{
		Name:        "reader",
		TenantID:    tn.id,
		Attributes:  map[string]string{"Expr": "a=b, c", "clearance": tn.id + "-attribute"},
		DisplayName: "  " + tn.id + " Läser  ",
		Description: tn.id + "-description\nsecond line",
		Metadata:    map[string]string{"owner": tn.id + "-metadata", "empty": ""},
	}
	body, status := postRetryingRetryable(t, tn.client, fmt.Sprintf("https://127.0.0.1:%d/roles", port), retryableCreateWindow,
		map[string]any{
			"name": tn.want.Name, "tenant_id": tn.id, "permissions": []string{"roles:read"},
			"attributes": tn.want.Attributes, "display_name": tn.want.DisplayName,
			"description": tn.want.Description, "metadata": tn.want.Metadata,
		})
	var created roleFieldsRole
	if err := json.Unmarshal(body, &created); err != nil || created.ID == "" {
		t.Fatalf("create role in %s: status %d, err %v, body: %s", tn.id, status, err, body)
	}
	tn.want.ID = created.ID
	if !created.equal(tn.want) {
		t.Fatalf("create in %s answered %+v, want %+v", tn.id, created, tn.want)
	}
}

// update sends patch through the node on port and records in tn.want what
// edit says it changes.
func (tn *roleFieldsTenant) update(t *testing.T, port int, patch map[string]any, edit func(*roleFieldsRole)) {
	t.Helper()
	edit(&tn.want)
	body, status := settledCall(t, tn.client, http.MethodPut, fmt.Sprintf("https://127.0.0.1:%d/roles/%s", port, tn.want.ID), patch)
	var updated roleFieldsRole
	if err := json.Unmarshal(body, &updated); err != nil || status != http.StatusOK {
		t.Fatalf("update role in %s through port %d: status %d, err %v, body: %s", tn.id, port, status, err, body)
	}
	if !updated.equal(tn.want) {
		t.Fatalf("update in %s answered %+v, want %+v", tn.id, updated, tn.want)
	}
}

// readPaths are the three reads of tn's role: by ID, by name and in the list.
func (tn *roleFieldsTenant) readPaths() []string {
	byName := url.Values{"tenant_id": {tn.id}, "name": {tn.want.Name}}
	list := url.Values{"tenantID": {tn.id}}
	return []string{"/roles/" + tn.want.ID, "/roles/by-name?" + byName.Encode(), "/roles/list?" + list.Encode()}
}

// assertReadable waits until every node on ports answers every read of tn's
// role with the fields as last written.
func (tn *roleFieldsTenant) assertReadable(t *testing.T, ports []int, when string) {
	t.Helper()
	for _, port := range ports {
		for _, path := range tn.readPaths() {
			var body []byte
			var status int
			if !pollUntil(roleFieldsWindow, 250*time.Millisecond, func() bool {
				body, status = roleFieldsCall(t, tn.client, http.MethodGet, fmt.Sprintf("https://127.0.0.1:%d%s", port, path), nil)
				if status != http.StatusOK {
					return false
				}
				if !strings.HasPrefix(path, "/roles/list") {
					var got roleFieldsRole
					return json.Unmarshal(body, &got) == nil && got.equal(tn.want)
				}
				var page struct {
					Roles []roleFieldsRole `json:"roles"`
				}
				return json.Unmarshal(body, &page) == nil && slices.ContainsFunc(page.Roles, tn.want.equal)
			}) {
				t.Fatalf("[%s] GET %s through port %d: status %d, body: %s, want %+v", when, path, port, status, body, tn.want)
			}
		}
	}
}

// assertHiddenFrom checks that every node on ports refuses other every read of
// tn's role, and that no refusal carries a value of it. tn's own reads of the
// same paths succeed (assertReadable), so a refusal is about the caller.
func (tn *roleFieldsTenant) assertHiddenFrom(t *testing.T, other *roleFieldsTenant, ports []int, when string) {
	t.Helper()
	for _, port := range ports {
		for _, path := range tn.readPaths() {
			body, status := settledCall(t, other.client, http.MethodGet, fmt.Sprintf("https://127.0.0.1:%d%s", port, path), nil)
			if status != http.StatusForbidden && status != http.StatusNotFound {
				t.Errorf("[%s] %s reads %s of %s through port %d: status %d, want 403 or 404, body: %s", when, other.id, path, tn.id, port, status, body)
			}
			for _, value := range []string{"-attribute", "-description", "-metadata", "Läser"} {
				if bytes.Contains(body, []byte(value)) {
					t.Errorf("[%s] the refusal of %s to %s through port %d carries a field of the role: %s", when, path, other.id, port, body)
				}
			}
		}
	}
}

// roleFieldsShards returns the IDs of the Raft groups the node on port runs.
func roleFieldsShards(t *testing.T, c *iraftCluster, port int) []uint64 {
	t.Helper()
	status, diag := httpStatusRaw(t, c.sysClient, port)
	if diag != "" {
		t.Fatalf("status of port %d: %s", port, diag)
	}
	shards, _ := status["shards"].([]any)
	var ids []uint64
	for _, s := range shards {
		entry, _ := s.(map[string]any)
		if id, ok := entry["shard_id"].(float64); ok {
			ids = append(ids, uint64(id))
		}
	}
	return ids
}

// restart starts node i again on its data directory and opens its barrier.
func (c *iraftCluster) restart(t *testing.T, bin string, i int) {
	t.Helper()
	cmd := spawnNode(t, bin, c.args(t, i), &logWriter{t: t, prefix: fmt.Sprintf("[node%d-R2] ", i+1)})
	c.cmds[i] = cmd
	t.Cleanup(func() { killNode(t, cmd) })

	port := c.adminPorts[i]
	waitForBarrierStatusReachable(t, c.ca, port, 90*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), barrierBootTimeout)
	defer cancel()
	if err := unsealInitializedBarrier(ctx, mtlsHTTPClient(t, c.ca, barrierBootTimeout), mtlsHTTPClient(t, c.ca, 5*time.Second),
		port, []byte(iraftBarrierPassphrase)); err != nil {
		t.Fatalf("unseal node %d after its restart: %v", i+1, err)
	}
	waitForHealthy(t, c.dataDirs[i], 60*time.Second)
	waitForAdmin(t, c.ca.Pool, port, 90*time.Second)
}

// TestIntegration_RoleFields_Raft writes a role's fields through one node of a
// three-node cluster and reads them through the others, for a shared tenant
// and an isolated one, then stops and restarts every node in turn, so that
// both tenants' groups change leader and every replica reopens its data.
func TestIntegration_RoleFields_Raft(t *testing.T) {
	bin := buildBinary(t)
	c := startIsolationRaftCluster(t, []string{bin, bin, bin})

	systemShards := roleFieldsShards(t, c, c.leaderPort)
	shared := onboardRoleFieldsTenant(t, c, "rf-shared", tenant.IsolationPrefix)
	if got := roleFieldsShards(t, c, c.leaderPort); len(got) != len(systemShards) {
		t.Fatalf("the shared tenant has a group of its own: %v, before it %v", got, systemShards)
	}
	isolated := onboardRoleFieldsTenant(t, c, "rf-isolated", tenant.IsolationRaft)
	shards := roleFieldsShards(t, c, c.leaderPort)
	if len(shards) <= len(systemShards) {
		t.Fatalf("the isolated tenant has no group of its own: %v", shards)
	}
	tenants := []*roleFieldsTenant{shared, isolated}

	assertAll := func(ports []int, when string) {
		t.Helper()
		for _, tn := range tenants {
			tn.assertReadable(t, ports, when)
		}
		shared.assertHiddenFrom(t, isolated, ports, when)
		isolated.assertHiddenFrom(t, shared, ports, when)
	}
	portsWithout := func(i int) []int {
		return slices.Delete(slices.Clone(c.adminPorts), i, i+1)
	}

	// Created through the first node and updated through the second: each is
	// read through the other two.
	for _, tn := range tenants {
		tn.create(t, c.adminPorts[0])
	}
	assertAll(portsWithout(0), "after the create")
	for _, tn := range tenants {
		description := tn.id + "-description of node 2"
		tn.update(t, c.adminPorts[1], map[string]any{"description": description, "metadata": map[string]string{}},
			func(r *roleFieldsRole) { r.Description, r.Metadata = description, nil })
	}
	assertAll(portsWithout(1), "after the update")

	// Stop and restart every node, the system group's leader first. A group
	// whose leader stops elects another one among the survivors.
	first := slices.Index(c.adminPorts, waitForShardLeader(t, c.ca, c.adminPorts, 1, roleFieldsWindow))
	changed := make(map[uint64]bool, len(shards))
	for n := range c.adminPorts {
		i := (first + n) % len(c.adminPorts)
		survivors := portsWithout(i)
		var led []uint64
		for _, id := range shards {
			if waitForShardLeader(t, c.ca, c.adminPorts, id, roleFieldsWindow) == c.adminPorts[i] {
				led = append(led, id)
			}
		}

		stopNode(t, c.cmds[i], 30*time.Second)
		for _, id := range led {
			leader := waitForShardLeader(t, c.ca, survivors, id, roleFieldsWindow)
			t.Logf("group %d moved its leader from port %d to port %d", id, c.adminPorts[i], leader)
			changed[id] = true
		}
		assertAll(survivors, fmt.Sprintf("node %d stopped", i+1))

		// Written while node i is down, so it can only learn it after its
		// restart.
		for _, tn := range tenants {
			owner := fmt.Sprintf("%s-metadata without node %d", tn.id, i+1)
			tn.update(t, survivors[0], map[string]any{"metadata": map[string]string{"owner": owner}},
				func(r *roleFieldsRole) { r.Metadata = map[string]string{"owner": owner} })
		}
		c.restart(t, bin, i)
		assertAll(c.adminPorts, fmt.Sprintf("node %d restarted", i+1))
	}
	for _, id := range shards {
		if !changed[id] {
			t.Errorf("group %d never changed its leader", id)
		}
	}
}

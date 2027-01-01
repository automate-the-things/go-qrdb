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

// abac_policy_cli_test.go drives the whole `qrdb abac policy` command tree
// (create, get, list, update, delete) through the real client CLI binary
// (cmd/qrdb/abac_policy.go), against every transport (REST, gRPC, QUIC, MCP,
// Unix), using the shared startMultiProtocolNode harness
// (multi_protocol_helpers_test.go). Every document is stored in the
// caller's tenant by the daemon's PolicyService.
package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// abacPolicyCLIJSON mirrors the fields of abac.Policy the test reads.
type abacPolicyCLIJSON struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name     string    `json:"name"`
		Tenant   string    `json:"tenant"`
		Priority int       `json:"priority"`
		Created  time.Time `json:"created"`
		Updated  time.Time `json:"updated"`
	} `json:"metadata"`
	Spec struct {
		Enabled *bool `json:"enabled"`
		Rules   []struct {
			Name string `json:"name"`
			When []struct {
				Expression string `json:"expression"`
			} `json:"when"`
			Unless []struct {
				Expression string `json:"expression"`
			} `json:"unless"`
		} `json:"rules"`
	} `json:"spec"`
}

// abacPolicyPageCLIJSON is the page `abac policy list --output json` prints.
type abacPolicyPageCLIJSON struct {
	Policies      []abacPolicyCLIJSON `json:"policies"`
	NextPageToken string              `json:"next_page_token"`
	Total         int64               `json:"total"`
}

// abacPolicyCLIDocument is a policy document with no metadata.tenant: the
// daemon stores it in the caller's tenant.
func abacPolicyCLIDocument(name, enabled string) string {
	return `apiVersion: abac.qrdb.io/v1
kind: Policy
metadata:
  name: ` + name + `
  priority: 10
spec:
  enabled: ` + enabled + `
  subjects:
    roles: [auditor]
  rules:
    - name: deny-secrets
      effect: deny
      actions: [read]
      resources: ["/secrets/**"]
      when:
        - expression: 'subject.department == "finance"'
`
}

// TestABACPolicy_CLI_PerProtocol drives the stored-policy lifecycle --
// create, get, update (Created survives, Enabled flips), list, delete --
// and its refusals (a duplicate name, a missing policy, naming another
// tenant) through the CLI binary against every transport sharing one
// multiProtoNode.
func TestABACPolicy_CLI_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			testABACPolicyLifecycleOverProtocol(t, node, proto)
		})
	}
}

func testABACPolicyLifecycleOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()

	name := "cli-" + proto.name
	dir := t.TempDir()
	enabledDoc := filepath.Join(dir, "enabled.yaml")
	disabledDoc := filepath.Join(dir, "disabled.yaml")
	if err := os.WriteFile(enabledDoc, []byte(abacPolicyCLIDocument(name, "true")), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(disabledDoc, []byte(abacPolicyCLIDocument(name, "false")), 0o600); err != nil {
		t.Fatal(err)
	}
	decode := func(op, out string) abacPolicyCLIJSON {
		t.Helper()
		var p abacPolicyCLIJSON
		if err := json.Unmarshal([]byte(out), &p); err != nil {
			t.Fatalf("[%s] decode abac policy %s JSON: %v\noutput: %s", proto.name, op, err, out)
		}
		return p
	}

	// --- create --------------------------------------------------------------
	out, err := runCLIProto(t, node, proto, "--output", "json", "abac", "policy", "create", "--file", enabledDoc)
	if err != nil {
		t.Fatalf("[%s] abac policy create: %v\noutput: %s", proto.name, err, out)
	}
	created := decode("create", out)
	if created.Metadata.Name != name || created.Metadata.Tenant == "" || created.Metadata.Created.IsZero() {
		t.Fatalf("[%s] created = %+v, want the name, the caller's tenant and a creation time", proto.name, created.Metadata)
	}

	// --- get -----------------------------------------------------------------
	out, err = runCLIProto(t, node, proto, "--output", "json", "abac", "policy", "get", name)
	if err != nil {
		t.Fatalf("[%s] abac policy get: %v\noutput: %s", proto.name, err, out)
	}
	got := decode("get", out)
	if len(got.Spec.Rules) != 1 || len(got.Spec.Rules[0].When) != 1 || got.Metadata.Priority != 10 {
		t.Fatalf("[%s] get = %+v, want the stored document", proto.name, got)
	}
	out, err = runCLIProto(t, node, proto, "--output", "yaml", "abac", "policy", "get", name)
	if err != nil || !strings.Contains(out, "name: "+name) {
		t.Fatalf("[%s] abac policy get (yaml): %v\noutput: %s", proto.name, err, out)
	}
	out, err = runCLIProto(t, node, proto, "abac", "policy", "get", name)
	if err != nil || !strings.Contains(out, "ENABLED") || !strings.Contains(out, name) {
		t.Fatalf("[%s] abac policy get (table): %v\noutput: %s", proto.name, err, out)
	}

	// --- update, --tenant naming the caller's own tenant ---------------------
	tenant := created.Metadata.Tenant
	out, err = runCLIProto(t, node, proto, "--output", "json", "abac", "policy", "update", "--tenant", tenant, "-f", disabledDoc)
	if err != nil {
		t.Fatalf("[%s] abac policy update: %v\noutput: %s", proto.name, err, out)
	}
	updated := decode("update", out)
	if updated.Spec.Enabled == nil || *updated.Spec.Enabled || !updated.Metadata.Created.Equal(created.Metadata.Created) {
		t.Fatalf("[%s] updated = %+v, want enabled false and the original creation time", proto.name, updated)
	}

	// --- list ----------------------------------------------------------------
	out, err = runCLIProto(t, node, proto, "--output", "json", "abac", "policy", "list", "--tenant", tenant)
	if err != nil {
		t.Fatalf("[%s] abac policy list: %v\noutput: %s", proto.name, err, out)
	}
	var listed abacPolicyPageCLIJSON
	if jerr := json.Unmarshal([]byte(out), &listed); jerr != nil {
		t.Fatalf("[%s] decode abac policy list JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	found := false
	for _, p := range listed.Policies {
		found = found || p.Metadata.Name == name
	}
	if !found {
		t.Fatalf("[%s] list does not name %s: %s", proto.name, name, out)
	}
	out, err = runCLIProto(t, node, proto, "abac", "policy", "list")
	if err != nil || !strings.Contains(out, name) {
		t.Fatalf("[%s] abac policy list (table): %v\noutput: %s", proto.name, err, out)
	}

	// --- refusals ------------------------------------------------------------
	if out, err = runCLIProto(t, node, proto, "abac", "policy", "create", "--file", enabledDoc); err == nil {
		t.Fatalf("[%s] abac policy create of an existing name should fail, got: %s", proto.name, out)
	}
	if out, err = runCLIProto(t, node, proto, "abac", "policy", "get", name+"-absent"); err == nil {
		t.Fatalf("[%s] abac policy get of a missing policy should fail, got: %s", proto.name, out)
	}
	if out, err = runCLIProto(t, node, proto, "abac", "policy", "list", "--tenant", "abac-cli-foreign-tenant"); err == nil {
		t.Fatalf("[%s] abac policy list naming another tenant should fail, got: %s", proto.name, out)
	}

	// --- delete --------------------------------------------------------------
	out, err = runCLIProto(t, node, proto, "abac", "policy", "delete", "--tenant", tenant, name)
	if err != nil || !strings.Contains(out, "Deleted policy "+name) {
		t.Fatalf("[%s] abac policy delete: %v\noutput: %s", proto.name, err, out)
	}
	if out, err = runCLIProto(t, node, proto, "abac", "policy", "get", name); err == nil {
		t.Fatalf("[%s] abac policy get after delete should fail, got: %s", proto.name, out)
	}
}

// TestABACPolicy_CLI_PagingAndQuota_PerProtocol is the acceptance of the
// policy list's paging and of the max_abac_policies tenant quota, over every
// transport. A tenant's own Admin stores and lists the policies, because the
// quota binds a tenant and not the platform; the system Admin sets the quota.
func TestABACPolicy_CLI_PagingAndQuota_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			testABACPolicyPagingAndQuotaOverProtocol(t, node, proto)
		})
	}
}

func testABACPolicyPagingAndQuotaOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()
	tenantID := fmt.Sprintf("abacpage-%s-%d", proto.name, time.Now().UnixNano())
	conn := tenantAdminConn(t, node, proto, tenantID)
	dir := t.TempDir()

	setQuota := func(limit string) {
		t.Helper()
		if out, err := runCLIProto(t, node, proto,
			"tenant", "update-quotas", tenantID, "--max-abac-policies", limit); err != nil {
			t.Fatalf("[%s] tenant update-quotas --max-abac-policies %s: %v\noutput: %s", proto.name, limit, err, out)
		}
	}
	create := func(name string) (string, error) {
		t.Helper()
		doc := filepath.Join(dir, name+".yaml")
		if err := os.WriteFile(doc, []byte(abacPolicyCLIDocument(name, "true")), 0o600); err != nil {
			t.Fatal(err)
		}
		return runQRDB(t, node.cli, conn, "abac", "policy", "create", "--file", doc)
	}
	mustCreate := func(name string) {
		t.Helper()
		if out, err := create(name); err != nil {
			t.Fatalf("[%s] abac policy create %s: %v\noutput: %s", proto.name, name, err, out)
		}
	}
	list := func(args ...string) abacPolicyPageCLIJSON {
		t.Helper()
		out, err := runQRDB(t, node.cli, conn,
			append([]string{"--output", "json", "abac", "policy", "list"}, args...)...)
		if err != nil {
			t.Fatalf("[%s] abac policy list %v: %v\noutput: %s", proto.name, args, err, out)
		}
		var page abacPolicyPageCLIJSON
		if jerr := json.Unmarshal([]byte(out), &page); jerr != nil {
			t.Fatalf("[%s] decode abac policy list JSON: %v\noutput: %s", proto.name, jerr, out)
		}
		return page
	}
	namesOf := func(page abacPolicyPageCLIJSON) []string {
		names := make([]string, len(page.Policies))
		for i, p := range page.Policies {
			names[i] = p.Metadata.Name
		}
		return names
	}
	wantStored := func(when string, want ...string) {
		t.Helper()
		page := list()
		if got := namesOf(page); !slices.Equal(got, want) || page.Total != int64(len(want)) || page.NextPageToken != "" {
			t.Fatalf("[%s] %s: stored = %v (total %d, next %q), want %v on one page",
				proto.name, when, got, page.Total, page.NextPageToken, want)
		}
	}

	// --- quota: the cap admits three, and the fourth writes nothing ----------
	setQuota("3")
	for _, name := range []string{"p2", "p1", "p3"} {
		mustCreate(name)
	}
	if out, err := create("p4"); err == nil {
		t.Fatalf("[%s] a create beyond max_abac_policies succeeded: %s", proto.name, out)
	} else if !strings.Contains(strings.ToLower(out+err.Error()), "quota") {
		t.Fatalf("[%s] a create beyond max_abac_policies was refused for another reason: %v\noutput: %s", proto.name, err, out)
	}
	requireTypedPolicyQuotaRefusal(t, node, proto, tenantID, "p4", 3)
	wantStored("after the refused create", "p1", "p2", "p3")

	// A delete frees a place.
	if out, err := runQRDB(t, node.cli, conn, "abac", "policy", "delete", "p2"); err != nil {
		t.Fatalf("[%s] abac policy delete p2: %v\noutput: %s", proto.name, err, out)
	}
	mustCreate("p4")
	wantStored("after a delete and a create", "p1", "p3", "p4")

	// -1 is unlimited and 0 the system default; each admits a create the cap
	// of three refuses.
	setQuota("-1")
	mustCreate("p2")
	setQuota("3")
	if out, err := create("p5"); err == nil {
		t.Fatalf("[%s] a create above a lowered max_abac_policies succeeded: %s", proto.name, out)
	}
	setQuota("0")
	mustCreate("p5")

	// --- paging: two full pages and a rest, each policy once -----------------
	want := []string{"p1", "p2", "p3", "p4", "p5"}
	var walked []string
	firstToken, token := "", ""
	for i, size := range []int{2, 2, 1} {
		args := []string{"--page-size", "2"}
		if token != "" {
			args = append(args, "--page-token", token)
		}
		page := list(args...)
		if len(page.Policies) != size || page.Total != int64(len(want)) {
			t.Fatalf("[%s] page %d = %v (total %d), want %d policies of %d",
				proto.name, i+1, namesOf(page), page.Total, size, len(want))
		}
		if last := i == 2; (page.NextPageToken == "") != last {
			t.Fatalf("[%s] page %d next page token = %q, want one on every page but the last", proto.name, i+1, page.NextPageToken)
		}
		walked = append(walked, namesOf(page)...)
		token = page.NextPageToken
		if firstToken == "" {
			firstToken = token
		}
	}
	if !slices.Equal(walked, want) {
		t.Fatalf("[%s] the pages returned %v, want %v", proto.name, walked, want)
	}

	// --- refusals: another tenant's token, a negative page size --------------
	if out, err := runCLIProto(t, node, proto,
		"abac", "policy", "list", "--page-size", "2", "--page-token", firstToken); err == nil {
		t.Fatalf("[%s] the system tenant's list took tenant %s's page token: %s", proto.name, tenantID, out)
	}
	if out, err := runQRDB(t, node.cli, conn, "abac", "policy", "list", "--page-size", "-1"); err == nil {
		t.Fatalf("[%s] a negative page size was served: %s", proto.name, out)
	}
}

// requireTypedPolicyQuotaRefusal creates the policy name through the SDK
// transport of proto, as the admin of a tenant that holds limit policies under
// a quota of limit, and requires the typed quota error.
func requireTypedPolicyQuotaRefusal(t *testing.T, node *multiProtoNode, proto multiProtocol, tenantID, name string, limit int64) {
	t.Helper()
	cred, ok := lookupTenantAdminCred(tenantID)
	if !ok {
		t.Fatalf("[%s] no admin credential for tenant %s", proto.name, tenantID)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := sdkClientForProtocolAs(t, node, proto, cred.certPath, cred.keyPath)
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("[%s] connect: %v", proto.name, err)
	}
	defer func() { _ = client.Close() }()

	_, err := client.ABACPolicies().CreateABACPolicy(ctx, &abac.Policy{
		APIVersion: "abac.qrdb.io/v1",
		Kind:       abac.PolicyKind,
		Metadata:   abac.PolicyMetadata{Name: name},
		Spec: abac.PolicySpec{
			Subjects: abac.SubjectSelector{Roles: []string{"auditor"}},
			Rules: []abac.Rule{{
				Name: "deny-secrets", Effect: abac.EffectDeny, Actions: []string{"read"}, Resources: []string{"/secrets/**"},
			}},
		},
	})
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) {
		t.Fatalf("[%s] a create beyond max_abac_policies = %v (%T), want *quota.ExceededError", proto.name, err, err)
	}
	want := quota.ExceededError{TenantID: tenantID, Resource: quota.ResourceABACPolicies, Current: limit, Limit: limit}
	if *exceeded != want {
		t.Fatalf("[%s] refusal = %+v, want %+v", proto.name, *exceeded, want)
	}
}

// abacObjectOwnerCLIDocument is a stored policy built on the object-owner
// condition subject.owns_resource: an allow rule limited to the owner and a
// deny rule for everyone else (#1651 item 5).
func abacObjectOwnerCLIDocument(name string) string {
	return `apiVersion: abac.qrdb.io/v1
kind: Policy
metadata:
  name: ` + name + `
  priority: 10
spec:
  enabled: true
  subjects:
    any: true
  rules:
    - name: owner-reads
      effect: allow
      actions: [read]
      resources: ["/objects/**"]
      when:
        - expression: 'subject.owns_resource'
    - name: deny-non-owner-delete
      effect: deny
      actions: [delete]
      resources: ["/objects/**"]
      unless:
        - expression: 'subject.owns_resource'
`
}

// TestABACPolicy_CLI_ObjectOwnerCondition_PerProtocol stores a policy using
// the object-owner condition over every transport and reads both of its
// expressions back exactly.
func TestABACPolicy_CLI_ObjectOwnerCondition_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			name := "owner-cli-" + proto.name
			doc := filepath.Join(t.TempDir(), "owner.yaml")
			if err := os.WriteFile(doc, []byte(abacObjectOwnerCLIDocument(name)), 0o600); err != nil {
				t.Fatal(err)
			}

			out, err := runCLIProto(t, node, proto, "--output", "json", "abac", "policy", "create", "--file", doc)
			if err != nil {
				t.Fatalf("[%s] abac policy create: %v\noutput: %s", proto.name, err, out)
			}
			var created abacPolicyCLIJSON
			if err := json.Unmarshal([]byte(out), &created); err != nil {
				t.Fatalf("[%s] decode create JSON: %v\noutput: %s", proto.name, err, out)
			}

			out, err = runCLIProto(t, node, proto, "--output", "json", "abac", "policy", "get", name)
			if err != nil {
				t.Fatalf("[%s] abac policy get: %v\noutput: %s", proto.name, err, out)
			}
			var got abacPolicyCLIJSON
			if err := json.Unmarshal([]byte(out), &got); err != nil {
				t.Fatalf("[%s] decode get JSON: %v\noutput: %s", proto.name, err, out)
			}
			rules := got.Spec.Rules
			if len(rules) != 2 ||
				len(rules[0].When) != 1 || rules[0].When[0].Expression != "subject.owns_resource" ||
				len(rules[1].Unless) != 1 || rules[1].Unless[0].Expression != "subject.owns_resource" {
				t.Fatalf("[%s] get = %+v, want when and unless subject.owns_resource", proto.name, got.Spec)
			}

			out, err = runCLIProto(t, node, proto, "abac", "policy", "delete", "--tenant", created.Metadata.Tenant, name)
			if err != nil || !strings.Contains(out, "Deleted policy "+name) {
				t.Fatalf("[%s] abac policy delete: %v\noutput: %s", proto.name, err, out)
			}
		})
	}
}

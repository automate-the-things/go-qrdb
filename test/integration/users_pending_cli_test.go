// Copyright (c) 2026 Jeremy Hahn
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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// pendingSweepYAML runs the leader's pending-user reaper often enough for a
// one-second TTL to lapse and be swept within the test's deadline.
const pendingSweepYAML = "auth:\n  pending_user_sweep_interval: 200ms\n"

// pendingReapDeadline bounds how long a lapsed pending user may survive: the
// TTL plus a generous number of sweep intervals.
const pendingReapDeadline = 30 * time.Second

type pendingUserCLIJSON struct {
	ID               uint64 `json:"id,string"`
	Lifecycle        string `json:"lifecycle"`
	PendingExpiresAt string `json:"pending_expires_at"`
}

// TestUsers_CLI_PendingTTL_PerProtocol covers the pending lifecycle with a
// TTL on every transport: a pending account is refused, activating it clears
// its expiry and lets it in, and a pending account left past its TTL is
// deleted by the reaper.
func TestUsers_CLI_PendingTTL_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNodeWithConfig(t, "mvcc", pendingSweepYAML)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			testUsersPendingTTLOverProtocol(t, node, proto)
		})
	}
}

func testUsersPendingTTLOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()

	base := fmt.Sprintf("upend-%s-%d", proto.name, time.Now().UnixNano())

	out, err := runCLIProto(t, node, proto, "--output", "json", "roles", "create",
		"--name", base+"-role",
		"--permissions", "users:read",
	)
	if err != nil {
		t.Fatalf("[%s] roles create (fixture): %v\noutput: %s", proto.name, err, out)
	}
	var role roleCLIJSON
	if jerr := json.Unmarshal([]byte(out), &role); jerr != nil {
		t.Fatalf("[%s] decode roles create JSON (fixture): %v\noutput: %s", proto.name, jerr, out)
	}

	createPending := func(username, ttl string) pendingUserCLIJSON {
		t.Helper()
		out, err := runCLIProto(t, node, proto, "--output", "json", "users", "create",
			"--username", username,
			"--email", username+"@example.com",
			"--roles", role.ID,
			"--pending",
			"--pending-ttl", ttl,
		)
		if err != nil {
			t.Fatalf("[%s] users create --pending --pending-ttl %s: %v\noutput: %s", proto.name, ttl, err, out)
		}
		var u pendingUserCLIJSON
		if jerr := json.Unmarshal([]byte(out), &u); jerr != nil || u.ID == 0 {
			t.Fatalf("[%s] decode users create JSON: %v\noutput: %s", proto.name, jerr, out)
		}
		if u.Lifecycle != "pending" {
			t.Fatalf("[%s] created lifecycle = %q, want pending", proto.name, u.Lifecycle)
		}
		if _, perr := time.Parse(time.RFC3339, u.PendingExpiresAt); perr != nil {
			t.Fatalf("[%s] pending_expires_at %q is not RFC 3339: %v", proto.name, u.PendingExpiresAt, perr)
		}
		return u
	}
	get := func(step, userID string) pendingUserCLIJSON {
		t.Helper()
		out, err := runCLIProto(t, node, proto, "--output", "json", "users", "get", userID)
		if err != nil {
			t.Fatalf("[%s] %s: users get: %v\noutput: %s", proto.name, step, err, out)
		}
		var u pendingUserCLIJSON
		if jerr := json.Unmarshal([]byte(out), &u); jerr != nil {
			t.Fatalf("[%s] %s: decode users get JSON: %v\noutput: %s", proto.name, step, jerr, out)
		}
		return u
	}

	// --- pending with a TTL: refused until activated ------------------------
	held := createPending(base, "1h")
	heldID := strconv.FormatUint(held.ID, 10)
	if got := get("read pending", heldID); got.PendingExpiresAt != held.PendingExpiresAt {
		t.Fatalf("[%s] read pending_expires_at = %q, want %q", proto.name, got.PendingExpiresAt, held.PendingExpiresAt)
	}

	admin := mtlsHTTPClient(t, node.ca, 15*time.Second)
	kp := node.ca.issue(t, t.TempDir(), qrdbdharness.WithSubject(base, tenantid.System))
	bindUserCert(t, admin, node.restPort, held.ID, kp.CertPath)
	userConn := tenantCLIArgsForProto(node, proto, kp.CertPath, kp.KeyPath)
	asUser := func() (string, error) {
		return runQRDB(t, node.cli, userConn, "--output", "json", "users", "get", heldID)
	}
	requireRefusedPromptly(t, proto, "request as the pending account", asUser)

	// --- activate: lifecycle active, expiry cleared, requests succeed -------
	if out, err := runCLIProto(t, node, proto, "users", "enable", heldID); err != nil || !strings.Contains(out, "OK") {
		t.Fatalf("[%s] users enable: %v\noutput: %s", proto.name, err, out)
	}
	if got := get("activate", heldID); got.Lifecycle != "active" || got.PendingExpiresAt != "" {
		t.Fatalf("[%s] after enable: lifecycle %q, pending_expires_at %q; want active and none", proto.name, got.Lifecycle, got.PendingExpiresAt)
	}
	if out, err := asUser(); err != nil {
		t.Fatalf("[%s] request as the activated account: %v\noutput: %s", proto.name, err, out)
	}

	// --- a short TTL left to lapse: the reaper deletes the account ----------
	lapsed := createPending(base+"-lapse", "1s")
	lapsedID := strconv.FormatUint(lapsed.ID, 10)
	deadline := time.Now().Add(pendingReapDeadline)
	for {
		out, err := runCLIProto(t, node, proto, "--output", "json", "users", "get", lapsedID)
		if err != nil {
			if !strings.Contains(strings.ToLower(out), "not found") {
				t.Fatalf("[%s] users get of the lapsed account: want not found, got: %v\noutput: %s", proto.name, err, out)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("[%s] pending account past its TTL still present after %v: %s", proto.name, pendingReapDeadline, out)
		}
	}

	// The activated account is never reaped.
	if got := get("after sweep", heldID); got.Lifecycle != "active" {
		t.Fatalf("[%s] activated account lifecycle = %q after sweeps, want active", proto.name, got.Lifecycle)
	}

	if out, err := runCLIProto(t, node, proto, "users", "delete", heldID); err != nil {
		t.Fatalf("[%s] users delete (fixture cleanup): %v\noutput: %s", proto.name, err, out)
	}
	if out, err := runCLIProto(t, node, proto, "roles", "delete", role.ID); err != nil {
		t.Fatalf("[%s] roles delete (fixture cleanup): %v\noutput: %s", proto.name, err, out)
	}
}

// usersCreateOnlyPermissions is the whole permission set of the restricted
// provisioner role: users:create, plus admin:health, which every gRPC, QUIC
// and Unix connection needs to open at all (see iamPermissions). It holds no
// admin:capabilities: the capability report the SDK reads before it sends a
// TTL is granted to it through users:create (internal/impliedgrant).
var usersCreateOnlyPermissions = []string{"users:create", "admin:health"}

// pendingTTLActivation bounds the wait for a fresh Raft cluster to activate
// the pending-user-ttl feature before a TTL create is accepted.
const pendingTTLActivation = 90 * time.Second

// TestUsers_CLI_PendingTTL_UsersCreateOnly_PerProtocol is the regression test
// for the Codex P1 on #1638 (sdk/go/transport/auth_types.go:312): a TTL
// pending-user create must need only the permission the operation itself
// needs. A provisioner whose role grants users:create and no
// admin:capabilities runs `qrdb users create --pending --pending-ttl` on
// every transport and gets a pending account with an expiry. On 2d391c5c9e every SDK transport read
// Capabilities before sending a positive TTL, so the create failed there;
// ruling 1354 removed that pre-flight (f54b1b1f3). The clause (5) pre-send
// check of ruling 1888 (pendingttl.Require) reads the report again and
// refuses the TTL when that read is denied (review finding #2465), so
// users:create also grants the report (internal/impliedgrant); this test
// proves the identity reads it and its TTL create still succeeds.
//
// It runs on a single-node node and on a three-node Raft cluster (ruling
// 1350), where each transport's requests go to a different member so a
// follower forwards the create to the leader.
func TestUsers_CLI_PendingTTL_UsersCreateOnly_PerProtocol(t *testing.T) {
	t.Parallel()

	t.Run("single-node", func(t *testing.T) {
		t.Parallel()
		node := startMultiProtocolNode(t)
		for _, proto := range multiProtocols {
			proto := proto
			t.Run(proto.name, func(t *testing.T) {
				testUsersCreateOnlyPendingTTL(t, node, node, nil, proto)
			})
		}
	})

	t.Run("raft", func(t *testing.T) {
		t.Parallel()
		nodes, _ := startMultiProtocolCluster(t, 0)
		// A fresh cluster refuses a pending TTL until its feature gate has
		// activated featuregate.PendingUserTTL, which it decides on its
		// refresh after every member has recorded its release; the cluster
		// fixture does not wait for that, so wait here before the first
		// create with a TTL.
		waitForFeatureActive(t, []*nodeLog{nodes[0].log, nodes[1].log, nodes[2].log}, featuregate.PendingUserTTL, 12*featuregate.DefaultRefreshInterval)
		for i, proto := range multiProtocols {
			proto := proto
			target := nodes[i%len(nodes)]
			t.Run(proto.name, func(t *testing.T) {
				testUsersCreateOnlyPendingTTL(t, nodes[0], target, nodes[:], proto)
			})
		}
	})
}

// testUsersCreateOnlyPendingTTL provisions, through admin (as the system
// admin), a system-tenant identity whose role holds only
// usersCreateOnlyPermissions, then drives that identity's CLI against target
// over proto.
//
// members is every member of the Raft cluster admin and target belong to, or
// nil on a single node.
func testUsersCreateOnlyPendingTTL(t *testing.T, admin, target *multiProtoNode, members []*multiProtoNode, proto multiProtocol) {
	t.Helper()

	base := fmt.Sprintf("ucreate-%s-%d", proto.name, time.Now().UnixNano())

	// --- the restricted provisioner: role, user, client identity ------------
	out, err := runCLIProto(t, admin, proto, "--output", "json", "roles", "create",
		"--name", base+"-role",
		"--permissions", strings.Join(usersCreateOnlyPermissions, ","),
	)
	if err != nil {
		t.Fatalf("[%s] roles create (fixture): %v\noutput: %s", proto.name, err, out)
	}
	var role roleCLIJSON
	if jerr := json.Unmarshal([]byte(out), &role); jerr != nil || role.ID == "" {
		t.Fatalf("[%s] decode roles create JSON (fixture): %v\noutput: %s", proto.name, jerr, out)
	}
	if got := strings.Join(role.Permissions, ","); got != strings.Join(usersCreateOnlyPermissions, ",") {
		t.Fatalf("[%s] role permissions = %q, want exactly %q", proto.name, got, usersCreateOnlyPermissions)
	}

	out, err = runCLIProto(t, admin, proto, "--output", "json", "users", "create",
		"--username", base,
		"--email", base+"@example.com",
		"--roles", role.ID,
	)
	if err != nil {
		t.Fatalf("[%s] users create (provisioner fixture): %v\noutput: %s", proto.name, err, out)
	}
	var provisioner pendingUserCLIJSON
	if jerr := json.Unmarshal([]byte(out), &provisioner); jerr != nil || provisioner.ID == 0 {
		t.Fatalf("[%s] decode users create JSON (provisioner fixture): %v\noutput: %s", proto.name, jerr, out)
	}
	adminHTTP := mtlsHTTPClient(t, admin.ca, 15*time.Second)
	kp := admin.ca.issue(t, t.TempDir(), qrdbdharness.WithSubject(base, tenantid.System))
	bindUserCert(t, adminHTTP, admin.restPort, provisioner.ID, kp.CertPath)
	conn := tenantCLIArgsForProto(target, proto, kp.CertPath, kp.KeyPath)

	// --- the identity reads capabilities through users:create ---------------
	// The SDK sends a TTL only once the capability report confirms
	// pending-user-ttl, and refuses it when the read is denied (review finding
	// #2465), so the report must be readable with users:create alone
	// (internal/impliedgrant). Polled, because on the Raft leg target may
	// be a follower that has not yet applied the identity's user, role and
	// binding; until it has, a certificate no user is bound to authenticates
	// as a role-less base identity, which is refused.
	var capOut string
	var capErr error
	if !pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
		capOut, capErr = runQRDB(t, target.cli, conn, "--output", "json", "admin", "capabilities")
		return capErr == nil
	}) {
		t.Fatalf("[%s] admin capabilities as the users:create-only identity: want the report, got err=%v\noutput: %s",
			proto.name, capErr, capOut)
	}

	// --- the regression: a TTL create under users:create alone --------------
	// The read above does not prove target has applied all of the identity's
	// user, role and binding: a certificate no user is bound to yet passes
	// authentication on a follower as a role-less base identity (see
	// AuthMiddleware.authenticate), which is refused admin:capabilities just
	// the same. So the create waits until target has applied every system-shard
	// entry the provisioning wrote, and then runs exactly once. A pending TTL
	// is gated on the cluster feature pending-user-ttl, which activates only
	// once every member has acknowledged it, learned on the next refresh: on
	// a fresh cluster the create can be refused as not active yet, before
	// any side effect. Only that refusal is retried; it creates nothing, so
	// the create that succeeds still runs exactly once, and any other answer
	// is the test's verdict.
	awaitSystemShardApplied(t, members, target, proto)
	// On a cluster a TTL create is refused (503, "cluster feature
	// pending-user-ttl is not active yet") until the feature gate has
	// activated featuregate.PendingUserTTL, which it does only once every
	// member has committed it; on a fresh cluster that can come after the
	// fixture is up and the provisioning above has landed. An operator meets
	// the 503 and waits for the activation, so the create waits for each
	// member to log it. A single node is its own whole cluster: the TTL is
	// active from its first start.
	awaitPendingUserTTLActive(t, members)
	pendingName := base + "-pending"
	pollUntil(pendingTTLActivation, 250*time.Millisecond, func() bool {
		out, err = runQRDB(t, target.cli, conn, "--output", "json", "users", "create",
			"--username", pendingName,
			"--email", pendingName+"@example.com",
			"--pending",
			"--pending-ttl", "1h",
		)
		return err == nil || !strings.Contains(out, "is not active yet")
	})
	if err != nil {
		t.Fatalf("[%s] users create --pending --pending-ttl 1h as the users:create-only identity: %v\noutput: %s",
			proto.name, err, out)
	}
	var created pendingUserCLIJSON
	if jerr := json.Unmarshal([]byte(out), &created); jerr != nil || created.ID == 0 {
		t.Fatalf("[%s] decode users create JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	if created.Lifecycle != "pending" {
		t.Fatalf("[%s] created lifecycle = %q, want pending", proto.name, created.Lifecycle)
	}
	expires, perr := time.Parse(time.RFC3339, created.PendingExpiresAt)
	if perr != nil {
		t.Fatalf("[%s] pending_expires_at %q is not RFC 3339: %v", proto.name, created.PendingExpiresAt, perr)
	}
	if left := time.Until(expires); left <= 0 || left > time.Hour+time.Minute {
		t.Fatalf("[%s] pending_expires_at %s is %v from now, want within the 1h TTL", proto.name, created.PendingExpiresAt, left)
	}

	for _, id := range []uint64{created.ID, provisioner.ID} {
		if out, err := runCLIProto(t, admin, proto, "users", "delete", strconv.FormatUint(id, 10)); err != nil {
			t.Fatalf("[%s] users delete %d (fixture cleanup): %v\noutput: %s", proto.name, id, err, out)
		}
	}
	if out, err := runCLIProto(t, admin, proto, "roles", "delete", role.ID); err != nil {
		t.Fatalf("[%s] roles delete (fixture cleanup): %v\noutput: %s", proto.name, err, out)
	}
}

// awaitSystemShardApplied waits until target's replica of shard 1, the system
// shard that holds the system tenant's users, roles and certificate bindings,
// has applied every entry some member had applied when it was called. Each
// write the caller made returned once the replica that answered it had
// applied it, so the highest applied index across members covers them all,
// and target reaching it means target resolves what they wrote. It reads
// each node's own index (`admin replica-states`, never forwarded) as that
// node's admin. With no members (a single node) there is no replication to
// wait for. A target that does not reach the index within the wait fails the
// test with both indexes.
// awaitPendingUserTTLActive waits until every member of a Raft cluster has
// activated featuregate.PendingUserTTL or observed its activation, read from
// each member's log (waitForFeatureActive). With no members (a single node)
// there is no gate to wait for.
func awaitPendingUserTTLActive(t *testing.T, members []*multiProtoNode) {
	t.Helper()
	if len(members) == 0 {
		return
	}
	logs := make([]*nodeLog, len(members))
	for i, member := range members {
		if member.log == nil {
			t.Fatalf("member %d: its fixture keeps no daemon log to read the feature gate from", i+1)
		}
		logs[i] = member.log
	}
	waitForFeatureActive(t, logs, featuregate.PendingUserTTL, 90*time.Second)
}

func awaitSystemShardApplied(t *testing.T, members []*multiProtoNode, target *multiProtoNode, proto multiProtocol) {
	t.Helper()
	if len(members) == 0 {
		return
	}
	var floor uint64
	for i, member := range members {
		floor = max(floor, systemShardAppliedIndex(t, member, proto, fmt.Sprintf("member %d", i)))
	}
	var applied uint64
	if !pollUntil(30*time.Second, 100*time.Millisecond, func() bool {
		applied = systemShardAppliedIndex(t, target, proto, "target")
		return applied >= floor
	}) {
		t.Fatalf("[%s] target's shard-1 replica applied index %d never reached the members' applied index %d",
			proto.name, applied, floor)
	}
}

// systemShardAppliedIndex returns node's own shard-1 replica's applied index.
func systemShardAppliedIndex(t *testing.T, node *multiProtoNode, proto multiProtocol, which string) uint64 {
	t.Helper()
	out, err := runCLIProtoRetryingAuthRefusal(t, node, proto, "--output", "json", "admin", "replica-states", "--shard-id", "1")
	if err != nil {
		t.Fatalf("[%s] %s admin replica-states --shard-id 1: %v\noutput: %s", proto.name, which, err, out)
	}
	var states adminReplicaStatesDisplay
	if jerr := json.Unmarshal([]byte(out), &states); jerr != nil {
		t.Fatalf("[%s] %s decode `admin replica-states` JSON: %v\noutput: %s", proto.name, which, jerr, out)
	}
	if len(states.Replicas) != 1 || states.Replicas[0].ShardID != 1 {
		t.Fatalf("[%s] %s admin replica-states --shard-id 1: want exactly one shard-1 replica, got %+v", proto.name, which, states)
	}
	return states.Replicas[0].AppliedIndex
}

// isPermissionRefusal reports whether CLI output is an authorization
// refusal (the caller is known but lacks the permission), as each transport
// words it.
func isPermissionRefusal(out string) bool {
	lower := strings.ToLower(out)
	for _, marker := range []string{"permission denied", "forbidden", "not permitted", "access denied", "insufficient permission"} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

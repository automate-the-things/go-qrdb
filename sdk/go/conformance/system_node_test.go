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

package conformance

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"net/url"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	// systemNodeReplica and systemNodeAdmitted are the admitted node the verb
	// speaks of.
	systemNodeReplica  = 2
	systemNodeAdmitted = "node-admitted"

	joinOnlyRole = "join-only"

	joinTokenRecords    = "__sys:cluster_join_tokens/"
	pendingJoinRecords  = "__sys:cluster_join_pending/"
	joinIdentityRecords = "__sys:cluster_join_identities/"
)

// systemNodeMark is how a record of the join ledger says that a node is the
// system tenant's.
var systemNodeMark = []byte(`"system_node":true`)

// signingProvider is a cluster CA that is ready to sign. Queueing a join
// request asks nothing else of it.
type signingProvider struct {
	cakey.Provider
	key crypto.Signer
}

func (p signingProvider) Signer(context.Context) (crypto.Signer, error) { return p.key, nil }

// systemNodeCell is a node whose caller is the user "matrix" of one tenant
// with one role, over one transport.
type systemNodeCell struct {
	store    kvstore.AtomicKVStore
	ctx      context.Context
	minter   transport.ClusterJoinTokenMinter
	reviewer transport.JoinRequestReviewer
	setter   transport.SystemNodeSetter
	members  transport.AdminClient
	ca       signingProvider
}

func bootSystemNodeCell(t *testing.T, tk transportKind, callerTenant, roleName string) *systemNodeCell {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	out := &systemNodeCell{store: kvstore.NewMemoryKVStore(), ctx: boundedCtx(t), ca: signingProvider{key: key}}
	roleID := role.SystemRoleID(callerTenant, roleName)

	// A raft node: the verb reads the committed membership of the system shard.
	boot := cell{backend: database.BackendPebble, mode: raft, transport: tk}
	cfg := boot.config(t)
	var serverOpts []server.ServerOption
	var ca *qrdbdharness.CA
	var clientKP *qrdbdharness.KeyPair
	if tk.remote() {
		ca, clientKP, serverOpts = remoteServerTLS(t, callerTenant)
	}
	n, err := node.NewClusteredNode(context.Background(), cfg, map[uint64]string{1: cfg.Raft.RaftAddress}, serverOpts)
	if err != nil {
		t.Fatalf("boot %s: %v", tk, err)
	}
	t.Cleanup(func() { _ = n.Close() })
	awaitWritable(t, boot, n.Client().KV())

	if roleName == joinOnlyRole {
		roleID = seedJoinOnlyCaller(t, n)
	} else {
		seedJoinTokenFixtures(t, n, callerTenant, roleName)
	}
	adminSvc, ok := n.Services().Admin.(*service.AdminService)
	if !ok {
		t.Fatalf("%s: node's AdminService is not *service.AdminService", tk)
	}
	ledger := clusterenroll.NewMemberLedger(out.store, joinTokenTestTrustDomain)
	adminSvc.SetClusterJoinTokenStore(out.store, joinTokenTestTrustDomain)
	service.BindMemberLedger(adminSvc, ledger)

	admin := clientOfCell(t, tk, n, callerTenant, ca, clientKP).Admin()
	var hasMinter, hasReviewer, hasSetter bool
	out.minter, hasMinter = admin.(transport.ClusterJoinTokenMinter)
	out.reviewer, hasReviewer = admin.(transport.JoinRequestReviewer)
	out.setter, hasSetter = admin.(transport.SystemNodeSetter)
	out.members = admin
	if !hasMinter || !hasReviewer || !hasSetter {
		t.Fatalf("%s: AdminClient mints %t, reviews %t, sets system nodes %t; want all", tk, hasMinter, hasReviewer, hasSetter)
	}
	if !tk.remote() {
		out.ctx = tenant.WithTenantID(auth.WithIdentity(out.ctx, &auth.Identity{
			Subject: "matrix", TenantID: callerTenant, Roles: []string{roleID},
		}), callerTenant)
	}

	spki, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil {
		t.Fatalf("MarshalPKIXPublicKey: %v", err)
	}
	if err := ledger.RecordAdded(out.ctx, systemNodeReplica, systemNodeAdmitted, memberidentity.FromPublicKeyInfo(spki), nil); err != nil {
		t.Fatalf("RecordAdded: %v", err)
	}
	return out
}

// seedJoinOnlyCaller creates "matrix" in the system tenant with a role that
// holds cluster:join_token and nothing else, and returns the role's ID.
func seedJoinOnlyCaller(t *testing.T, n *node.Node) string {
	t.Helper()
	svc := n.Services()
	ctx := tenant.WithTenantID(boundedCtx(t), tenantid.System)
	created, err := svc.Role.CreateRole(ctx, &role.CreateRoleRequest{
		Name: joinOnlyRole, TenantID: tenantid.System, Permissions: []permission.Permission{permission.ClusterJoinToken, permission.AdminCapabilities},
	})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	if _, err := svc.User.CreateUser(ctx, &user.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "matrix", TenantID: tenantid.System, RoleIDs: []string{created.ID},
	}); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	return created.ID
}

// queue leaves a join request of nodeID for an administrator to decide and
// returns its number.
func (c *systemNodeCell) queue(t *testing.T, nodeID string) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	nodeURI := spiffe.NodeURI(joinTokenTestTrustDomain, nodeID)
	uri, err := url.Parse(nodeURI)
	if err != nil {
		t.Fatalf("Parse(%q): %v", nodeURI, err)
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{URIs: []*url.URL{uri}}, key)
	if err != nil {
		t.Fatalf("CreateCertificateRequest: %v", err)
	}
	resp := clusterenroll.HandleJoinRequest(c.ctx, c.ca, c.store, joinTokenTestTrustDomain, &clusterenroll.JoinRequest{
		CSRDER: csr, NodeURI: nodeURI, ReplicaID: 3, ReleaseVersion: release.Version(),
	}, nil)
	if !resp.Pending {
		t.Fatalf("reply to a join request without a token = %+v, want pending", resp)
	}
	return resp.RequestID
}

// marked counts the records under prefix, and those that say the node is the
// system tenant's.
func (c *systemNodeCell) marked(t *testing.T, prefix string) (records, marked int) {
	t.Helper()
	if err := c.store.Scan(c.ctx, prefix, func(_ string, value []byte) error {
		records++
		if bytes.Contains(value, systemNodeMark) {
			marked++
		}
		return nil
	}); err != nil {
		t.Fatalf("Scan(%s): %v", prefix, err)
	}
	return records, marked
}

func (c *systemNodeCell) wantMarked(t *testing.T, after, prefix string, wantRecords, wantMarked int) {
	t.Helper()
	if records, marked := c.marked(t, prefix); records != wantRecords || marked != wantMarked {
		t.Fatalf("after %s: %d records under %s, %d marked; want %d and %d", after, records, prefix, marked, wantRecords, wantMarked)
	}
}

func wantDenied(t *testing.T, tk transportKind, what string, err error) {
	t.Helper()
	if !tk.remote() {
		if err == nil || errclass.Classify(err) != errclass.PermissionDenied {
			t.Fatalf("%s = %T %v, want permission denied", what, err, err)
		}
		return
	}
	if reason := classifyCrossTenantRefusal(tk, err); reason != nil {
		t.Fatalf("%s: %v", what, reason)
	}
}

// TestSystemNode_AdministratorSaysSo: the system tenant's Admin says of a node
// that it is the system tenant's on a join token, on an approval and of an
// admitted node, and withdraws it; what it does not say is not recorded.
func TestSystemNode_AdministratorSaysSo(t *testing.T) {
	for _, tk := range transportKinds {
		t.Run(string(tk), func(t *testing.T) {
			c := bootSystemNodeCell(t, tk, tenantid.System, role.RoleNameAdmin)

			for i, said := range []bool{false, true} {
				if _, err := c.minter.MintJoinToken(c.ctx, &transport.MintJoinTokenRequest{NodeID: "node-token", SystemNode: said}); err != nil {
					t.Fatalf("MintJoinToken(%t): %v", said, err)
				}
				c.wantMarked(t, "mint", joinTokenRecords, i+1, i)
			}
			for i, said := range []bool{false, true} {
				nodeID := []string{"node-plain", "node-system"}[i]
				if err := c.reviewer.ApproveJoinRequest(c.ctx, c.queue(t, nodeID), nodeID, said); err != nil {
					t.Fatalf("ApproveJoinRequest(%t): %v", said, err)
				}
				c.wantMarked(t, "approve", pendingJoinRecords, i+1, i)
			}
			c.wantMarked(t, "admission", joinIdentityRecords, 1, 0)
			for _, said := range []bool{true, false} {
				if err := c.setter.SetSystemNode(c.ctx, systemNodeReplica, said); err != nil {
					t.Fatalf("SetSystemNode(%t): %v", said, err)
				}
				want := 0
				if said {
					want = 1
				}
				c.wantMarked(t, "the verb", joinIdentityRecords, 1, want)
			}
			if err := c.setter.SetSystemNode(c.ctx, 99, true); err == nil {
				t.Fatal("SetSystemNode of a replica nobody admitted succeeded")
			}
		})
	}
}

// TestSystemNode_RefusalsAreTyped: on every transport a vote in the system
// shard is refused to a node that is no system node, and a member's record is
// not withdrawn, each with the error that names the replica.
func TestSystemNode_RefusalsAreTyped(t *testing.T) {
	for _, tk := range transportKinds {
		t.Run(string(tk), func(t *testing.T) {
			c := bootSystemNodeCell(t, tk, tenantid.System, role.RoleNameAdmin)

			err := c.members.AddMember(c.ctx, shard.ShardKV, systemNodeReplica, systemNodeAdmitted, "")
			var vote *transport.NotSystemNodeError
			if !errors.As(err, &vote) || *vote != (transport.NotSystemNodeError{ShardID: shard.ShardKV, ReplicaID: systemNodeReplica}) {
				t.Fatalf("AddMember of a node that is no system node = %T %v, want *transport.NotSystemNodeError", err, err)
			}

			err = c.setter.SetSystemNode(c.ctx, 1, false)
			var member *transport.SystemNodeMemberError
			if !errors.As(err, &member) || *member != (transport.SystemNodeMemberError{ShardID: shard.ShardKV, ReplicaID: 1}) {
				t.Fatalf("withdrawal from a member = %T %v, want *transport.SystemNodeMemberError", err, err)
			}
		})
	}
}

// TestSystemNode_NeedsItsPermission: cluster:join_token admits a node and does
// not say that it is the system tenant's, and a customer tenant's Admin says
// it of none. The role reads the capability report too, so that the mark is
// sent and the node is what refuses it.
func TestSystemNode_NeedsItsPermission(t *testing.T) {
	for _, tk := range transportKinds {
		t.Run(string(tk)+"/join-token-only", func(t *testing.T) {
			c := bootSystemNodeCell(t, tk, tenantid.System, joinOnlyRole)

			if _, err := c.minter.MintJoinToken(c.ctx, &transport.MintJoinTokenRequest{NodeID: "node-token"}); err != nil {
				t.Fatalf("MintJoinToken without the mark: %v", err)
			}
			_, err := c.minter.MintJoinToken(c.ctx, &transport.MintJoinTokenRequest{NodeID: "node-token", SystemNode: true})
			wantDenied(t, tk, "MintJoinToken with the mark", err)
			c.wantMarked(t, "mint", joinTokenRecords, 1, 0)

			id := c.queue(t, "node-queued")
			wantDenied(t, tk, "ApproveJoinRequest with the mark", c.reviewer.ApproveJoinRequest(c.ctx, id, "node-queued", true))
			c.wantMarked(t, "approve", pendingJoinRecords, 1, 0)
			if err := c.reviewer.ApproveJoinRequest(c.ctx, id, "node-queued", false); err != nil {
				t.Fatalf("ApproveJoinRequest without the mark: %v", err)
			}

			wantDenied(t, tk, "SetSystemNode", c.setter.SetSystemNode(c.ctx, systemNodeReplica, true))
			c.wantMarked(t, "the verb", joinIdentityRecords, 1, 0)
		})
		t.Run(string(tk)+"/customer-admin", func(t *testing.T) {
			c := bootSystemNodeCell(t, tk, confineAcme, role.RoleNameAdmin)
			wantDenied(t, tk, "SetSystemNode", c.setter.SetSystemNode(c.ctx, systemNodeReplica, true))
			c.wantMarked(t, "the verb", joinIdentityRecords, 1, 0)
		})
	}
}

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

//go:build !integration && linux

package node

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

const (
	peerCredStatusUser = "pc-sdk-status"
	peerCredAuditUser  = "pc-sdk-audit"
)

// newPeerCredNode starts a real standalone node serving only the Unix socket,
// with an SDK-built peer-credential authenticator over mappings registered
// after mTLS, and two accounts: peerCredStatusUser holds a role granting
// admin:status, peerCredAuditUser one granting only audit:read.
func newPeerCredNode(t *testing.T, mappings []sdk.PeerCredentialMapping) (*Node, *qrdbdharness.CA) {
	t.Helper()
	configureUnix := func(t *testing.T, cfg *qrdbconfig.Config) {
		cfg.Protocols.Unix = true
		cfg.Unix.SocketPath = shortSocketPath(t)
	}
	n, ca := newBearerNode(t, configureUnix,
		WithAuthenticators(sdk.ChainAfterMTLS, sdk.NewPeerCredentialAuthenticator(mappings)))

	ctx := context.Background()
	for _, acct := range []struct {
		username string
		perm     permission.Permission
	}{
		{peerCredStatusUser, permission.AdminStatus},
		{peerCredAuditUser, permission.AuditRead},
	} {
		r, err := n.Services().Role.CreateRole(ctx, &role.CreateRoleRequest{
			Name:        acct.username + "-role",
			TenantID:    tenantid.System,
			Permissions: []permission.Permission{acct.perm},
		})
		require.NoError(t, err)
		_, err = n.Services().User.CreateUser(ctx, &user.CreateUserRequest{
			WithoutEmailLoginKey: true,
			Username:             acct.username,
			TenantID:             tenantid.System,
			RoleIDs:              []string{r.ID},
			AuthMethods:          []string{sdk.MethodPeerCred},
		})
		require.NoError(t, err)
	}
	return n, ca
}

// peerCredStatus calls Status over the node's Unix socket with no client
// certificate: the only credential the caller carries is its process's uid
// and gid, which the kernel reports to the server through SO_PEERCRED.
func peerCredStatus(t *testing.T, n *Node, ca *qrdbdharness.CA) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	creds := credentials.NewTLS(callerCredential{}.clientTLS(ca))
	conn, err := grpc.NewClient("unix://"+n.Server().UnixAddr(), grpc.WithTransportCredentials(creds))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	_, err = pb.NewQRDBServiceClient(conn).Status(ctx, &emptypb.Empty{})
	return err
}

func TestSDKPeerCredential_MappedUIDAdmittedWithBoundUsersRoles(t *testing.T) {
	uid := uint32(os.Getuid())
	n, ca := newPeerCredNode(t, []sdk.PeerCredentialMapping{{UID: &uid, Username: peerCredStatusUser}})
	require.NoError(t, peerCredStatus(t, n, ca), "the mapped uid was refused; want it admitted with %s's admin:status role", peerCredStatusUser)
}

func TestSDKPeerCredential_MappedUIDDecidedByBoundUsersRoles(t *testing.T) {
	uid := uint32(os.Getuid())
	n, ca := newPeerCredNode(t, []sdk.PeerCredentialMapping{{UID: &uid, Username: peerCredAuditUser}})
	err := peerCredStatus(t, n, ca)
	require.Error(t, err, "the mapped uid was admitted to admin:status; %s's role grants only audit:read", peerCredAuditUser)
	require.Equal(t, codes.PermissionDenied, status.Code(err), "want the authenticated caller denied by its bound account's role: %v", err)
}

func TestSDKPeerCredential_MappedGIDAdmitted(t *testing.T) {
	gid := uint32(os.Getgid())
	n, ca := newPeerCredNode(t, []sdk.PeerCredentialMapping{{GID: &gid, Username: peerCredStatusUser}})
	require.NoError(t, peerCredStatus(t, n, ca), "the mapped gid was refused; want it admitted with %s's admin:status role", peerCredStatusUser)
}

func TestSDKPeerCredential_UnmappedPeerRefused(t *testing.T) {
	other := uint32(os.Getuid()) + 1
	n, ca := newPeerCredNode(t, []sdk.PeerCredentialMapping{{UID: &other, Username: peerCredStatusUser}})
	err := peerCredStatus(t, n, ca)
	require.Error(t, err, "a peer no mapping names was admitted")
	require.Equal(t, codes.Unauthenticated, status.Code(err), "want the unmapped peer refused at authentication: %v", err)
}

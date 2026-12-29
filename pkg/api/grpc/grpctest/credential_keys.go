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

package grpctest

import (
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
)

// CredentialKeysStartFunc starts the transport under test with mw as its auth
// middleware and keys as its credential service, and returns a client
// connection to it. It registers its own cleanup.
type CredentialKeysStartFunc func(t *testing.T, mw *authmw.AuthMiddleware, keys *authtest.CredentialKeys) *grpc.ClientConn

// CredentialKeysAuthorization is the authorization suite of the credential
// data-key verbs for the transports that serve the QRDBService protobuf API.
func CredentialKeysAuthorization(t *testing.T, start CredentialKeysStartFunc) {
	roles, callers := authtest.CredentialKeyCallers(t)
	for _, c := range callers {
		t.Run(c.Name, func(t *testing.T) {
			caller := authtest.NewFixedAuthenticator(c.Identity)
			keys := &authtest.CredentialKeys{}
			client := pb.NewQRDBServiceClient(start(t, authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
				authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users())), keys))
			_, rewrapErr := client.RewrapCredentialKey(callCtx(t), &pb.RewrapCredentialKeyRequest{})
			resp, statusErr := client.CredentialKeyStatus(callCtx(t), &pb.CredentialKeyStatusRequest{})
			if !c.Admitted {
				wantCode(t, "rewrap", rewrapErr, codes.PermissionDenied)
				wantCode(t, "key status", statusErr, codes.PermissionDenied)
				if n := keys.Calls(); n != 0 {
					t.Fatalf("%d refused calls reached the service", n)
				}
				return
			}
			if rewrapErr != nil || statusErr != nil || keys.Calls() != 2 {
				t.Fatalf("rewrap = %v, key status = %v, calls = %d; want both served", rewrapErr, statusErr, keys.Calls())
			}
			want := authtest.CredentialKeyWrappings()
			if len(resp.GetWrappings()) != len(want) {
				t.Fatalf("wrappings = %v, want %v", resp.GetWrappings(), want)
			}
			for i, w := range resp.GetWrappings() {
				if w.GetReplicaId() != want[i].ReplicaID || w.GetTenantId() != want[i].TenantID ||
					w.GetWrapper() != want[i].Wrapper || w.GetCreatedAtUnixNano() != want[i].CreatedAt.UnixNano() {
					t.Fatalf("wrapping %d = %v, want %+v", i, w, want[i])
				}
			}
		})
	}
}

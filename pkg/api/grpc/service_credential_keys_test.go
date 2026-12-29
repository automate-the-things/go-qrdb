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

package grpc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	connectrpc "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/jeremyhahn/go-qrdb/pkg/api/grpc/grpctest"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/grpcweb"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
)

// TestCredentialKeys_Authorization: over gRPC only the system tenant's holder
// of the permissions reaches the data-key verbs.
func TestCredentialKeys_Authorization(t *testing.T) {
	grpctest.CredentialKeysAuthorization(t, func(t *testing.T, mw *authmw.AuthMiddleware, keys *authtest.CredentialKeys) *grpc.ClientConn {
		t.Helper()
		tlsCfg := testServerTLSConfig(t)
		srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
			WithTLS(tlsCfg), WithAuthMiddleware(mw), WithCredentialService(keys))
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(srv.Stop)
		conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(testClientCreds(t, tlsCfg)))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	})
}

// TestCredentialKeys_AuthorizationOverGRPCWeb is the same rule over gRPC-Web.
func TestCredentialKeys_AuthorizationOverGRPCWeb(t *testing.T) {
	roles, callers := authtest.CredentialKeyCallers(t)
	for _, c := range callers {
		t.Run(c.Name, func(t *testing.T) {
			caller := authtest.NewFixedAuthenticator(c.Identity)
			keys := &authtest.CredentialKeys{}
			srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0", WithTLS(testServerTLSConfig(t)),
				WithCredentialService(keys), WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
					authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))))
			if err := srv.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(srv.Stop)
			h, err := grpcweb.NewHandler(grpcweb.Config{Enabled: true}, srv)
			if err != nil {
				t.Fatalf("NewHandler: %v", err)
			}
			mux := http.NewServeMux()
			mux.Handle(grpcweb.PathPrefix, h)
			web := httptest.NewTLSServer(mux)
			t.Cleanup(web.Close)
			client := connectrpc.NewClient(connecthttp.NewTransport(web.Client(), web.URL+"/grpc-web", connecthttp.WithGRPCWeb()))
			call := func(method string, req, resp proto.Message) error {
				return client.CallUnary(context.Background(), connectrpc.Spec{StreamType: connectrpc.StreamTypeUnary, Procedure: method}, req, resp)
			}

			var st pb.CredentialKeyStatusResponse
			rewrapErr := call(pb.QRDBService_RewrapCredentialKey_FullMethodName, &pb.RewrapCredentialKeyRequest{}, &emptypb.Empty{})
			statusErr := call(pb.QRDBService_CredentialKeyStatus_FullMethodName, &pb.CredentialKeyStatusRequest{}, &st)
			if c.Admitted {
				if rewrapErr != nil || statusErr != nil || keys.Calls() != 2 || len(st.GetWrappings()) != 2 {
					t.Fatalf("rewrap = %v, key status = %v (%v), calls = %d; want both served", rewrapErr, statusErr, &st, keys.Calls())
				}
				return
			}
			for _, err := range []error{rewrapErr, statusErr} {
				if err == nil || codes.Code(connectrpc.CodeOf(err)) != codes.PermissionDenied {
					t.Fatalf("err = %v, want PermissionDenied", err)
				}
			}
			if n := keys.Calls(); n != 0 {
				t.Fatalf("%d refused calls reached the service", n)
			}
		})
	}
}

func TestCredentialKeys_Errors(t *testing.T) {
	for name, tt := range map[string]struct {
		srv  *qrdbServiceServer
		want codes.Code
	}{
		"no credential service": {&qrdbServiceServer{}, status.Code(mapServiceError(&ServiceNotConfiguredError{Service: "credential"}))},
		"verbs not served":      {&qrdbServiceServer{credentialSvc: &fakeCredentialServicerProto{}}, status.Code(mapServiceError(credentials.ErrStrategyNotSupported))},
		"no usable wrapping":    {&qrdbServiceServer{credentialSvc: &authtest.CredentialKeys{Err: credentials.ErrDataKeyUnavailable}}, codes.FailedPrecondition},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := tt.srv.RewrapCredentialKey(context.Background(), nil); status.Code(err) != tt.want {
				t.Fatalf("rewrap = %v, want %v", err, tt.want)
			}
			resp, err := tt.srv.CredentialKeyStatus(context.Background(), nil)
			if status.Code(err) != tt.want || resp != nil {
				t.Fatalf("key status = %v, %v; want %v", resp, err, tt.want)
			}
		})
	}
}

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

package quic

import (
	"context"
	"crypto/tls"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestCredentialKeys_Authorization: over QUIC only the system tenant's holder
// of the permissions reaches the data-key verbs.
func TestCredentialKeys_Authorization(t *testing.T) {
	roles, callers := authtest.CredentialKeyCallers(t)
	for _, c := range callers {
		t.Run(c.Name, func(t *testing.T) {
			caller := authtest.NewFixedAuthenticator(c.Identity)
			keys := &authtest.CredentialKeys{}
			serverCfg, clientCfg := generateCredentialE2ETLS(t)
			serverCfg.ClientAuth = tls.RequireAnyClientCert
			clientCfg.Certificates = serverCfg.Certificates
			srv := NewServer(nil, &mockAdminService{}, "127.0.0.1:0", WithTLS(serverCfg), WithCredentialService(keys),
				WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
					authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))))
			if err := srv.Start(); err != nil {
				t.Fatalf("start server: %v", err)
			}
			t.Cleanup(srv.Stop)

			rewrap, _ := credentialE2ERoundTrip(t, srv.Addr(), clientCfg, "credential.RewrapKey", nil)
			st, body := credentialE2ERoundTrip(t, srv.Addr(), clientCfg, "credential.KeyStatus", nil)
			want, calls := uint16(wire.StatusPermissionDenied), int64(0)
			if c.Admitted {
				want, calls = wire.StatusOK, 2
			}
			if rewrap != want || st != want || keys.Calls() != calls {
				t.Fatalf("rewrap = %s, key status = %s, calls = %d; want %s and %d",
					wire.StatusName(rewrap), wire.StatusName(st), keys.Calls(), wire.StatusName(want), calls)
			}
			if !c.Admitted {
				return
			}
			var resp pb.CredentialKeyStatusResponse
			if err := proto.Unmarshal(body, &resp); err != nil {
				t.Fatalf("decode: %v", err)
			}
			wrappings := authtest.CredentialKeyWrappings()
			if len(resp.GetWrappings()) != len(wrappings) {
				t.Fatalf("wrappings = %v, want %v", resp.GetWrappings(), wrappings)
			}
			for i, w := range resp.GetWrappings() {
				if w.GetReplicaId() != wrappings[i].ReplicaID || w.GetTenantId() != wrappings[i].TenantID ||
					w.GetWrapper() != wrappings[i].Wrapper || w.GetCreatedAtUnixNano() != wrappings[i].CreatedAt.UnixNano() {
					t.Fatalf("wrapping %d = %v, want %+v", i, w, wrappings[i])
				}
			}
		})
	}
}

func TestCredentialKeys_Errors(t *testing.T) {
	notConfigured := func(err error) bool { return errors.As(err, new(*ServiceNotConfiguredError)) }
	for name, tt := range map[string]struct {
		svc     service.CredentialServicer
		payload []byte
		is      func(error) bool
	}{
		"no credential service": {nil, nil, notConfigured},
		"verbs not served": {struct{ service.CredentialServicer }{}, nil,
			func(err error) bool { return errors.Is(err, credentials.ErrStrategyNotSupported) }},
		"bad payload": {&authtest.CredentialKeys{}, []byte{0xff},
			func(err error) bool { return errors.As(err, new(*UnmarshalError)) }},
		"no usable wrapping": {&authtest.CredentialKeys{Err: credentials.ErrDataKeyUnavailable}, nil,
			func(err error) bool { return errors.Is(err, credentials.ErrDataKeyUnavailable) }},
	} {
		t.Run(name, func(t *testing.T) {
			srv := &Server{credentialSvc: tt.svc}
			if _, err := srv.handleRewrapCredentialKey(context.Background(), tt.payload); !tt.is(err) {
				t.Fatalf("rewrap = %v", err)
			}
			if _, err := srv.handleCredentialKeyStatus(context.Background(), tt.payload); !tt.is(err) {
				t.Fatalf("key status = %v", err)
			}
		})
	}
}

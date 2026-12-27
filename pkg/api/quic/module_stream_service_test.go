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
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// serviceAuthenticator proves one service principal's login on every request.
type serviceAuthenticator struct{ identity *auth.Identity }

func (a serviceAuthenticator) Authenticate(context.Context) (*auth.Identity, error) {
	return a.identity, nil
}

func (serviceAuthenticator) Name() string { return "mtls" }

// TestModuleServerStreamEndsWhenServiceDisabled: a disabled service
// principal's open module stream gets no further message and ends with the
// typed refusal, whether the method is sending or waiting, and its next
// request on the same connection is refused.
func TestModuleServerStreamEndsWhenServiceDisabled(t *testing.T) {
	login := auth.ServiceLogin{TenantID: "acme", PrincipalID: "sp-1", CredentialID: "cred-1", Name: "billing"}
	methods := map[string]func(grpc.ServerStream) error{
		"sending": func(s grpc.ServerStream) error { return s.SendMsg(&pb.WatchResponse{Revision: 2}) },
		"waiting": func(s grpc.ServerStream) error {
			select {
			case <-s.Context().Done():
				return s.Context().Err()
			case <-time.After(10 * time.Second):
				return nil
			}
		},
	}
	for name, after := range methods {
		t.Run(name, func(t *testing.T) {
			services := &authtest.Services{Logins: map[string]auth.ServiceLogin{login.CredentialID: login}}
			mw := authmw.New(&noopAuthorizer{},
				authmw.WithRoleResolver(authtest.BuiltInRoles(t, "acme")),
				authmw.WithAuthenticator(serviceAuthenticator{authtest.ServiceIdentity(t, login)}),
				authmw.WithServiceCredentials(services))
			module := &grpcModule{impl: struct{}{}, desc: handlerDesc(func(_ any, s grpc.ServerStream) error {
				if err := s.SendMsg(&pb.WatchResponse{Revision: 1}); err != nil {
					return err
				}
				services.Disable(login.CredentialID)
				return after(s)
			})}
			env := startMutualTLSServer(t, &mockKVService{}, &mockAdminService{}, generateMutualTLS(t),
				WithAuthMiddleware(mw), WithServiceModules([]apimodule.ServiceModule{module}))
			conn := env.dialServer(t)

			frames := readStream(t, conn, moduleWatchMethod, 1, nil)
			if len(frames) != 2 || frames[0].status != wire.StatusOK || frames[1].status != wire.StatusUnauthenticated {
				t.Fatalf("%d frames, first %v, want one message and then the refusal", len(frames), firstStatus(frames)+" "+string(frames[0].payload))
			}
			next := readStream(t, conn, moduleWatchMethod, 2, nil)
			if len(next) != 1 || next[0].status != wire.StatusUnauthenticated {
				t.Fatalf("next call = %d frames, first %v, want one refusal", len(next), firstStatus(next))
			}
		})
	}
}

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

// Sealing the node barrier over a real QUIC connection: the configured
// barrier SO PIN is required -- the handler used to ignore the request body,
// so the PIN was skipped -- and a tenant's Admin is refused.
//
// No build constraint: generateCredentialE2ETLS and credentialE2ERoundTrip
// (handlers_credentials_e2e_test.go) are unconstrained.

package quic

import (
	"crypto/tls"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const sealTestPIN = "barrier-so-pin-1234"

// sealOverQUIC seals as id, with soPIN in the request's so_pin field (field
// 1, a string; built from a well-known type so the test reads the same
// against the request message and the empty body it replaced).
func sealOverQUIC(t *testing.T, id *auth.Identity, soPIN string) (uint16, *authtest.Barrier) {
	t.Helper()
	caller := authtest.NewFixedAuthenticator(id)
	roles := authtest.BuiltInRoles(t, tenantid.System, "acme")
	mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))
	barrier := &authtest.Barrier{}
	serverCfg, clientCfg := generateCredentialE2ETLS(t)
	serverCfg.ClientAuth = tls.RequireAnyClientCert
	clientCfg.Certificates = serverCfg.Certificates
	srv := NewServer(nil, nil, "127.0.0.1:0", WithTLS(serverCfg), WithAuthMiddleware(mw),
		WithBarrierService(barrier), WithPINBackend(authtest.BarrierPINBackend(t, sealTestPIN)))
	if err := srv.Start(); err != nil {
		t.Fatalf("start server: %v", err)
	}
	t.Cleanup(srv.Stop)
	var payload []byte
	if soPIN != "" {
		var err error
		if payload, err = proto.Marshal(wrapperspb.String(soPIN)); err != nil {
			t.Fatalf("marshal: %v", err)
		}
	}
	status, _ := credentialE2ERoundTrip(t, srv.Addr(), clientCfg, "barrier.Seal", payload)
	return status, barrier
}

func TestBarrierSeal(t *testing.T) {
	operator := authtest.AdminIdentity(tenantid.System, "root")
	cases := []struct {
		name   string
		id     *auth.Identity
		pin    string
		status uint16
		seals  int64
	}{
		{"seal with the barrier SO PIN is served", operator, sealTestPIN, wire.StatusOK, 1},
		{"seal without the barrier SO PIN is refused", operator, "", wire.StatusUnauthenticated, 0},
		{"seal with a wrong barrier SO PIN is refused", operator, "wrong", wire.StatusUnauthenticated, 0},
		{"a tenant's Admin may not seal the node barrier", authtest.AdminIdentity("acme", "acme-admin"), sealTestPIN, wire.StatusPermissionDenied, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, barrier := sealOverQUIC(t, tc.id, tc.pin)
			if got := barrier.Seals(); got != tc.seals {
				t.Fatalf("seals = %d, want %d", got, tc.seals)
			}
			if status != tc.status {
				t.Fatalf("status = %s, want %s", wire.StatusName(status), wire.StatusName(tc.status))
			}
		})
	}
}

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

// The node barrier's Security Officer registry over a real QUIC connection:
// real dispatch authorization and a REAL rbac.RBACAuthorizer over the REAL
// built-in roles. The only double is the authenticator, standing in for the
// mTLS handshake.
//
// No build constraint: generateCredentialE2ETLS and credentialE2ERoundTrip
// (handlers_credentials_e2e_test.go) are unconstrained.

package quic

import (
	"crypto/tls"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestNodeOfficerScope: the node barrier is a platform singleton, so only the
// system tenant may register, list or revoke its unseal or recovery holders.
// A tenant's SO, and a tenant Admin its own tenant granted the holder
// permissions, are refused before the barrier service is reached.
func TestNodeOfficerScope(t *testing.T) {
	register, err := proto.Marshal(&pb.BarrierOfficerRegisterRequest{Username: "planted", CsrPem: []byte("csr")})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	revoke, err := proto.Marshal(&pb.BarrierOfficerRevokeRequest{Domain: "unseal", Username: "bob", SoPin: soTestPIN})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	ops := []struct {
		method  string
		payload []byte
		hits    func(b *authtest.Barrier) int64
	}{
		{"barrier.OfficerRegister", register, (*authtest.Barrier).OfficerRegistrations},
		{"barrier.RecoveryOfficerRegister", register, (*authtest.Barrier).RecoveryOfficerRegistrations},
		{"barrier.OfficerList", nil, (*authtest.Barrier).OfficerReads},
		// Revocation is a rekey that removes a holder; the service checks
		// the SO PIN.
		{"barrier.OfficerRevoke", revoke, (*authtest.Barrier).Revocations},
	}
	for _, op := range ops {
		roles := authtest.BuiltInRoles(t, tenantid.System, authtest.NodeOfficerTenant)
		for _, c := range authtest.NodeOfficerCallers(t, roles) {
			t.Run(op.method+"/"+c.Name, func(t *testing.T) {
				caller := authtest.NewFixedAuthenticator(c.Identity)
				barrier := &authtest.Barrier{PINs: authtest.BarrierPINBackend(t, soTestPIN)}
				serverCfg, clientCfg := generateCredentialE2ETLS(t)
				serverCfg.ClientAuth = tls.RequireAnyClientCert
				clientCfg.Certificates = serverCfg.Certificates
				srv := NewServer(nil, nil, "127.0.0.1:0", WithTLS(serverCfg),
					WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))),
					WithBarrierService(barrier))
				if err := srv.Start(); err != nil {
					t.Fatalf("start server: %v", err)
				}
				t.Cleanup(srv.Stop)

				status, _ := credentialE2ERoundTrip(t, srv.Addr(), clientCfg, op.method, op.payload)
				want, calls := uint16(wire.StatusPermissionDenied), int64(0)
				if c.Admitted {
					want, calls = wire.StatusOK, 1
				}
				if status != want {
					t.Fatalf("status = %s, want %s", wire.StatusName(status), wire.StatusName(want))
				}
				if got := op.hits(barrier); got != calls {
					t.Fatalf("barrier calls = %d, want %d", got, calls)
				}
			})
		}
	}
}

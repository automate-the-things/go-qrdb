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
	"google.golang.org/grpc/metadata"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// SOStartFunc starts the transport under test with mw as its auth
// middleware, gate as its SO dual-factor gate (nil: off), pins as its barrier
// PIN backend and barrier as its barrier service, and returns a client
// connection to it. It registers its own cleanup.
type SOStartFunc func(t *testing.T, mw *authmw.AuthMiddleware, gate *authmw.SOGate, pins pin.PINBackend, barrier service.BarrierServicer) *grpc.ClientConn

const (
	soTenant      = tenantid.System
	soOtherTenant = "acme"
	soPIN         = "correct horse battery staple"
)

type soFixture struct {
	caller  *authtest.FixedAuthenticator
	barrier *authtest.Barrier
	client  pb.QRDBServiceClient
}

func newSOFixture(t *testing.T, start SOStartFunc, gated bool) *soFixture {
	t.Helper()
	caller := authtest.NewFixedAuthenticator(authtest.SOIdentity(soTenant, "officer"))
	roles := authtest.BuiltInRoles(t, soTenant, soOtherTenant)
	mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))
	var gate *authmw.SOGate
	if gated {
		gate = authmw.NewSOGate(roles, authtest.SOVerifier(t, soPIN, soTenant, soOtherTenant), audit.NewRingBuffer(64), audit.FailClosed, nil)
	}
	barrier := &authtest.Barrier{PINs: authtest.BarrierPINBackend(t, soPIN)}
	conn := start(t, mw, gate, authtest.BarrierPINBackend(t, soPIN), barrier)
	return &soFixture{caller: caller, barrier: barrier, client: pb.NewQRDBServiceClient(conn)}
}

// rekey opens one BarrierRekeyStart round as id, presenting pin in the SO PIN metadata
// entry when pin is non-empty.
func (f *soFixture) rekey(t *testing.T, id *auth.Identity, pin string) error {
	t.Helper()
	f.caller.Set(id)
	ctx := callCtx(t)
	if pin != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, authmw.SOPINMetadataKey, pin)
	}
	_, err := f.client.BarrierRekeyStart(ctx, &pb.BarrierRekeyStartRequest{Domain: "unseal", Threshold: 2, SoPin: soPIN})
	return err
}

// SODualFactor is the SO dual-factor conformance suite for the transports that
// serve the QRDBService protobuf API. With the gate on, a barrier rekey
// (seal:rekey, in SOPermissions) needs a caller holding the SO role by
// identifier AND the SO PIN; with it off, the same RBAC-admitted non-SO caller
// is served, which is what makes the gate -- not the authorizer -- the thing
// the gated cases prove.
func SODualFactor(t *testing.T, start SOStartFunc) {
	t.Run("officer with PIN is served", func(t *testing.T) {
		f := newSOFixture(t, start, true)
		if err := f.rekey(t, authtest.SOIdentity(soTenant, "officer"), soPIN); err != nil {
			t.Fatalf("rekey: %v", err)
		}
		if f.barrier.Rekeys() != 1 {
			t.Fatalf("rekeys = %d, want 1", f.barrier.Rekeys())
		}
	})
	t.Run("officer without PIN is refused", func(t *testing.T) {
		f := newSOFixture(t, start, true)
		wantCode(t, "rekey without PIN", f.rekey(t, authtest.SOIdentity(soTenant, "officer"), ""), codes.Unauthenticated)
		if f.barrier.Rekeys() != 0 {
			t.Fatal("a refused rekey reached the service")
		}
	})
	t.Run("officer with wrong PIN is refused", func(t *testing.T) {
		f := newSOFixture(t, start, true)
		wantCode(t, "rekey with wrong PIN", f.rekey(t, authtest.SOIdentity(soTenant, "officer"), "wrong"), codes.Unauthenticated)
		if f.barrier.Rekeys() != 0 {
			t.Fatal("a refused rekey reached the service")
		}
	})
	t.Run("authorized non-SO caller is refused", func(t *testing.T) {
		f := newSOFixture(t, start, true)
		id := authtest.GrantedNonSOIdentity(soTenant, "token", permission.SealRekey)
		wantCode(t, "non-SO rekey", f.rekey(t, id, soPIN), codes.PermissionDenied)
		if f.barrier.Rekeys() != 0 {
			t.Fatal("a refused rekey reached the service")
		}
	})
	t.Run("a tenant's SO is refused on the node barrier", func(t *testing.T) {
		// The node barrier is a platform singleton: an SO of tenant acme,
		// presenting acme's own valid PIN, must not rekey it (go-qrdb#569 N2).
		f := newSOFixture(t, start, true)
		wantCode(t, "tenant SO rekey", f.rekey(t, authtest.SOIdentity(soOtherTenant, "acme-officer"), soPIN), codes.PermissionDenied)
		if f.barrier.Rekeys() != 0 {
			t.Fatal("a tenant SO rekeyed the node barrier")
		}
	})
	t.Run("a gate with no auth middleware fails closed", func(t *testing.T) {
		// With nothing to authenticate the caller there is no SO to admit:
		// the gate refuses, it is not skipped (go-qrdb#569 N5).
		roles := authtest.BuiltInRoles(t, soTenant)
		gate := authmw.NewSOGate(roles, authtest.SOVerifier(t, soPIN, soTenant), audit.NewRingBuffer(64), audit.FailClosed, nil)
		barrier := &authtest.Barrier{PINs: authtest.BarrierPINBackend(t, soPIN)}
		client := pb.NewQRDBServiceClient(start(t, nil, gate, authtest.BarrierPINBackend(t, soPIN), barrier))
		ctx := metadata.AppendToOutgoingContext(callCtx(t), authmw.SOPINMetadataKey, soPIN)
		_, err := client.BarrierRekeyStart(ctx, &pb.BarrierRekeyStartRequest{Domain: "unseal", Threshold: 2, SoPin: soPIN})
		if barrier.Rekeys() != 0 {
			t.Fatal("the gate was skipped for want of an auth middleware")
		}
		wantCode(t, "rekey through a gate with no auth", err, codes.PermissionDenied)
	})
	t.Run("gate off serves the same non-SO caller", func(t *testing.T) {
		f := newSOFixture(t, start, false)
		id := authtest.GrantedNonSOIdentity(soTenant, "token", permission.SealRekey)
		if err := f.rekey(t, id, ""); err != nil {
			t.Fatalf("rekey with the gate off: %v", err)
		}
		if f.barrier.Rekeys() != 1 {
			t.Fatalf("rekeys = %d, want 1", f.barrier.Rekeys())
		}
	})
}

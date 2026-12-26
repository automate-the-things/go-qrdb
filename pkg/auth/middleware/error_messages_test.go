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

package middleware

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Every refusal names what failed, and the operator-access refusals classify
// as the failure they wrap.
func TestErrorMessages_NameTheFailure(t *testing.T) {
	cause := errors.New("store down")
	for _, tc := range []struct {
		err  error
		want []string
	}{
		{&AwaitingAdminCredentialError{}, []string{"awaiting admin credential", "qrdb init"}},
		{&TenantOwnerUnresolvedError{TenantID: "acme"}, []string{`"acme"`}},
		{&TenantOwnerUnresolvedError{TenantID: "acme", Err: cause}, []string{`"acme"`, "store down"}},
		{&TenantStatusUnavailableError{TenantID: "acme", Err: cause}, []string{"acme", "store down"}},
		{&CertSerialUnresolvableError{Serial: "0a1b"}, []string{"0a1b"}},
		{&FirstInitCertificateMismatchError{TenantID: "acme"}, []string{"acme", "its first admin", "<no peer certificate>"}},
		{&FirstInitCertificateMismatchError{TenantID: "acme", Username: "alice", PresentedThumbprint: "ff00"}, []string{"its first admin alice", "ff00"}},
		{&FirstInitNotOnboardedError{TenantID: "acme"}, []string{"acme", "no first admin"}},
		{&OperatorAccessRefusedError{TenantID: "acme", Policy: tenant.ClusterIsolationPolicy("strict")}, []string{`"acme"`, "isolation policy is strict"}},
		{&OperatorAccessUnresolvedError{TenantID: "acme"}, []string{`"acme"`, "unresolved"}},
		{&OperatorAccessUnresolvedError{TenantID: "acme", Err: cause}, []string{"store down"}},
		{&OperatorAccessUnauditedError{TenantID: "acme", Trail: "tenant"}, []string{`"acme"`, "tenant trail"}},
		{&OperatorAccessUnauditedError{TenantID: "acme", Trail: "operator", Err: cause}, []string{"operator trail", "store down"}},
	} {
		msg := tc.err.Error()
		for _, w := range tc.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%T.Error() = %q; want it to contain %q", tc.err, msg, w)
			}
		}
	}
	if !errors.Is(&OperatorAccessRefusedError{}, auth.ErrUnauthorized) {
		t.Error("OperatorAccessRefusedError does not classify as unauthorized")
	}
	if !errors.Is(&OperatorAccessUnresolvedError{Err: cause}, cause) {
		t.Error("OperatorAccessUnresolvedError does not unwrap its cause")
	}
	if !errors.Is(&OperatorAccessUnauditedError{Err: cause}, cause) {
		t.Error("OperatorAccessUnauditedError does not unwrap its cause")
	}
}

// The gRPC remote-address interceptor carries the peer's address into the
// handler's context, and leaves a peerless context unchanged.
func TestRemoteAddrUnaryInterceptor(t *testing.T) {
	addr := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4242}
	ctx := peer.NewContext(context.Background(), &peer.Peer{Addr: addr})
	_, err := RemoteAddrUnaryInterceptor(ctx, nil, &grpc.UnaryServerInfo{}, func(ctx context.Context, _ any) (any, error) {
		if got, ok := auth.RemoteAddrFromContext(ctx); !ok || got != addr.String() {
			t.Errorf("remote addr = %q, %v; want %q", got, ok, addr.String())
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := auth.RemoteAddrFromContext(InjectGRPCRemoteAddr(context.Background())); ok {
		t.Error("a peerless context gained a remote address")
	}
}

// StrictSeparation reports the configured posture; a nil middleware reports
// the standard one.
func TestStrictSeparation(t *testing.T) {
	var nilMW *AuthMiddleware
	if nilMW.StrictSeparation() {
		t.Error("nil middleware reports strict separation")
	}
	if !(&AuthMiddleware{strictSeparation: true}).StrictSeparation() {
		t.Error("strict middleware reports the standard posture")
	}
}

// A public QUIC method is never permission-mapped, and neither registration
// may be repeated or crossed.
func TestQUICMethodRegistry_RegisterPublic(t *testing.T) {
	r := NewQUICMethodRegistry()
	r.RegisterPublic("health")
	if !r.IsPublic("health") {
		t.Fatal("health is not public")
	}
	if _, ok := r.Lookup("health"); ok {
		t.Fatal("a public method is permission-mapped")
	}
	r.Register("query", "db:read")
	mustPanic(t, "duplicate public", func() { r.RegisterPublic("health") })
	mustPanic(t, "mapped then public", func() { r.RegisterPublic("query") })
	mustPanic(t, "public then mapped", func() { r.Register("health", "db:read") })
}

func mustPanic(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Errorf("%s: no panic", name)
		}
	}()
	fn()
}

// A middleware with no public limiter wired admits a public request.
func TestAdmit_PublicUnwiredAdmits(t *testing.T) {
	call := Call{
		Method:     "GET /v1/health",
		Transport:  TransportREST,
		Permission: "public:health",
		Public:     true,
		Source:     "192.0.2.1:5555",
	}
	var nilMW *AuthMiddleware
	if err := nilMW.Admit(context.Background(), call); err != nil {
		t.Fatalf("nil middleware refused a public request: %v", err)
	}
	if err := (&AuthMiddleware{}).Admit(context.Background(), call); err != nil {
		t.Fatalf("unwired limiter refused a public request: %v", err)
	}
	restRouteNoop(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/health", nil))
}

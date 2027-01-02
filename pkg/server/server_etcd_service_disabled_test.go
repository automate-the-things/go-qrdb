//go:build qrdb_etcd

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

package server

import (
	"context"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// serviceLoginPeer authenticates every request as login, each with an identity
// of its own.
type serviceLoginPeer struct {
	t     *testing.T
	login auth.ServiceLogin
}

func (p serviceLoginPeer) Name() string { return "mtls" }

func (p serviceLoginPeer) Authenticate(context.Context) (*auth.Identity, error) {
	return authtest.ServiceIdentity(p.t, p.login), nil
}

// TestEtcdListener_DisabledServiceEndsTheConnection: once a service principal
// is disabled, its idle watch and keep-alive streams end with the typed
// refusal and its next request on the same connection is refused, while a
// request before the change was served.
func TestEtcdListener_DisabledServiceEndsTheConnection(t *testing.T) {
	login := auth.ServiceLogin{TenantID: "acme", PrincipalID: "sp-1", CredentialID: "cred-1", Name: "billing"}
	services := &authtest.Services{Logins: map[string]auth.ServiceLogin{login.CredentialID: login}}
	f := newEtcdScopeFixture(t, false, WithAuthMiddleware(authmw.New(allowAll{},
		authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(serviceLoginPeer{t: t, login: login}),
		authmw.WithServiceCredentials(services))))
	// The streams stay idle, so no engine behind them is called.
	f.reg.Register("default", &DatabaseServices{Name: "default", KV: f.shared, MVCC: f.shared, Transaction: &sharedTxn{m: f.shared},
		Watch: struct{ service.WatchServicer }{}, Lease: struct{ service.LeaseServicer }{}})
	etcdSrv, err := startEtcd(f.srv, "acme", "app", &database.EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("startEtcd: %v", err)
	}
	t.Cleanup(func() { stopEtcd(etcdSrv) })
	conn, err := grpc.NewClient(etcdSrv.Addr(), grpc.WithTransportCredentials(credentials.NewTLS(f.clientTLS)))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	watch, err := pb.NewWatchClient(conn).Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	alive, err := pb.NewLeaseClient(conn).LeaseKeepAlive(ctx)
	if err != nil {
		t.Fatalf("LeaseKeepAlive: %v", err)
	}
	get := func() error {
		_, err := pb.NewKVClient(conn).Range(ctx, &pb.RangeRequest{Key: []byte("visible")})
		return err
	}
	if err := get(); err != nil {
		t.Fatalf("Range before the change: %v", err)
	}

	services.Disable(login.CredentialID)
	if err := get(); status.Code(err) != codes.Unauthenticated {
		t.Errorf("Range after the change = %v, want Unauthenticated", err)
	}
	if _, err := watch.Recv(); status.Code(err) != codes.Unauthenticated {
		t.Errorf("idle watch = %v, want Unauthenticated", err)
	}
	if _, err := alive.Recv(); status.Code(err) != codes.Unauthenticated {
		t.Errorf("idle keep-alive = %v, want Unauthenticated", err)
	}
}

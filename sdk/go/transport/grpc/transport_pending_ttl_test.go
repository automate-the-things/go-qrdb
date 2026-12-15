// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package grpc

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	googlegrpc "google.golang.org/grpc"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A negative TTL is refused before it is cut to whole seconds: "-500ms"
// would otherwise truncate to 0 on the wire and create an account that never
// expires.
func TestGRPCUser_CreateUser_RefusesNegativePendingTTL(t *testing.T) {
	addr, stop := startUserRoleCertServer(t)
	defer stop()
	tr, cleanup := connectUserTransport(t, addr)
	defer cleanup()

	for _, ttl := range []string{"-500ms", "-1ns", "-2s"} {
		t.Run(ttl, func(t *testing.T) {
			u, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
				WithoutEmailLoginKey: true, Username: "neg", TenantID: "system",
				Pending: true, PendingTTL: ttl,
			})
			var neg *transport.NegativePendingTTLError
			if !errors.As(err, &neg) {
				t.Fatalf("CreateUser(pending_ttl=%s) = %v, %v; want NegativePendingTTLError", ttl, u, err)
			}
		})
	}
}

// The gRPC wire carries whole seconds, so a positive TTL that is not a whole
// number of seconds would truncate: early expiry, or none under one second.
// The client refuses it before sending.
func TestGRPCUser_CreateUser_RefusesFractionalPendingTTL(t *testing.T) {
	addr, stop := startUserRoleCertServer(t)
	defer stop()
	tr, cleanup := connectUserTransport(t, addr)
	defer cleanup()

	for _, ttl := range []string{"500ms", "1ns", "999ms", "1500ms", "1999ms"} {
		t.Run(ttl, func(t *testing.T) {
			u, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
				WithoutEmailLoginKey: true, Username: "sub", TenantID: "system",
				Pending: true, PendingTTL: ttl,
			})
			var sub *transport.FractionalPendingTTLError
			if !errors.As(err, &sub) {
				t.Fatalf("CreateUser(pending_ttl=%s) = %v, %v; want FractionalPendingTTLError", ttl, u, err)
			}
		})
	}
}

// olderUserServicer stands in for a base-version server, which predates the
// pending-user TTL: protobuf drops the unknown pending_ttl_seconds, so it
// creates the pending account the request asks for and never sets an expiry.
// It keeps the accounts it holds so a test can see what survives.
type olderUserServicer struct {
	fakeUserServicer
	mu     sync.Mutex
	nextID uint64
	live   map[uint64]*user.User
}

func (o *olderUserServicer) CreateUser(_ context.Context, req *user.CreateUserRequest) (*user.User, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.nextID++
	lc := user.LifecycleActive
	if req.Pending {
		lc = user.LifecyclePending
	}
	u := &user.User{ID: o.nextID, Username: req.Username, TenantID: req.TenantID, Lifecycle: lc,
		CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}
	if o.live == nil {
		o.live = map[uint64]*user.User{}
	}
	o.live[u.ID] = u
	return u, nil
}

func (o *olderUserServicer) DeleteUser(_ context.Context, id uint64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.live, id)
	return nil
}

func (o *olderUserServicer) survivors() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.live)
}

func (o *olderUserServicer) creates() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return int(o.nextID)
}

// capabilityReport is the admin service of the double: Capabilities answers
// with ActiveFeatures active (nil is a server that predates the list) and
// Health with ok; nothing else is called.
type capabilityReport struct {
	service.AdminServicer
	active []string
}

func (c capabilityReport) Capabilities(context.Context) (*capabilities.Capabilities, error) {
	return &capabilities.Capabilities{KV: true, ActiveFeatures: c.active}, nil
}

func (c capabilityReport) Health(context.Context) (*service.HealthStatus, error) {
	return &service.HealthStatus{Status: "ok", Leader: true}, nil
}

// startOlderUserServer serves older behind a capability report listing
// active, and returns a connected transport.
func startOlderUserServer(t *testing.T, older *olderUserServicer, active []string) transport.UserClient {
	t.Helper()
	srv := googlegrpc.NewServer()
	grpcpkg.RegisterService(srv, nil, capabilityReport{active: active}, grpcpkg.WithRegisterUserService(older))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	tr, cleanup := connectUserTransport(t, lis.Addr().String())
	t.Cleanup(cleanup)
	return tr
}

// TestGRPCUser_CreateUser_OlderServerRefusesPendingTTL is the rolling-upgrade
// case (docs/rolling-upgrades/engineering.md T8, clause (5)): the server's
// capability report has no active-feature list, so a TTL-bearing create is
// refused with *CapabilityUnsupportedError before it is sent and no account
// exists, while a create without a TTL still succeeds against the same server.
func TestGRPCUser_CreateUser_OlderServerRefusesPendingTTL(t *testing.T) {
	older := &olderUserServicer{}
	tr := startOlderUserServer(t, older, nil)

	u, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "ttl", TenantID: "system",
		Pending: true, PendingTTL: "24h",
	})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || u != nil {
		t.Fatalf("CreateUser(pending_ttl=24h) on an older server = %+v, %v; want CapabilityUnsupportedError", u, err)
	}
	if n := older.creates(); n != 0 {
		t.Fatalf("the older server received %d create(s); want 0: the TTL must not be sent", n)
	}

	if _, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "nottl", TenantID: "system", Pending: true,
	}); err != nil {
		t.Fatalf("CreateUser without a TTL on an older server: %v", err)
	}
}

// TestGRPCUser_CreateUser_DroppedPendingTTLUndone keeps the post-response
// check: a server that lists pending-user-ttl and still answers without an
// expiry has its unexpiring account deleted, and the create fails with
// *CapabilityUnsupportedError.
func TestGRPCUser_CreateUser_DroppedPendingTTLUndone(t *testing.T) {
	older := &olderUserServicer{}
	tr := startOlderUserServer(t, older, []string{"pending-user-ttl"})

	u, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "ttl", TenantID: "system",
		Pending: true, PendingTTL: "24h",
	})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || u != nil {
		t.Fatalf("CreateUser(pending_ttl=24h) answered without an expiry = %+v, %v; want CapabilityUnsupportedError", u, err)
	}
	if creates, live := older.creates(), older.survivors(); creates != 1 || live != 0 {
		t.Fatalf("creates=%d live=%d; want the one create sent and undone", creates, live)
	}
}

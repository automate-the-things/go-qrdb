// Copyright 2026 Jeremy Hahn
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

package mcp

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// olderUserSvc stands in for a base-version server, which predates the
// pending-user TTL: it ignores the unknown pending_ttl argument, creates the
// pending account the request asks for and never sets an expiry. It keeps
// the accounts it holds so a test can see what survives.
type olderUserSvc struct {
	*mockUserSvc
	liveMu sync.Mutex
	nextID uint64
	live   map[uint64]bool
}

func (o *olderUserSvc) CreateUser(_ context.Context, req *user.CreateUserRequest) (*user.User, error) {
	o.liveMu.Lock()
	defer o.liveMu.Unlock()
	o.nextID++
	o.live[o.nextID] = true
	lc := user.LifecycleActive
	if req.Pending {
		lc = user.LifecyclePending
	}
	return &user.User{ID: o.nextID, Username: req.Username, TenantID: req.TenantID, Lifecycle: lc,
		CreatedAt: time.Unix(1700000000, 0), UpdatedAt: time.Unix(1700000000, 0)}, nil
}

func (o *olderUserSvc) DeleteUser(_ context.Context, id uint64) error {
	o.liveMu.Lock()
	defer o.liveMu.Unlock()
	delete(o.live, id)
	return nil
}

func (o *olderUserSvc) counts() (creates, live int) {
	o.liveMu.Lock()
	defer o.liveMu.Unlock()
	return int(o.nextID), len(o.live)
}

// connectOlderUsers serves older behind an admin service whose capability
// report lists active (nil is a server that predates the list).
func connectOlderUsers(t *testing.T, older *olderUserSvc, active []string) *Transport {
	t.Helper()
	roles := newMockRoleSvc()
	roles.getResp.TenantID = "system"
	admin := newMockAdminService()
	admin.activeFeatures = active
	srv := mcpapi.NewServer(newMockKVService(), admin, ":0",
		mcpapi.WithUserService(older), mcpapi.WithRoleService(roles))
	tr, err := NewInProcess(srv.MCPServer())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// TestTransport_CreateUser_OlderServerRefusesPendingTTL is the rolling-upgrade
// case (docs/rolling-upgrades/engineering.md T8, clause (5)): the server's
// capability report has no active-feature list, so a TTL-bearing create is
// refused with *CapabilityUnsupportedError before the tool call is sent,
// while a create without a TTL still succeeds against the same server.
func TestTransport_CreateUser_OlderServerRefusesPendingTTL(t *testing.T) {
	older := &olderUserSvc{mockUserSvc: newMockUserSvc(), live: map[uint64]bool{}}
	tr := connectOlderUsers(t, older, nil)

	u, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "ttl", TenantID: "system",
		Pending: true, PendingTTL: "24h",
	})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || u != nil {
		t.Fatalf("CreateUser(pending_ttl=24h) on an older server = %+v, %v; want CapabilityUnsupportedError", u, err)
	}
	if creates, _ := older.counts(); creates != 0 {
		t.Fatalf("the older server received %d create(s); want 0: the TTL must not be sent", creates)
	}

	if _, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "nottl", TenantID: "system", Pending: true,
	}); err != nil {
		t.Fatalf("CreateUser without a TTL on an older server: %v", err)
	}
}

// TestTransport_CreateUser_DroppedPendingTTLUndone keeps the post-response
// check: a server that lists pending-user-ttl and still answers without an
// expiry has its unexpiring account deleted, and the create fails with
// *CapabilityUnsupportedError.
func TestTransport_CreateUser_DroppedPendingTTLUndone(t *testing.T) {
	older := &olderUserSvc{mockUserSvc: newMockUserSvc(), live: map[uint64]bool{}}
	tr := connectOlderUsers(t, older, []string{"pending-user-ttl"})

	u, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "ttl", TenantID: "system",
		Pending: true, PendingTTL: "24h",
	})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || u != nil {
		t.Fatalf("CreateUser(pending_ttl=24h) answered without an expiry = %+v, %v; want CapabilityUnsupportedError", u, err)
	}
	if creates, live := older.counts(); creates != 1 || live != 0 {
		t.Fatalf("creates=%d live=%d; want the one create sent and undone", creates, live)
	}
}

// A negative or malformed TTL is refused before the tool call leaves the
// client: an older server ignores pending_ttl, so sending it would create a
// pending account that never expires while EnforcePendingTTL, unable to
// parse the TTL, reported success.
func TestTransport_CreateUser_InvalidPendingTTLNeverSent(t *testing.T) {
	older := &olderUserSvc{mockUserSvc: newMockUserSvc(), live: map[uint64]bool{}}
	roles := newMockRoleSvc()
	roles.getResp.TenantID = "system"
	tr, cleanup := connectAuthInProcess(t, older, roles, nil)
	defer cleanup()

	for _, ttl := range []string{"-1h", "-500ms", "soon"} {
		u, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
			WithoutEmailLoginKey: true, Username: "ttl", TenantID: "system",
			Pending: true, PendingTTL: ttl,
		})
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || u != nil {
			t.Fatalf("CreateUser(pending_ttl=%q) = %+v, %v; want a RequestError", ttl, u, err)
		}
	}
	older.liveMu.Lock()
	n := len(older.live)
	older.liveMu.Unlock()
	if n != 0 {
		t.Fatalf("%d pending account(s) created on the older server; want 0", n)
	}
}

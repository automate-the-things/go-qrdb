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

package quic

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// droppingUsers makes srv a base-version user API: user.Create ignores the
// unknown pendingTtl field, so it creates the pending account and never
// reports an expiry; user.Delete removes it. counts reports how many creates
// arrived and how many accounts are still live.
func droppingUsers(srv *e2eServer) (counts func() (creates, live int)) {
	var mu sync.Mutex
	alive := map[uint64]bool{}
	var nextID uint64
	srv.SetResponder("user.Create", func(payload []byte) (uint16, []byte) {
		var req struct {
			Username string `json:"username"`
			Pending  bool   `json:"pending"`
		}
		_ = json.Unmarshal(payload, &req)
		mu.Lock()
		defer mu.Unlock()
		nextID++
		alive[nextID] = true
		lc := "active"
		if req.Pending {
			lc = "pending"
		}
		return wire.StatusOK, userJSON(&userWireResponse{ID: nextID, Username: req.Username, Lifecycle: lc})
	})
	srv.SetResponder("user.Delete", func(payload []byte) (uint16, []byte) {
		var req deleteUserWireRequest
		_ = json.Unmarshal(payload, &req)
		mu.Lock()
		defer mu.Unlock()
		delete(alive, req.ID)
		return wire.StatusOK, nil
	})
	return func() (int, int) {
		mu.Lock()
		defer mu.Unlock()
		return int(nextID), len(alive)
	}
}

// capabilityReport answers admin.Capabilities with active as the
// active-feature list (nil is a server that predates the list).
func capabilityReport(t *testing.T, srv *e2eServer, active []string) {
	t.Helper()
	body := mustMarshal(&pb.CapabilitiesResponse{Kv: true, ActiveFeatures: active})
	srv.SetResponder("admin.Capabilities", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, body
	})
}

// TestE2E_CreateUser_OlderServerRefusesPendingTTL is the rolling-upgrade
// case (docs/rolling-upgrades/engineering.md T8, clause (5)): the server's
// capability report has no active-feature list, so a TTL-bearing create is
// refused with *CapabilityUnsupportedError before it is sent, while a create
// without a TTL still succeeds against the same server.
func TestE2E_CreateUser_OlderServerRefusesPendingTTL(t *testing.T) {
	srv, tr := startE2EServer(t)
	counts := droppingUsers(srv)
	capabilityReport(t, srv, nil)

	u, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "ttl", Pending: true, PendingTTL: "24h",
	})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || u != nil {
		t.Fatalf("CreateUser(pending_ttl=24h) on an older server = %+v, %v; want CapabilityUnsupportedError", u, err)
	}
	if creates, _ := counts(); creates != 0 {
		t.Fatalf("the older server received %d create(s); want 0: the TTL must not be sent", creates)
	}

	if _, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "nottl", Pending: true,
	}); err != nil {
		t.Fatalf("CreateUser without a TTL on an older server: %v", err)
	}
}

// TestE2E_CreateUser_DroppedPendingTTLUndone keeps the post-response check: a
// server that lists pending-user-ttl and still answers without an expiry has
// its unexpiring account deleted, and the create fails with
// *CapabilityUnsupportedError.
func TestE2E_CreateUser_DroppedPendingTTLUndone(t *testing.T) {
	srv, tr := startE2EServer(t)
	counts := droppingUsers(srv)
	capabilityReport(t, srv, []string{"pending-user-ttl"})

	u, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "ttl", Pending: true, PendingTTL: "24h",
	})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || u != nil {
		t.Fatalf("CreateUser(pending_ttl=24h) answered without an expiry = %+v, %v; want CapabilityUnsupportedError", u, err)
	}
	if creates, live := counts(); creates != 1 || live != 0 {
		t.Fatalf("creates=%d live=%d; want the one create sent and undone", creates, live)
	}
}

// TestE2E_CreateUser_ZeroPendingTTLOmitted: a TTL that parses to zero is no
// expiry, like an omitted one, so the user.Create payload carries no
// pendingTTL field at all (clause (5): an older server would drop it) and the
// capability report is never read.
func TestE2E_CreateUser_ZeroPendingTTLOmitted(t *testing.T) {
	srv, tr := startE2EServer(t)
	var mu sync.Mutex
	var payloads []map[string]any
	srv.SetResponder("user.Create", func(payload []byte) (uint16, []byte) {
		var body map[string]any
		_ = json.Unmarshal(payload, &body)
		mu.Lock()
		payloads = append(payloads, body)
		mu.Unlock()
		return wire.StatusOK, userJSON(&userWireResponse{ID: 1, Username: "zero", Lifecycle: "pending"})
	})
	srv.SetResponder("admin.Capabilities", func(_ []byte) (uint16, []byte) {
		t.Error("the capability report was read for a zero TTL")
		return wire.StatusError, nil
	})

	for _, ttl := range []string{"0s", "0h", "0"} {
		if _, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
			WithoutEmailLoginKey: true, Username: "zero", Pending: true, PendingTTL: ttl,
		}); err != nil {
			t.Fatalf("CreateUser(pending_ttl=%q): %v", ttl, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(payloads) != 3 {
		t.Fatalf("%d create(s) arrived; want 3", len(payloads))
	}
	for i, body := range payloads {
		if v, ok := body["pendingTTL"]; ok {
			t.Fatalf("create %d carried pendingTTL=%v on the wire; want the field absent", i, v)
		}
		if body["pending"] != true {
			t.Fatalf("create %d lost pending: %v", i, body)
		}
	}
}

// TestE2E_CreateUser_CapabilityReadDeniedRefuses covers a caller refused the
// report on its permissions (a server that predates the users:create grant
// of admin:capabilities): the TTL is not confirmed, so the create is refused
// with *CapabilityUnsupportedError before it is sent; no account is left
// that a caller without users:delete could not undo.
func TestE2E_CreateUser_CapabilityReadDeniedRefuses(t *testing.T) {
	srv, tr := startE2EServer(t)
	counts := droppingUsers(srv)
	srv.SetResponder("admin.Capabilities", func(_ []byte) (uint16, []byte) {
		return wire.StatusPermissionDenied, []byte("permission denied")
	})

	u, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "ttl", Pending: true, PendingTTL: "24h",
	})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || u != nil {
		t.Fatalf("CreateUser(pending_ttl=24h) with the report denied = %+v, %v; want CapabilityUnsupportedError", u, err)
	}
	if creates, _ := counts(); creates != 0 {
		t.Fatalf("%d create(s) sent; want 0: an unconfirmed TTL must not be sent", creates)
	}
}

// A negative or malformed TTL is refused before the request leaves the
// client: an older server ignores pendingTtl, so sending it would create a
// pending account that never expires while EnforcePendingTTL, unable to
// parse the TTL, reported success.
func TestE2E_CreateUser_InvalidPendingTTLNeverSent(t *testing.T) {
	srv, tr := startE2EServer(t)
	var mu sync.Mutex
	creates := 0
	srv.SetResponder("user.Create", func(payload []byte) (uint16, []byte) {
		mu.Lock()
		defer mu.Unlock()
		creates++
		return wire.StatusOK, userJSON(&userWireResponse{ID: 1, Username: "ttl", Lifecycle: "pending"})
	})

	for _, ttl := range []string{"-1h", "-500ms", "soon"} {
		u, err := tr.CreateUser(context.Background(), &transport.CreateUserRequest{
			WithoutEmailLoginKey: true, Username: "ttl", Pending: true, PendingTTL: ttl,
		})
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || u != nil {
			t.Fatalf("CreateUser(pending_ttl=%q) = %+v, %v; want a RequestError", ttl, u, err)
		}
	}
	mu.Lock()
	n := creates
	mu.Unlock()
	if n != 0 {
		t.Fatalf("%d create request(s) reached the older server; want 0", n)
	}
}

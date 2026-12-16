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

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// droppingUsers serves a base-version user API on rs: POST /users ignores the
// unknown pending_ttl field, so it creates the pending account and never
// reports an expiry; DELETE /users/{id} removes it. counts reports how many
// creates arrived and how many accounts are still live.
func droppingUsers(rs *routerServer) (counts func() (creates, live int)) {
	var mu sync.Mutex
	alive := map[uint64]bool{}
	var nextID uint64
	rs.handle(exactPath(http.MethodPost, "/users"), func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Username string `json:"username"`
			Pending  bool   `json:"pending"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		nextID++
		id := nextID
		alive[id] = true
		mu.Unlock()
		lc := "active"
		if req.Pending {
			lc = "pending"
		}
		writeJSON(w, &transport.User{ID: id, Username: req.Username, Lifecycle: lc})
	})
	rs.handle(func(r *http.Request) bool {
		return r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/users/")
	}, func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.ParseUint(strings.TrimPrefix(r.URL.Path, "/users/"), 10, 64)
		mu.Lock()
		delete(alive, id)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	return func() (int, int) {
		mu.Lock()
		defer mu.Unlock()
		return int(nextID), len(alive)
	}
}

// capabilityReport serves GET /capabilities with active as its
// active-feature list (nil is a server that predates the list).
func capabilityReport(rs *routerServer, active []string) {
	rs.handle(exactPath(http.MethodGet, "/capabilities"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.CapabilitiesResponse{KV: true, ActiveFeatures: active})
	})
}

// TestRESTCreateUser_OlderServerRefusesPendingTTL is the rolling-upgrade
// case (docs/rolling-upgrades/engineering.md T8, clause (5)): the server's
// capability report has no active-feature list, so a TTL-bearing create is
// refused with *CapabilityUnsupportedError before it is sent, while a create
// without a TTL still succeeds against the same server.
func TestRESTCreateUser_OlderServerRefusesPendingTTL(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	counts := droppingUsers(rs)
	capabilityReport(rs, nil)

	u, err := rt.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "ttl", Pending: true, PendingTTL: "24h",
	})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || u != nil {
		t.Fatalf("CreateUser(pending_ttl=24h) on an older server = %+v, %v; want CapabilityUnsupportedError", u, err)
	}
	if creates, _ := counts(); creates != 0 {
		t.Fatalf("the older server received %d create(s); want 0: the TTL must not be sent", creates)
	}

	if _, err := rt.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "nottl", Pending: true,
	}); err != nil {
		t.Fatalf("CreateUser without a TTL on an older server: %v", err)
	}
}

// TestRESTCreateUser_DroppedPendingTTLUndone keeps the post-response check: a
// server that lists pending-user-ttl and still answers without an expiry has
// its unexpiring account deleted, and the create fails with
// *CapabilityUnsupportedError.
func TestRESTCreateUser_DroppedPendingTTLUndone(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	counts := droppingUsers(rs)
	capabilityReport(rs, []string{"pending-user-ttl"})

	u, err := rt.CreateUser(context.Background(), &transport.CreateUserRequest{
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

// TestRESTCreateUser_CapabilityReadDeniedRefuses covers a caller refused the
// report on its permissions (a server that predates the users:create grant
// of admin:capabilities): the TTL is not confirmed, so the 403 refuses the
// create with *CapabilityUnsupportedError before it is sent; no account is
// left that a caller without users:delete could not undo.
func TestRESTCreateUser_CapabilityReadDeniedRefuses(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	counts := droppingUsers(rs)
	rs.handle(exactPath(http.MethodGet, "/capabilities"), func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"permission denied: admin:capabilities"}`))
	})

	u, err := rt.CreateUser(context.Background(), &transport.CreateUserRequest{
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

// TestRESTCreateUser_CapabilityReadFailureRefuses is fail-closed: a report
// that cannot be read for any reason but permissions refuses the create
// before it is sent.
func TestRESTCreateUser_CapabilityReadFailureRefuses(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	counts := droppingUsers(rs)
	rs.handle(exactPath(http.MethodGet, "/capabilities"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	_, err := rt.CreateUser(context.Background(), &transport.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: "ttl", Pending: true, PendingTTL: "24h",
	})
	if err == nil || !strings.Contains(err.Error(), "capability report") {
		t.Fatalf("CreateUser(pending_ttl=24h) with the report failing = %v; want a capability-report error", err)
	}
	if creates, _ := counts(); creates != 0 {
		t.Fatalf("%d create(s) sent; want 0", creates)
	}
}

// A negative or malformed TTL is refused before the request leaves the
// client: an older server ignores pending_ttl, so sending it would create a
// pending account that never expires while EnforcePendingTTL, unable to
// parse the TTL, reported success.
func TestRESTCreateUser_InvalidPendingTTLNeverSent(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var mu sync.Mutex
	posts := 0
	rs.handle(exactPath(http.MethodPost, "/users"), func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		posts++
		mu.Unlock()
		writeJSON(w, &transport.User{ID: 1, Username: "ttl", Lifecycle: "pending"})
	})

	for _, ttl := range []string{"-1h", "-500ms", "soon"} {
		u, err := rt.CreateUser(context.Background(), &transport.CreateUserRequest{
			WithoutEmailLoginKey: true, Username: "ttl", Pending: true, PendingTTL: ttl,
		})
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || u != nil {
			t.Fatalf("CreateUser(pending_ttl=%q) = %+v, %v; want a RequestError", ttl, u, err)
		}
	}
	mu.Lock()
	n := posts
	mu.Unlock()
	if n != 0 {
		t.Fatalf("%d create request(s) reached the older server; want 0", n)
	}
}

// TestRESTCreateUser_ZeroPendingTTLOmitted: a TTL that parses to zero is no
// expiry, like an omitted one, so the create body carries no pending_ttl
// field at all (clause (5): an older server would drop it) and the capability
// report is never read.
func TestRESTCreateUser_ZeroPendingTTLOmitted(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var mu sync.Mutex
	var bodies []map[string]any
	rs.handle(exactPath(http.MethodPost, "/users"), func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		writeJSON(w, &transport.User{ID: 1, Username: "zero", Lifecycle: "pending"})
	})
	rs.handle(exactPath(http.MethodGet, "/capabilities"), func(w http.ResponseWriter, _ *http.Request) {
		t.Error("the capability report was read for a zero TTL")
		w.WriteHeader(http.StatusInternalServerError)
	})

	for _, ttl := range []string{"0s", "0h", "0"} {
		req := &transport.CreateUserRequest{WithoutEmailLoginKey: true, Username: "zero", Pending: true, PendingTTL: ttl}
		if _, err := rt.CreateUser(context.Background(), req); err != nil {
			t.Fatalf("CreateUser(pending_ttl=%q): %v", ttl, err)
		}
		if req.PendingTTL != ttl {
			t.Fatalf("CreateUser changed the caller's request: pending_ttl %q, want %q", req.PendingTTL, ttl)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 3 {
		t.Fatalf("%d create(s) arrived; want 3", len(bodies))
	}
	for i, body := range bodies {
		if v, ok := body["pending_ttl"]; ok {
			t.Fatalf("create %d carried pending_ttl=%v on the wire; want the field absent", i, v)
		}
		if body["pending"] != true {
			t.Fatalf("create %d lost pending: %v", i, body)
		}
	}
}


// A nil request is no TTL: CreateUser sends it without reading the
// capability report and returns the server's answer, never a panic.
func TestRESTCreateUser_NilRequestDoesNotPanic(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var creates int
	rs.handle(exactPath(http.MethodPost, "/users"), func(w http.ResponseWriter, _ *http.Request) {
		creates++
		w.WriteHeader(http.StatusBadRequest)
	})
	rs.handle(exactPath(http.MethodGet, "/capabilities"), func(w http.ResponseWriter, _ *http.Request) {
		t.Error("the capability report was read for a nil request")
		w.WriteHeader(http.StatusInternalServerError)
	})
	var user *transport.User
	var err error
	func() {
		defer func() {
			if p := recover(); p != nil {
				t.Fatalf("CreateUser(nil) panicked: %v", p)
			}
		}()
		user, err = rt.CreateUser(context.Background(), nil)
	}()
	if err == nil || user != nil {
		t.Fatalf("CreateUser(nil) = (%v, %v); want the server's refusal", user, err)
	}
	if creates != 1 {
		t.Fatalf("%d create(s) arrived; want 1", creates)
	}
}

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

package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// newVersionLeader returns a leader REST server with authentication disabled
// and the count of writes that reached its KV service.
func newVersionLeader() (*Server, *atomic.Int32) {
	var puts atomic.Int32
	kv := &mockKVService{putFn: func(context.Context, string, []byte) error {
		puts.Add(1)
		return nil
	}}
	return NewServer(kv, &mockAdminService{}, "127.0.0.1:0"), &puts
}

// TestLeaderForward_AuthDisabled_VersionsCheckedAtLeader drives the leader's
// real handler chain with what a forwarding node sends with authentication
// disabled: the forward marker and no on-behalf assertion. A node on a
// refused release, or with no common wire version, is refused before the
// write; a client request without the marker is served.
func TestLeaderForward_AuthDisabled_VersionsCheckedAtLeader(t *testing.T) {
	defer releasetest.Set("v1.4.0")()

	cases := []struct {
		name     string
		release  string
		wire     string
		marker   bool
		wantCode int
		wantText []string
	}{
		{"RefusedRelease", "v1.2.0", forward.WireVersion, true, http.StatusConflict, []string{"v1.2.0", "v1.4.0"}},
		{"NoRelease", "", forward.WireVersion, true, http.StatusConflict, []string{"v1.4.0"}},
		{"DevRelease", release.Dev, forward.WireVersion, true, http.StatusConflict, []string{"v1.4.0"}},
		{"UnknownWire", "v1.4.0", "qrdb-forward/0", true, http.StatusUpgradeRequired, []string{"qrdb-forward/0", forward.WireVersion}},
		{"NoWire", "v1.4.0", "", true, http.StatusUpgradeRequired, []string{forward.WireVersion}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leader, puts := newVersionLeader()
			req := httptest.NewRequest(http.MethodPut, "/kv/key1", strings.NewReader("val"))
			req.Header.Set(headerForwardHops, "1")
			req.Header.Set(headerForwardedBy, "10.0.0.2:63001")
			if tc.release != "" {
				req.Header.Set(headerForwardRelease, tc.release)
			}
			if tc.wire != "" {
				req.Header.Set(headerForwardWire, tc.wire)
			}
			rec := httptest.NewRecorder()
			leader.Handler().ServeHTTP(rec, req)
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tc.wantCode, rec.Body.String())
			}
			for _, s := range tc.wantText {
				if !strings.Contains(rec.Body.String(), s) {
					t.Errorf("refusal %q does not name %q", rec.Body.String(), s)
				}
			}
			if n := puts.Load(); n != 0 {
				t.Fatalf("a refused forward reached the KV service %d times", n)
			}
		})
	}

	t.Run("ClientRequestServed", func(t *testing.T) {
		leader, puts := newVersionLeader()
		rec := httptest.NewRecorder()
		leader.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/kv/key1", strings.NewReader("val")))
		if puts.Load() != 1 {
			t.Fatalf("a client request without the forward marker was not served: status %d, body %s", rec.Code, rec.Body.String())
		}
	})
}

// TestForwardToLeader_AuthDisabled_StampsVersions runs a real follower's
// leader forwarding against a real leader with authentication disabled: the
// follower stamps its release and wire version over whatever the client
// sent, and the leader on the same release serves the write.
func TestForwardToLeader_AuthDisabled_StampsVersions(t *testing.T) {
	defer releasetest.Set("v1.4.0")()

	leader, puts := newVersionLeader()
	leaderHTTP := httptest.NewServer(leader.Handler())
	defer leaderHTTP.Close()

	followerKV := &mockKVService{putFn: func(context.Context, string, []byte) error {
		return &service.NotLeaderError{ShardID: 1, LeaderID: 2, LeaderAddress: "10.0.0.2:63001"}
	}}
	reg := NewPeerAdminRegistry("63002")
	reg.Register("10.0.0.2:63001", leaderHTTP.URL)
	follower := NewServer(followerKV, &mockAdminService{}, "127.0.0.1:0", WithLeaderForwarding(reg))

	req := httptest.NewRequest(http.MethodPut, "/kv/key1", strings.NewReader("val"))
	// A client cannot choose the versions a forward announces.
	req.Header.Set(headerForwardRelease, "v1.2.0")
	req.Header.Set(headerForwardWire, "qrdb-forward/0")
	rec := httptest.NewRecorder()
	follower.dispatch(rec, req)
	if puts.Load() != 1 {
		t.Fatalf("forward not served by the leader: status %d, body %s", rec.Code, rec.Body.String())
	}
}

// TestWriteForwardVersionRefusal_WrappedWireVersionError proves a wire
// version refusal still answers 426 with the Upgrade header when the
// forward path wraps it.
func TestWriteForwardVersionRefusal_WrappedWireVersionError(t *testing.T) {
	werr := &clusterkeys.WireVersionError{
		Channel: "replica-forwarding",
		Local:   "v1.0.0",
		Peer:    "v2.0.0",
		Offered: []string{forward.WireVersion},
	}
	rec := httptest.NewRecorder()
	writeForwardVersionRefusal(rec, fmt.Errorf("forward to leader: %w", werr))
	if rec.Code != http.StatusUpgradeRequired {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusUpgradeRequired)
	}
	if got := rec.Header().Get("Upgrade"); got != forward.WireVersion {
		t.Fatalf("Upgrade = %q, want %q", got, forward.WireVersion)
	}

	// A release gap, wrapped too, is classified by pkg/api/errclass:
	// FailedPrecondition, 409, with no Upgrade header.
	rec = httptest.NewRecorder()
	gap := &release.GapError{Channel: "replica-forwarding", Local: "v1.4.0", Peer: "v1.2.0"}
	writeForwardVersionRefusal(rec, fmt.Errorf("forward to leader: %w", gap))
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusConflict)
	}
	if got := rec.Header().Get("Upgrade"); got != "" {
		t.Fatalf("Upgrade = %q on a release gap, want none", got)
	}

	// Any other error is not given a fixed status: errclass classifies it,
	// and an unclassified error is a 500.
	rec = httptest.NewRecorder()
	writeForwardVersionRefusal(rec, errors.New("other refusal"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
}

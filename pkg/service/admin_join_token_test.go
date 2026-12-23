// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

func TestAdminService_MintJoinToken_NotConfigured(t *testing.T) {
	svc := NewAdminService(&mockHost{})
	_, _, err := svc.(*AdminService).MintJoinToken(context.Background(), "node-1", time.Hour)
	var notConfigured *ClusterJoinTokenNotConfiguredError
	if !errors.As(err, &notConfigured) {
		t.Fatalf("MintJoinToken with no store configured = %v, want *ClusterJoinTokenNotConfiguredError", err)
	}
}

func TestAdminService_MintJoinToken_WithStateOption(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	admin := svc.(*AdminService)

	token, expiresAt, err := admin.MintJoinToken(context.Background(), "node-1", time.Hour)
	if err != nil {
		t.Fatalf("MintJoinToken: %v", err)
	}
	if token == "" {
		t.Fatal("MintJoinToken returned an empty token")
	}
	if !expiresAt.After(time.Now()) {
		t.Fatalf("expiresAt = %v, want a future time", expiresAt)
	}

	// The token is single-use: a second presentation is refused.
	boundURI, err := clusterenroll.ConsumeJoinToken(context.Background(), store, "test.cluster", token)
	if err != nil {
		t.Fatalf("ConsumeJoinToken (first use): %v", err)
	}
	if boundURI == "" {
		t.Fatal("ConsumeJoinToken returned an empty bound identity")
	}
	if _, err := clusterenroll.ConsumeJoinToken(context.Background(), store, "test.cluster", token); err == nil {
		t.Fatal("ConsumeJoinToken (second use) succeeded, want refusal")
	}
}

func TestAdminService_MintJoinToken_SetAfterConstruction(t *testing.T) {
	// Mirrors cmd/qrdbd's actual call pattern: AdminService is constructed
	// before the replicated KV store exists, and SetClusterJoinTokenStore
	// binds the store once it does.
	svc := NewAdminService(&mockHost{})
	admin := svc.(*AdminService)
	if _, _, err := admin.MintJoinToken(context.Background(), "node-1", time.Hour); err == nil {
		t.Fatal("MintJoinToken before SetClusterJoinTokenStore succeeded, want *ClusterJoinTokenNotConfiguredError")
	}

	store := kvstore.NewMemoryKVStore()
	admin.SetClusterJoinTokenStore(store, "test.cluster")
	if _, _, err := admin.MintJoinToken(context.Background(), "node-1", time.Hour); err != nil {
		t.Fatalf("MintJoinToken after SetClusterJoinTokenStore: %v", err)
	}
}

func TestAdminService_MintJoinToken_InvalidTTLSurfacesTypedError(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	admin := svc.(*AdminService)

	_, _, err := admin.MintJoinToken(context.Background(), "node-1", time.Millisecond)
	var ttlErr *clusterenroll.JoinTokenTTLError
	if !errors.As(err, &ttlErr) {
		t.Fatalf("MintJoinToken with a too-short TTL = %v, want *clusterenroll.JoinTokenTTLError", err)
	}
}

// TestParseJoinTokenTTLSeconds covers every transport's conversion of a
// wire-supplied ttl_seconds int64 to a time.Duration: the ordinary range,
// the zero "use the default" convention, a negative value (converted,
// NOT collapsed to the default -- clusterenroll.MintJoinToken is what
// refuses it, identically for every transport that calls through here),
// exactly at the overflow boundary on both sides, and just past it.
func TestParseJoinTokenTTLSeconds(t *testing.T) {
	cases := []struct {
		name       string
		ttlSeconds int64
		want       time.Duration
		wantErr    bool
	}{
		{name: "ordinary value", ttlSeconds: 3600, want: time.Hour},
		{name: "zero means use the default", ttlSeconds: 0, want: 0},
		{name: "negative converts, does not default", ttlSeconds: -1, want: -time.Second},
		{name: "exactly at the overflow boundary", ttlSeconds: MaxJoinTokenTTLSeconds, want: time.Duration(MaxJoinTokenTTLSeconds) * time.Second},
		{name: "one second past the boundary overflows", ttlSeconds: MaxJoinTokenTTLSeconds + 1, wantErr: true},
		{name: "math.MaxInt64 overflows", ttlSeconds: math.MaxInt64, wantErr: true},
		{name: "exactly at the negative overflow boundary", ttlSeconds: -MaxJoinTokenTTLSeconds, want: -time.Duration(MaxJoinTokenTTLSeconds) * time.Second},
		{name: "one second past the negative boundary overflows", ttlSeconds: -MaxJoinTokenTTLSeconds - 1, wantErr: true},
		{name: "math.MinInt64 overflows", ttlSeconds: math.MinInt64, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseJoinTokenTTLSeconds(tc.ttlSeconds)
			if tc.wantErr {
				var overflow *JoinTokenTTLOverflowError
				if !errors.As(err, &overflow) {
					t.Fatalf("ParseJoinTokenTTLSeconds(%d) = %v, want *JoinTokenTTLOverflowError", tc.ttlSeconds, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseJoinTokenTTLSeconds(%d): %v", tc.ttlSeconds, err)
			}
			if got != tc.want {
				t.Fatalf("ParseJoinTokenTTLSeconds(%d) = %v, want %v", tc.ttlSeconds, got, tc.want)
			}
		})
	}
}

// TestAdminService_MintJoinToken_NegativeTTLSecondsRefusedEndToEnd proves
// every transport -- which all convert ttl_seconds through
// ParseJoinTokenTTLSeconds before calling AdminService.MintJoinToken --
// sees the IDENTICAL refusal for a negative ttl_seconds: ParseJoinTokenTTLSeconds
// converts rather than defaults it, and clusterenroll.MintJoinToken is what
// actually refuses the resulting negative duration.
func TestAdminService_MintJoinToken_NegativeTTLSecondsRefusedEndToEnd(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	admin := svc.(*AdminService)

	ttl, err := ParseJoinTokenTTLSeconds(-5)
	if err != nil {
		t.Fatalf("ParseJoinTokenTTLSeconds(-5): %v", err)
	}
	if ttl != -5*time.Second {
		t.Fatalf("ParseJoinTokenTTLSeconds(-5) = %v, want -5s", ttl)
	}

	_, _, err = admin.MintJoinToken(context.Background(), "node-1", ttl)
	var ttlErr *clusterenroll.JoinTokenTTLError
	if !errors.As(err, &ttlErr) {
		t.Fatalf("MintJoinToken with a negative ttl_seconds = %v, want *clusterenroll.JoinTokenTTLError", err)
	}
}

// TestParseJoinTokenTTLSeconds_NeverWrapsNegative proves the specific
// failure mode this guards against cannot happen: every ttlSeconds this
// function accepts (does not refuse) converts to a NON-NEGATIVE duration,
// never a value that silently wrapped around int64.
func TestParseJoinTokenTTLSeconds_NeverWrapsNegative(t *testing.T) {
	for _, ttlSeconds := range []int64{0, 1, time.Hour.Nanoseconds() / int64(time.Second), MaxJoinTokenTTLSeconds} {
		got, err := ParseJoinTokenTTLSeconds(ttlSeconds)
		if err != nil {
			t.Fatalf("ParseJoinTokenTTLSeconds(%d): %v", ttlSeconds, err)
		}
		if got < 0 {
			t.Fatalf("ParseJoinTokenTTLSeconds(%d) = %v, a wrapped negative duration", ttlSeconds, got)
		}
	}
}

func TestAdminService_RetireJoinIdentity_NotConfigured(t *testing.T) {
	svc := NewAdminService(&mockHost{})
	err := svc.(*AdminService).RetireJoinIdentity(context.Background(), "node-1", "")
	var notConfigured *ClusterJoinTokenNotConfiguredError
	if !errors.As(err, &notConfigured) {
		t.Fatalf("RetireJoinIdentity with no store configured = %v, want *ClusterJoinTokenNotConfiguredError", err)
	}
}

func TestAdminService_RetireJoinIdentity_WithStateOption(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	admin := svc.(*AdminService)

	if err := admin.RetireJoinIdentity(context.Background(), "node-1", "compromised key"); err != nil {
		t.Fatalf("RetireJoinIdentity: %v", err)
	}

	// The SAME join-identity ledger MintJoinToken consults now refuses it.
	_, _, err := admin.MintJoinToken(context.Background(), "node-1", time.Hour)
	var retired *clusterenroll.RetiredJoinIdentityError
	if !errors.As(err, &retired) {
		t.Fatalf("MintJoinToken for a retired identity = %v, want *clusterenroll.RetiredJoinIdentityError", err)
	}
}

func TestAdminService_RetireJoinIdentity_SetAfterConstruction(t *testing.T) {
	// Mirrors cmd/qrdbd's actual call pattern: AdminService is constructed
	// before the replicated KV store exists, and SetClusterJoinTokenStore
	// binds the store once it does -- the SAME call MintJoinToken uses, so
	// RetireJoinIdentity needs no separate wiring.
	svc := NewAdminService(&mockHost{})
	admin := svc.(*AdminService)
	if err := admin.RetireJoinIdentity(context.Background(), "node-1", ""); err == nil {
		t.Fatal("RetireJoinIdentity before SetClusterJoinTokenStore succeeded, want *ClusterJoinTokenNotConfiguredError")
	}

	store := kvstore.NewMemoryKVStore()
	admin.SetClusterJoinTokenStore(store, "test.cluster")
	if err := admin.RetireJoinIdentity(context.Background(), "node-1", ""); err != nil {
		t.Fatalf("RetireJoinIdentity after SetClusterJoinTokenStore: %v", err)
	}
}

func TestAdminService_RetireJoinIdentity_InvalidIdentitySurfacesTypedError(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	admin := svc.(*AdminService)

	err := admin.RetireJoinIdentity(context.Background(), "", "")
	var invalid *clusterenroll.InvalidJoinIdentityError
	if !errors.As(err, &invalid) {
		t.Fatalf("RetireJoinIdentity with an empty node id = %v, want *clusterenroll.InvalidJoinIdentityError", err)
	}
}

var _ JoinIdentityRetirer = (*AdminService)(nil)

func TestAdminService_ListPendingJoinRequests_NotConfiguredIsEmpty(t *testing.T) {
	svc := NewAdminService(&mockHost{})
	reviewer := svc.(JoinRequestReviewer)
	pending, err := reviewer.ListPendingJoinRequests(context.Background())
	if err != nil {
		t.Fatalf("ListPendingJoinRequests with no store configured = %v, want no error", err)
	}
	if pending == nil || len(pending) != 0 {
		t.Fatalf("ListPendingJoinRequests with no store configured = %#v, want an empty non-nil list", pending)
	}
	// Approve still needs a store: the typed not-configured error stays.
	err = reviewer.ApproveJoinRequest(context.Background(), "some-id", "node-1")
	var notConfigured *ClusterJoinTokenNotConfiguredError
	if !errors.As(err, &notConfigured) {
		t.Fatalf("ApproveJoinRequest with no store configured = %v, want *ClusterJoinTokenNotConfiguredError", err)
	}
}

func TestAdminService_JoinRequestReviewer_ApproveThenList(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	reviewer := svc.(JoinRequestReviewer)

	rec, err := clusterenroll.SubmitPendingJoinRequest(context.Background(), store, &clusterenroll.JoinRequest{CSRDER: []byte("csr-bytes")}, 0)
	if err != nil {
		t.Fatalf("SubmitPendingJoinRequest: %v", err)
	}

	pending, err := reviewer.ListPendingJoinRequests(context.Background())
	if err != nil {
		t.Fatalf("ListPendingJoinRequests: %v", err)
	}
	if len(pending) != 1 || pending[0].ID != rec.ID {
		t.Fatalf("ListPendingJoinRequests = %+v, want exactly one entry with ID %q", pending, rec.ID)
	}

	if err := reviewer.ApproveJoinRequest(context.Background(), rec.ID, "node-7"); err != nil {
		t.Fatalf("ApproveJoinRequest: %v", err)
	}

	// Approved: no longer in the pending list (the list is "awaiting a
	// decision", not a full history).
	pending, err = reviewer.ListPendingJoinRequests(context.Background())
	if err != nil {
		t.Fatalf("ListPendingJoinRequests after approval: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("ListPendingJoinRequests after approval = %+v, want none", pending)
	}
}

func TestAdminService_JoinRequestReviewer_Reject(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc := NewAdminService(&mockHost{}, WithClusterJoinTokenStore(store, "test.cluster"))
	reviewer := svc.(JoinRequestReviewer)

	rec, err := clusterenroll.SubmitPendingJoinRequest(context.Background(), store, &clusterenroll.JoinRequest{CSRDER: []byte("csr-bytes-2")}, 0)
	if err != nil {
		t.Fatalf("SubmitPendingJoinRequest: %v", err)
	}

	if err := reviewer.RejectJoinRequest(context.Background(), rec.ID, "unrecognized source"); err != nil {
		t.Fatalf("RejectJoinRequest: %v", err)
	}

	// A second decision on the same (now-decided) request is refused.
	err = reviewer.RejectJoinRequest(context.Background(), rec.ID, "again")
	var notFound *clusterenroll.PendingJoinRequestNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("RejectJoinRequest on an already-decided entry = %v, want *clusterenroll.PendingJoinRequestNotFoundError", err)
	}
}

func TestAdminService_ApproveJoinRequest_NotConfigured(t *testing.T) {
	svc := NewAdminService(&mockHost{})
	reviewer := svc.(JoinRequestReviewer)
	err := reviewer.ApproveJoinRequest(context.Background(), "some-id", "node-1")
	var notConfigured *ClusterJoinTokenNotConfiguredError
	if !errors.As(err, &notConfigured) {
		t.Fatalf("ApproveJoinRequest with no store configured = %v, want *ClusterJoinTokenNotConfiguredError", err)
	}
}

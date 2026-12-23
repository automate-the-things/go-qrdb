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

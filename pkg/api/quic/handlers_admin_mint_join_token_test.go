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

package quic

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
)

// mintJoinTokenAdmin is an admin double implementing
// service.ClusterJoinTokenMinter, recording the ttl it was called with so
// a test can prove whether the handler called it at all.
type mintJoinTokenAdmin struct {
	mockAdminService
	called  bool
	gotTTL  time.Duration
	token   string
	expires time.Time
	err     error
}

func (a *mintJoinTokenAdmin) MintJoinToken(_ context.Context, _ string, ttl time.Duration, _ bool) (string, time.Time, error) {
	a.called = true
	a.gotTTL = ttl
	return a.token, a.expires, a.err
}

// TestHandleMintJoinToken_TTLOverflowRefused proves a ttl_seconds value
// large enough to overflow the seconds-to-duration conversion is refused
// BEFORE the handler ever calls the minter.
func TestHandleMintJoinToken_TTLOverflowRefused(t *testing.T) {
	admin := &mintJoinTokenAdmin{token: "tok", expires: time.Now().Add(time.Hour)}
	srv := newTestServer(&mockKVService{}, admin)

	req, _ := proto.Marshal(&pb.MintJoinTokenRequest{NodeId: "node-1", TtlSeconds: 9223372036854775807})
	if _, err := srv.handleMintJoinToken(context.Background(), req); err == nil {
		t.Fatal("handleMintJoinToken with an overflowing ttl_seconds succeeded, want a refusal")
	}
	if admin.called {
		t.Error("minter was called with an overflowing ttl_seconds; the guard did not refuse it first")
	}
}

// TestHandleMintJoinToken_OrdinaryTTLConverted proves an ordinary
// ttl_seconds value converts to the equivalent time.Duration and reaches
// the minter.
func TestHandleMintJoinToken_OrdinaryTTLConverted(t *testing.T) {
	admin := &mintJoinTokenAdmin{token: "tok", expires: time.Now().Add(time.Hour)}
	srv := newTestServer(&mockKVService{}, admin)

	req, _ := proto.Marshal(&pb.MintJoinTokenRequest{NodeId: "node-1", TtlSeconds: 3600})
	out, err := srv.handleMintJoinToken(context.Background(), req)
	if err != nil {
		t.Fatalf("handleMintJoinToken: %v", err)
	}
	if !admin.called || admin.gotTTL != time.Hour {
		t.Fatalf("minter called=%v ttl=%v, want called with 1h", admin.called, admin.gotTTL)
	}
	var resp pb.MintJoinTokenResponse
	if err := proto.Unmarshal(out, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.GetToken() != "tok" {
		t.Fatalf("token = %q, want tok", resp.GetToken())
	}
}

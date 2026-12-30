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
	"crypto/tls"
	"errors"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// closedByServer waits for the server to close conn and returns the close.
func closedByServer(t *testing.T, conn *quicgo.Conn) quicgo.ApplicationError {
	t.Helper()
	select {
	case <-conn.Context().Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the client never saw the connection close")
	}
	var appErr *quicgo.ApplicationError
	if cause := context.Cause(conn.Context()); !errors.As(cause, &appErr) {
		t.Fatalf("close cause = %v, want an application error", cause)
	}
	if !appErr.Remote {
		t.Fatalf("the client closed the connection itself: %v", appErr)
	}
	return *appErr
}

// TestServer_PeerConnectionTrackedAndClosed: closing a peer in the registry
// closes every connection it holds on the QUIC listener and no other peer's,
// the way Stop closes one.
func TestServer_PeerConnectionTrackedAndClosed(t *testing.T) {
	serverCfg, aliceCfg := clientCertTLS(t)
	bobServerCfg, _ := generateCredentialE2ETLS(t)
	bobCfg := aliceCfg.Clone()
	bobCfg.Certificates = bobServerCfg.Certificates

	peers := peerstanding.NewRegistry()
	adminSvc := &mockAdminService{
		healthFn: func(context.Context) (*service.HealthStatus, error) {
			return &service.HealthStatus{Status: "healthy"}, nil
		},
	}
	srv := NewServer(&mockKVService{}, adminSvc, "127.0.0.1:0", WithTLS(serverCfg),
		func(s *Server) { s.peerConns = peers })
	if err := srv.Start(); err != nil {
		t.Fatalf("start server: %v", err)
	}
	t.Cleanup(srv.Stop)

	// A served request proves the server has taken the connection on.
	dial := func(cfg *tls.Config) *quicgo.Conn {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		conn, err := quicgo.DialAddr(ctx, srv.Addr(), cfg, nil)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		t.Cleanup(func() { _ = conn.CloseWithError(0, "test done") })
		assertServedOnV3(t, conn)
		return conn
	}
	alice := []*quicgo.Conn{dial(aliceCfg), dial(aliceCfg)}
	bob := dial(bobCfg)

	thumbprint := user.ComputeSPKIThumbprint(aliceCfg.Certificates[0].Leaf)
	if err := peers.Close(thumbprint, errors.New("standing lost")); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var closes []quicgo.ApplicationError
	for _, conn := range alice {
		closes = append(closes, closedByServer(t, conn))
	}
	assertServedOnV3(t, bob)

	srv.Stop()
	want := closedByServer(t, bob)
	for i, got := range closes {
		if got != want {
			t.Errorf("connection %d closed with %+v, want what Stop closes with, %+v", i, got, want)
		}
	}
}

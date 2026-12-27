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

	quicserver "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/dbholdertest"
)

// roundTripAdmin answers the health check the client's Connect makes.
type roundTripAdmin struct{ service.AdminServicer }

func (roundTripAdmin) Health(context.Context) (*service.HealthStatus, error) {
	return &service.HealthStatus{Status: "ok"}, nil
}

// TestQUICRoundTrip_DatabaseHolders runs the database share-holder suite
// through the SDK QUIC client against the REAL pkg/api/quic server over a
// real database service. The client presents no certificate, so its claim
// is refused.
func TestQUICRoundTrip_DatabaseHolders(t *testing.T) {
	fx := dbholdertest.NewFixture(t)
	dbholdertest.Run(t, databaseRoundTrip(t, fx.Service), fx, dbholdertest.ClaimRefusedWithStatus(int(wire.StatusUnauthenticated)))
}

// TestQUICRoundTrip_DatabaseKeyProvider runs the suite of a database whose
// key a key provider releases through the SDK QUIC client.
func TestQUICRoundTrip_DatabaseKeyProvider(t *testing.T) {
	dbholdertest.RunKeyProvider(t, int(wire.StatusInvalidArgument), databaseRoundTrip)
}

// databaseRoundTrip serves svc with the real QUIC server and returns the SDK
// client connected to it.
func databaseRoundTrip(t *testing.T, svc service.DatabaseServicer) transport.DatabaseClient {
	t.Helper()
	serverCfg, clientCfg := e2eTLS(t)
	srv := quicserver.NewServer(nil, roundTripAdmin{}, "127.0.0.1:0",
		quicserver.WithTLS(serverCfg),
		quicserver.WithDatabaseService(svc),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	tr, err := New(transport.WithAddress(srv.Addr()), transport.WithTLSConfig(clientCfg), transport.WithTimeout(dbholdertest.RequestTimeout))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := tr.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

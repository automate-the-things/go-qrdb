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
	"net/http"
	"testing"

	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/dbholdertest"
)

// TestRESTRoundTrip_DatabaseHolders runs the database share-holder suite
// through the REAL SDK REST client against the REAL pkg/api/rest.Server
// over a real database service. The client presents no certificate, so its
// claim is refused.
func TestRESTRoundTrip_DatabaseHolders(t *testing.T) {
	fx := dbholdertest.NewFixture(t)
	dbholdertest.Run(t, databaseRoundTrip(t, fx.Service), fx, dbholdertest.ClaimRefusedWithStatus(http.StatusUnauthorized))
}

// TestRESTRoundTrip_DatabaseKeyProvider runs the suite of a database whose
// key a key provider releases through the SDK REST client.
func TestRESTRoundTrip_DatabaseKeyProvider(t *testing.T) {
	dbholdertest.RunKeyProvider(t, http.StatusBadRequest, databaseRoundTrip)
}

// databaseRoundTrip serves svc with the real REST server and returns the SDK
// client of that server.
func databaseRoundTrip(t *testing.T, svc service.DatabaseServicer) transport.DatabaseClient {
	t.Helper()
	serverTLS, roots := generateRoundTripTLSConfig(t)
	srv := restserver.NewServer(nil, roundTripAdminStub{}, "127.0.0.1:0",
		restserver.WithDatabaseService(svc),
		restserver.WithTLS(serverTLS),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	return newRoundTripClient(t, "https://"+srv.Addr(), roots)
}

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

package unix

import (
	"testing"

	"google.golang.org/grpc/codes"

	unixserver "github.com/jeremyhahn/go-qrdb/pkg/api/unix"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/dbholdertest"
)

// TestUnixRoundTrip_DatabaseHolders runs the database share-holder suite
// through the SDK Unix client against the real Unix-socket server over a
// real database service. The client's certificate is not a holder's, so its
// claim is refused.
func TestUnixRoundTrip_DatabaseHolders(t *testing.T) {
	fx := dbholdertest.NewFixture(t)
	tr, cleanup := startAuthServer(t, unixserver.WithDatabaseService(fx.Service))
	t.Cleanup(cleanup)
	dbholdertest.Run(t, tr, fx, dbholdertest.ClaimRefusedWithStatus(int(codes.Unauthenticated)))
}

// TestUnixRoundTrip_DatabaseKeyProvider runs the suite of a database whose
// key a key provider releases through the SDK Unix client.
func TestUnixRoundTrip_DatabaseKeyProvider(t *testing.T) {
	dbholdertest.RunKeyProvider(t, int(codes.InvalidArgument), func(t *testing.T, svc service.DatabaseServicer) transport.DatabaseClient {
		tr, cleanup := startAuthServer(t, unixserver.WithDatabaseService(svc))
		t.Cleanup(cleanup)
		return tr
	})
}

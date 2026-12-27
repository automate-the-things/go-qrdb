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

package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/dbholdertest"
)

// TestEmbedded_DatabaseHolders runs the database share-holder suite through
// the embedded transport over a real database service. In process the claim
// is bound to the enrolled certificate by the holder's signature over the
// server's nonce, so the suite claims through the transport.
func TestEmbedded_DatabaseHolders(t *testing.T) {
	fx := dbholdertest.NewFixture(t)
	dbholdertest.Run(t, newExtTransport(t, WithDatabaseService(fx.Service)), fx, dbholdertest.ClaimInProcess)
}

// TestEmbedded_DatabaseKeyProvider runs the suite of a database whose key a
// key provider releases through the embedded transport.
func TestEmbedded_DatabaseKeyProvider(t *testing.T) {
	dbholdertest.RunKeyProvider(t, 0, func(t *testing.T, svc service.DatabaseServicer) transport.DatabaseClient {
		return newExtTransport(t, WithDatabaseService(svc))
	})
}

// TestEmbedded_DatabaseHolders_Unconfigured verifies a transport without a
// holder-capable database service refuses rather than dereferencing.
func TestEmbedded_DatabaseHolders_Unconfigured(t *testing.T) {
	ctx := context.Background()
	var nilSvc *NilServiceError
	if _, err := newExtTransport(t).DatabaseBarrierOfficerList(ctx, "vault"); !errors.As(err, &nilSvc) {
		t.Fatalf("no database service: got %v, want NilServiceError", err)
	}
	if _, err := newExtTransport(t, WithDatabaseService(&mockDatabaseService{})).DatabaseBarrierOfficerList(ctx, "vault"); !errors.As(err, &nilSvc) {
		t.Fatalf("no holder custody: got %v, want NilServiceError", err)
	}
	var closed *transport.ClosedError
	if _, err := closedExtTransport(t).DatabaseBarrierOfficerList(ctx, "vault"); !errors.As(err, &closed) {
		t.Fatalf("closed transport: got %v, want ClosedError", err)
	}
}

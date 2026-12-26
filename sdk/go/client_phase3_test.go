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

package sdk_test

import (
	"context"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// The Phase 3 SDK accessors (Permissions, RBAC, Factors, Login,
// Sessions) probe the underlying transport for the matching Provider
// interface. The embedded transport satisfies all of them; the SDK
// accessor must therefore return a non-nil typed client when the
// transport is open and nil after Close.

func newPhase3Client(t *testing.T) (*sdk.Client, *embedded.Transport) {
	t.Helper()
	tr, err := embedded.New(newMockKVService(), &mockAdminService{})
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	client, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	return client, tr
}

func TestClient_Permissions_OpenAndClosed(t *testing.T) {
	client, _ := newPhase3Client(t)
	if client.Permissions() == nil {
		t.Fatal("expected non-nil PermissionClient on open client")
	}
	// Touch the underlying call to confirm it works through the SDK
	// surface end-to-end.
	if _, err := client.Permissions().List(context.Background()); err != nil {
		t.Errorf("Permissions().List: %v", err)
	}

	_ = client.Close()
	if client.Permissions() != nil {
		t.Error("expected nil PermissionClient after Close")
	}
}

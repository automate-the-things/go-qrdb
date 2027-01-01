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

package grpc

import (
	"context"
	"testing"

	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestGRPC_ListPermissionCatalog_MatchesRegistry(t *testing.T) {
	want, err := transport.PermissionCatalog()
	if err != nil {
		t.Fatalf("PermissionCatalog: %v", err)
	}
	resp, err := (&qrdbServiceServer{}).ListPermissionCatalog(context.Background(), &emptypb.Empty{})
	if err != nil {
		t.Fatalf("ListPermissionCatalog: %v", err)
	}
	got := resp.GetPermissions()
	if len(got) != len(want) {
		t.Fatalf("got %d permissions, want %d", len(got), len(want))
	}
	for i, p := range got {
		if p.GetName() != want[i].Name || p.GetScope() != string(want[i].Scope) ||
			p.GetResource() != want[i].Resource || p.GetAction() != want[i].Action {
			t.Fatalf("entry %d = %v, want %+v", i, p, want[i])
		}
	}
}

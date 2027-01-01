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

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func sealedStatusErr(t *testing.T) error {
	t.Helper()
	st, err := status.New(codes.Unavailable, sealedwindow.SealedMessage).WithDetails(&errdetails.ErrorInfo{
		Domain: sealedwindow.ErrorDomain,
		Reason: sealedwindow.ReasonSealed,
	})
	if err != nil {
		t.Fatalf("attach error info: %v", err)
	}
	return st.Err()
}

// A sealed node refuses with Unavailable carrying the qrdb SEALED reason; the
// SDK reports it as *transport.BarrierSealedError and the health probe counts
// the node as reachable.
func TestMapGRPCError_SealedRefusal(t *testing.T) {
	raw := sealedStatusErr(t)
	if err := mapGRPCError("Get", raw); !transport.IsBarrierSealed(err) {
		t.Fatalf("err = %T %v, want *transport.BarrierSealedError", err, err)
	}
	if !reachableButSealed(raw) {
		t.Fatal("a sealed refusal is not counted as reachable")
	}
}

// Plain Unavailable is a draining or unready node, not a sealed one.
func TestMapGRPCError_PlainUnavailableIsNotSealed(t *testing.T) {
	raw := status.Error(codes.Unavailable, "draining")
	if err := mapGRPCError("Get", raw); transport.IsBarrierSealed(err) {
		t.Fatalf("plain Unavailable reported as sealed: %v", err)
	}
	if reachableButSealed(raw) {
		t.Fatal("plain Unavailable counted as reachable-but-sealed")
	}
}

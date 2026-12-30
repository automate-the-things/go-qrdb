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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestUnixRT_UpdatePoolNilRequest pins that a nil UpdatePool request is
// refused with a typed error rather than dereferenced.
func TestUnixRT_UpdatePoolNilRequest(t *testing.T) {
	tr, cleanup := startJoinServer(t, &joinAdminSvc{mockAdminService: newMockAdminService()})
	defer cleanup()

	_, err := tr.UpdatePool(context.Background(), nil)
	var nre *transport.NilRequestError
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "UpdatePool" || !errors.As(err, &nre) {
		t.Fatalf("UpdatePool(nil) = %T %v, want RequestError wrapping NilRequestError", err, err)
	}
}

// TestUnixRT_UpdatePoolNilRequestClosed pins that a closed transport reports
// ClosedError ahead of the nil-request refusal.
func TestUnixRT_UpdatePoolNilRequestClosed(t *testing.T) {
	tr, cleanup := startJoinServer(t, &joinAdminSvc{mockAdminService: newMockAdminService()})
	defer cleanup()
	tr.closed.Store(true)

	var ce *transport.ClosedError
	if _, err := tr.UpdatePool(context.Background(), nil); !errors.As(err, &ce) {
		t.Fatalf("UpdatePool(nil) on a closed transport = %T %v, want ClosedError", err, err)
	}
}

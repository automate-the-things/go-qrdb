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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestTransport_TenantBarrierSignedInitBegin_Closed(t *testing.T) {
	tr := newClosedTenantTransport(t)
	if _, err := tr.TenantBarrierSignedInitBegin(context.Background(), &transport.TenantBarrierSignedInitBeginRequest{TenantID: "acme"}); !errors.As(err, new(*transport.ClosedError)) {
		t.Fatalf("err = %v, want *transport.ClosedError", err)
	}
}

func TestTransport_TenantBarrierSignedInitBegin_NilRequest(t *testing.T) {
	tr := newClosedTenantTransport(t)
	if _, err := tr.TenantBarrierSignedInitBegin(context.Background(), nil); err == nil {
		t.Fatal("a nil request returned no error")
	}
}

func TestTransport_TenantBarrierSignedInitComplete_Closed(t *testing.T) {
	tr := newClosedTenantTransport(t)
	if _, err := tr.TenantBarrierSignedInitComplete(context.Background(), &transport.TenantBarrierSignedInitCompleteRequest{TenantID: "acme"}); !errors.As(err, new(*transport.ClosedError)) {
		t.Fatalf("err = %v, want *transport.ClosedError", err)
	}
}

func TestTransport_TenantBarrierSignedInitComplete_NilRequest(t *testing.T) {
	tr := newClosedTenantTransport(t)
	if _, err := tr.TenantBarrierSignedInitComplete(context.Background(), nil); err == nil {
		t.Fatal("a nil request returned no error")
	}
}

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
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestMapWireError_CarriesTheRetryDelay: an error frame whose payload names
// a delay reaches the caller as a RequestError whose RetryAfter is that exact
// delay; a payload naming none leaves it zero.
func TestMapWireError_CarriesTheRetryDelay(t *testing.T) {
	body, err := wire.EncodeErrorPayload(wire.StatusResourceExhausted, wire.ErrorPayload{
		Message: "SO PIN locked", RetryAfter: 1500 * time.Millisecond, HasRetryAfter: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var reqErr *transport.RequestError
	if got := mapWireError("barrier.RekeyStart", wire.StatusResourceExhausted, body); !errors.As(got, &reqErr) || reqErr.RetryAfter != 1500*time.Millisecond {
		t.Fatalf("mapped = %v, want a RequestError with RetryAfter 1.5s", got)
	}
	if got := mapWireError("barrier.RekeyStart", wire.StatusResourceExhausted, errorBody(t, wire.StatusResourceExhausted, "busy")); !errors.As(got, &reqErr) || reqErr.RetryAfter != 0 {
		t.Fatalf("mapped = %v, want RetryAfter 0 for a payload naming no delay", got)
	}
}

// The UNAVAILABLE a create of a not-yet-released undone id answers keeps its
// delay.
func TestMapWireError_UndoPendingIsRetryableUnavailable(t *testing.T) {
	body, err := wire.EncodeErrorPayload(wire.StatusUnavailable, wire.ErrorPayload{
		Message: "tenant: id acme is pending the undo cleanup", RetryAfter: 5 * time.Second, HasRetryAfter: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var reqErr *transport.RequestError
	if got := mapWireError("tenant.Create", wire.StatusUnavailable, body); !errors.As(got, &reqErr) || reqErr.RetryAfter != 5*time.Second {
		t.Fatalf("mapped = %v, want a RequestError with RetryAfter 5s", got)
	}
}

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

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestEmbedded_LockoutCarriesTheRetryDelay: in process, an SO PIN lockout
// reaches the caller as a RequestError whose RetryAfter is the lockout's own
// delay, as it does over every network transport; the refusal's type is still
// reachable through it, and a refusal naming no delay is not wrapped.
func TestEmbedded_LockoutCarriesTheRetryDelay(t *testing.T) {
	pins := pintest.NewBackend(t)
	if err := pins.SetSOPIN(context.Background(), nil, pintest.Seal(t, rekeySOPIN)); err != nil {
		t.Fatal(err)
	}
	tr := newRekeyTransport(t, pins)
	ctx := context.Background()
	for i := 0; i < auth.SOPINFreeFailures; i++ {
		_, err := tr.BarrierRekeyStart(ctx, &transport.RekeyStartRequest{Domain: transport.DomainUnseal, Threshold: 2, SOPin: transport.Secret("wrong-pin-0000")})
		var reqErr *transport.RequestError
		if errors.As(err, &reqErr) {
			t.Fatalf("wrong PIN %d = %v; a refusal naming no delay must not be wrapped", i+1, err)
		}
	}
	_, err := tr.BarrierRekeyStart(ctx, &transport.RekeyStartRequest{Domain: transport.DomainUnseal, Threshold: 2, SOPin: transport.Secret(rekeySOPIN)})
	var reqErr *transport.RequestError
	var locked *pin.SOPINLockedError
	if !errors.As(err, &reqErr) || !errors.As(err, &locked) {
		t.Fatalf("locked out = %v, want a RequestError around *pin.SOPINLockedError", err)
	}
	if reqErr.RetryAfter <= 0 || reqErr.RetryAfter != locked.RetryAfter || reqErr.Method != "BarrierRekeyStart" {
		t.Fatalf("RequestError = %+v, want RetryAfter %v on BarrierRekeyStart", reqErr, locked.RetryAfter)
	}
}

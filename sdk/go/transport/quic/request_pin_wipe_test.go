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
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRequestPINWipe: the QUIC generic Request is not implemented, but it
// still wipes the PIN buffers the caller handed it.
func TestRequestPINWipe(t *testing.T) {
	tr := newClosedTransport()
	r := &transport.BarrierInitializeRequest{SOPin: transport.Secret("123456"), UserPin: transport.Secret("654321")}
	if err := tr.Request(context.Background(), "BarrierInitialize", r, nil); err == nil {
		t.Fatal("Request succeeded, want NotImplemented")
	}
	for i, p := range []transport.Secret{r.SOPin, r.UserPin} {
		for _, b := range p {
			if b != 0 {
				t.Fatalf("PIN %d not wiped: %v", i, []byte(p))
			}
		}
	}
}

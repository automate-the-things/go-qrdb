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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRequestPINWipe: the gRPC generic Request consumes the request's PIN
// buffers, so a refusal before dispatch (closed transport) still wipes them.
func TestRequestPINWipe(t *testing.T) {
	tr := &Transport{}
	tr.closed.Store(true)
	r := &transport.CeremonyInitializeRequest{SOPin: transport.Secret("123456"), UserPin: transport.Secret("654321")}
	err := tr.Request(context.Background(), "/no.Such/Method", r, nil)
	var closed *transport.ClosedError
	if !errors.As(err, &closed) {
		t.Fatalf("Request error = %v, want ClosedError", err)
	}
	for i, p := range []transport.Secret{r.SOPin, r.UserPin} {
		for _, b := range p {
			if b != 0 {
				t.Fatalf("PIN %d not wiped: %v", i, []byte(p))
			}
		}
	}
}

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
)

// TestCallWithSecret_WipesThePayload: a QUIC request that carries the SO PIN
// in its message is wiped once the call returns -- here a call that fails,
// the path most likely to forget it.
func TestCallWithSecret_WipesThePayload(t *testing.T) {
	tr := newClosedTransport()
	payload := []byte("so_pin carrying payload")
	_, _ = tr.callWithSecret(context.Background(), "barrier.Rekey", payload)
	for i, b := range payload {
		if b != 0 {
			t.Fatalf("payload byte %d survived the call", i)
		}
	}
}

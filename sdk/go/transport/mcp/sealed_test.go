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

package mcp

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A sealed node refuses a tool with UNAVAILABLE and the SEALED reason; the SDK
// reports it as *transport.BarrierSealedError.
func TestMapToolError_SealedRefusal(t *testing.T) {
	err := mapToolError("qrdb_get", &wire.ErrorPayload{Code: wire.CodeUnavailable, Message: sealedwindow.SealedMessage, Reason: sealedwindow.ReasonSealed})
	if !transport.IsBarrierSealed(err) {
		t.Fatalf("err = %T %v, want *transport.BarrierSealedError", err, err)
	}
}

// UNAVAILABLE without the SEALED reason (a draining node), or SEALED on
// another code, is not the sealed refusal.
func TestMapToolError_NotSealedWithoutBoth(t *testing.T) {
	for name, payload := range map[string]*wire.ErrorPayload{
		"unavailable, no reason": {Code: wire.CodeUnavailable, Message: "draining"},
		"other code":             {Code: wire.CodeInternal, Message: "barrier sealed", Reason: sealedwindow.ReasonSealed},
	} {
		if err := mapToolError("qrdb_get", payload); transport.IsBarrierSealed(err) {
			t.Errorf("%s: reported as sealed: %v", name, err)
		}
	}
}

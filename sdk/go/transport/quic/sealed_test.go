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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func sealedBody(t *testing.T, st uint16, info *wire.ErrorInfo) []byte {
	t.Helper()
	body, err := wire.EncodeErrorPayload(st, wire.ErrorPayload{Message: sealedwindow.SealedMessage, Info: info})
	if err != nil {
		t.Fatalf("encode error payload: %v", err)
	}
	return body
}

// A sealed node's refusal is StatusUnavailable carrying the qrdb SEALED
// reason; the SDK reports it as *transport.BarrierSealedError so a caller can
// tell "up and sealed" from "draining" or "down".
func TestMapWireError_SealedRefusal(t *testing.T) {
	sealed := &wire.ErrorInfo{Domain: sealedwindow.ErrorDomain, Reason: sealedwindow.ReasonSealed}
	err := mapWireError("kv.Get", wire.StatusUnavailable, sealedBody(t, wire.StatusUnavailable, sealed))
	if !transport.IsBarrierSealed(err) {
		t.Fatalf("err = %T %v, want *transport.BarrierSealedError", err, err)
	}
	if !reachableButSealed(err) {
		t.Fatal("a sealed refusal is not counted as reachable")
	}
}

// Unavailable alone, or with another reason or domain, is not the sealed
// refusal: a draining node answers Unavailable too.
func TestMapWireError_UnavailableWithoutTheSealedReasonIsNotSealed(t *testing.T) {
	for name, info := range map[string]*wire.ErrorInfo{
		"no info":      nil,
		"other reason": {Domain: sealedwindow.ErrorDomain, Reason: "DRAINING"},
		"other domain": {Domain: "example.com", Reason: sealedwindow.ReasonSealed},
	} {
		err := mapWireError("kv.Get", wire.StatusUnavailable, sealedBody(t, wire.StatusUnavailable, info))
		if transport.IsBarrierSealed(err) || reachableButSealed(err) {
			t.Errorf("%s: err = %v reported as sealed", name, err)
		}
	}
	sealed := &wire.ErrorInfo{Domain: sealedwindow.ErrorDomain, Reason: sealedwindow.ReasonSealed}
	if err := mapWireError("kv.Get", wire.StatusFailedPrecondition, sealedBody(t, wire.StatusFailedPrecondition, sealed)); transport.IsBarrierSealed(err) {
		t.Errorf("a non-Unavailable status with the sealed reason reported as sealed: %v", err)
	}
}

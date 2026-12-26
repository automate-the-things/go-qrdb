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

package statemachine

import (
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

func TestReservedKeyRefusal_RefusesA0x00KeyAsInvalid(t *testing.T) {
	res, refused := ReservedKeyRefusal([]byte("ok"), []byte("\x00qrdb.lease/seq"))
	if !refused {
		t.Fatal("a 0x00 key was not refused")
	}
	msg, kind, ok := protocol.DecodeAppErrorKind(res.Data)
	if !ok || kind != protocol.AppErrorInvalid || !strings.Contains(msg, "reserved 0x00 namespace") {
		t.Fatalf("refusal = %q kind %v, want an invalid-input refusal naming the namespace", msg, kind)
	}
}

func TestReservedKeyRefusal_PassesOrdinaryAndEmptyKeys(t *testing.T) {
	if _, refused := ReservedKeyRefusal([]byte("a"), []byte{}, nil, []byte("b\x00")); refused {
		t.Fatal("an ordinary key was refused")
	}
}

func TestOpKeys_ListsEveryOpKeyInOrder(t *testing.T) {
	keys := OpKeys([]protocol.DecodedOp{{Key: []byte("a")}, {Key: []byte("b")}})
	if len(keys) != 2 || string(keys[0]) != "a" || string(keys[1]) != "b" {
		t.Fatalf("OpKeys = %q", keys)
	}
	if len(OpKeys(nil)) != 0 {
		t.Fatal("OpKeys(nil) is not empty")
	}
}

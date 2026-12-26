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

package service

import (
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

func TestCheckResultError_TxnReadRefusalIsTyped(t *testing.T) {
	err := checkResultError(sm.Result{Data: protocol.EncodeTxnReadRefusal(4<<20, 4<<20+3)})
	var tooLarge *TxnReadResultTooLargeError
	if !errors.As(err, &tooLarge) || tooLarge.Limit != 4<<20 || tooLarge.Read != 4<<20+3 {
		t.Fatalf("checkResultError = %v, want *TxnReadResultTooLargeError{Limit: %d, Read: %d}", err, 4<<20, 4<<20+3)
	}
}

func TestTxnReadResultTooLargeError_NamesBothFigures(t *testing.T) {
	msg := (&TxnReadResultTooLargeError{Limit: 100, Read: 123}).Error()
	if !strings.HasPrefix(msg, "service: ") || !strings.Contains(msg, "100") || !strings.Contains(msg, "123") {
		t.Fatalf("message %q does not name its origin, the limit and the bytes read", msg)
	}
}

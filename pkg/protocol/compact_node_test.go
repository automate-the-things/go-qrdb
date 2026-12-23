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

package protocol

import (
	"errors"
	"testing"
)

func TestMVCCCompactNodeRoundtrip(t *testing.T) {
	for _, rev := range []int64{1, 42, -3} {
		encoded, err := EncodeMVCCCompactNode(rev)
		if err != nil || encoded[0] != OpMVCCCompactNode || len(encoded) != 9 {
			t.Fatalf("EncodeMVCCCompactNode(%d) = %v, %v", rev, encoded, err)
		}
		cmd, err := DecodeCommand(encoded)
		if err != nil {
			t.Fatalf("DecodeCommand: %v", err)
		}
		got, err := DecodeMVCCCompactNode(cmd.Payload)
		if err != nil || got != rev {
			t.Fatalf("DecodeMVCCCompactNode = %d, %v; want %d", got, err, rev)
		}
	}
}

func TestDecodeMVCCCompactNode_RefusesAnyOtherLength(t *testing.T) {
	for _, payload := range [][]byte{nil, {1, 2, 3}, {1, 0, 0, 0, 0, 0, 0, 0, 0}} {
		var ice *InvalidCommandError
		if _, err := DecodeMVCCCompactNode(payload); !errors.As(err, &ice) {
			t.Fatalf("payload %v = %v", payload, err)
		}
	}
}

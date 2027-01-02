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

package indexkey

import (
	"bytes"
	"testing"
)

func TestSuccessor_NormalByte(t *testing.T) {
	got := Successor([]byte{0x00, 0x01})
	if !bytes.Equal(got, []byte{0x00, 0x02}) {
		t.Errorf("Successor: got %v, want [0x00, 0x02]", got)
	}
}

func TestSuccessor_AllFF(t *testing.T) {
	// When all bytes are 0xFF, a 0x00 byte is appended.
	got := Successor([]byte{0xFF, 0xFF})
	if !bytes.Equal(got, []byte{0xFF, 0xFF, 0x00}) {
		t.Errorf("Successor(all 0xFF): got %v, want [0xFF, 0xFF, 0x00]", got)
	}
}

func TestSuccessor_SingleByte(t *testing.T) {
	got := Successor([]byte{0x41})
	if !bytes.Equal(got, []byte{0x42}) {
		t.Errorf("Successor: got %v, want [0x42]", got)
	}
}

func TestSuccessor_CarryOver(t *testing.T) {
	// 0xFF increments carry to produce [0x02].
	got := Successor([]byte{0x01, 0xFF})
	if !bytes.Equal(got, []byte{0x02}) {
		t.Errorf("Successor(carry): got %v, want [0x02]", got)
	}
}

func TestSuccessor_DoesNotMutateInput(t *testing.T) {
	in := []byte{0x00, 0x01}
	_ = Successor(in)
	if !bytes.Equal(in, []byte{0x00, 0x01}) {
		t.Errorf("Successor mutated its input: %v", in)
	}
}

func TestSuccessor_Empty(t *testing.T) {
	if got := Successor(nil); !bytes.Equal(got, []byte{0x00}) {
		t.Errorf("Successor(nil): got %v, want [0x00]", got)
	}
}

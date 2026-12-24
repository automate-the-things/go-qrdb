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

package shardstart

import (
	"errors"
	"testing"
)

type knownPauser struct{}

var errKnownGate = errors.New("known gate")

func init() {
	Register(nil)
	Register(func(pauser any) (Gate, bool) {
		if _, ok := pauser.(knownPauser); !ok {
			return nil, false
		}
		return func() (func(), error) { return nil, errKnownGate }, true
	})
}

func TestOf_ReturnsTheRegisteredGate(t *testing.T) {
	gate := Of(knownPauser{})
	if gate == nil {
		t.Fatal("Of(knownPauser) = nil, want the registered gate")
	}
	if _, err := gate(); !errors.Is(err, errKnownGate) {
		t.Fatalf("gate() = %v, want errKnownGate", err)
	}
}

func TestOf_UnknownOrNilPauserHasNoGate(t *testing.T) {
	if Of(struct{}{}) != nil {
		t.Fatal("Of(unknown) != nil")
	}
	if Of(nil) != nil {
		t.Fatal("Of(nil) != nil")
	}
}

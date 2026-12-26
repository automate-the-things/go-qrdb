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

package main

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// TestFirstAdminPins_NoBarrierInit proves a node without barrier init records
// gives the middleware no pins at all -- a nil interface, not a nil
// *BarrierInit inside one, which the middleware would call and panic on.
func TestFirstAdminPins_NoBarrierInit(t *testing.T) {
	if pins := firstAdminPins(nil); pins != nil {
		t.Fatalf("firstAdminPins(nil) = %#v, want a nil interface", pins)
	}
}

// TestFirstAdminPins_BarrierInit proves a node's barrier init records are
// what the middleware reads the pins from.
func TestFirstAdminPins_BarrierInit(t *testing.T) {
	bi := &lifecycle.BarrierInit{}
	if pins := firstAdminPins(bi); pins != bi {
		t.Fatalf("firstAdminPins(bi) = %#v, want bi", pins)
	}
}

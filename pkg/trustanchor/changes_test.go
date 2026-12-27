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

package trustanchor

import (
	"testing"
)

func TestChanges_NotifiesEverySubscriberInOrder(t *testing.T) {
	var c Changes
	var order []int
	c.Subscribe(func() { order = append(order, 1) })
	c.Subscribe(func() { order = append(order, 2) })
	c.Subscribe(nil) // ignored.

	c.Notify()
	if len(order) != 2 || order[0] != 1 || order[1] != 2 {
		t.Fatalf("Notify order = %v, want [1 2]", order)
	}

	c.Notify()
	if len(order) != 4 {
		t.Fatalf("a second Notify ran %d times total, want 4", len(order))
	}
}

func TestChanges_NotifyWithNoSubscribersIsANoOp(t *testing.T) {
	var c Changes
	c.Notify() // must not panic.
}

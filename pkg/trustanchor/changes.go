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

import "sync/atomic"

// Changes fans one "a tenant's anchors changed" signal out to any number of
// subscribers, so the component that builds the Registry and the components
// that cache what it holds (trust pools) need not exist in a fixed order:
// wrap the registry with Observe(r, c.Notify) when building it, and have each
// cache Subscribe whenever it is built. The zero value is ready to use and
// it is safe for concurrent use.
type Changes struct {
	subs atomic.Pointer[[]func()]
}

// Subscribe registers fn to run on every Notify. A nil fn is ignored.
func (c *Changes) Subscribe(fn func()) {
	if fn == nil {
		return
	}
	for {
		old := c.subs.Load()
		var next []func()
		if old != nil {
			next = make([]func(), len(*old), len(*old)+1)
			copy(next, *old)
		}
		next = append(next, fn)
		if c.subs.CompareAndSwap(old, &next) {
			return
		}
	}
}

// Notify runs every subscriber, in subscription order.
func (c *Changes) Notify() {
	subs := c.subs.Load()
	if subs == nil {
		return
	}
	for _, fn := range *subs {
		fn()
	}
}

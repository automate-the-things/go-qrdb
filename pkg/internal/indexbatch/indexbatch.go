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

// Package indexbatch binds a Pebble-backed index to an apply batch, so the
// Pebble state machine stages an index's entries in the batch that records
// its definition and a failed commit leaves neither (go-qrdb#2633). The
// binding is registered by pkg/index/pebbleindex and is internal to the
// module: pebbleindex exports no batch-bound API.
package indexbatch

//
// The package names the batch through Batch, not the Pebble type, so a lean
// standalone embedder that compiles it gains no import of Pebble: the
// registered binder accepts only a *pebble.Batch and refuses any other value.
import (
	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// Batch is the apply batch an index is bound to. The binder pkg/index/pebbleindex
// registers accepts only a *pebble.Batch; any other Batch is not bound.
type Batch interface {
	Empty() bool
	Len() int
}

// binder returns an index reading and writing b with the definition of idx,
// and false when idx is not an index it binds or b is not a batch it binds to.
type binder func(idx index.Index, b Batch) (index.Index, bool)

var bind binder

// Register installs the binder of the Pebble-backed index implementation.
// pkg/index/pebbleindex calls it from its init.
func Register(f func(idx index.Index, b Batch) (index.Index, bool)) {
	bind = f
}

// Bind returns an index with the definition of idx whose reads see b and
// whose writes -- its entries and the clear of them -- are staged in b, so
// they commit with b or not at all. It reports false when idx is not
// Pebble-backed, b is not a Pebble batch or no binder is registered; the
// caller refuses the operation.
func Bind(idx index.Index, b Batch) (index.Index, bool) {
	if bind == nil || idx == nil || b == nil {
		return nil, false
	}
	return bind(idx, b)
}

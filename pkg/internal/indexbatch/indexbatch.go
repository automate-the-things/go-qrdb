// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package indexbatch binds a Pebble-backed index to an apply batch, so the
// Pebble state machine stages an index's entries in the batch that records
// its definition and a failed commit leaves neither (go-qrdb#2633). The
// binding is registered by pkg/index/pebbleindex and is internal to the
// module: pebbleindex exports no batch-bound API.
package indexbatch

import (
	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// binder returns an index reading and writing b with the definition of idx,
// and false when idx is not an index it binds.
type binder func(idx index.Index, b *pebble.Batch) (index.Index, bool)

var bind binder

// Register installs the binder of the Pebble-backed index implementation.
// pkg/index/pebbleindex calls it from its init.
func Register(f func(idx index.Index, b *pebble.Batch) (index.Index, bool)) {
	bind = f
}

// Bind returns an index with the definition of idx whose reads see b and
// whose writes -- its entries and the clear of them -- are staged in b, so
// they commit with b or not at all. It reports false when idx is not
// Pebble-backed or no binder is registered; the caller keeps idx.
func Bind(idx index.Index, b *pebble.Batch) (index.Index, bool) {
	if bind == nil || idx == nil || b == nil {
		return nil, false
	}
	return bind(idx, b)
}

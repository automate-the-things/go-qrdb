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

// Package boundediter marks the storage backends whose iterators read
// lazily (storage.IteratesBounded) without adding a method to their public
// API: a backend's store embeds Marker under an unexported alias, which
// gives it Marker's unexported method and no exported name.
package boundediter

// Marker, embedded in a store, marks its iterators as reading lazily:
// opening one and stepping it n times reads O(n) entries of the range.
type Marker struct{}

func (Marker) iteratesBounded() {}

// marked is implemented only by a type that embeds Marker.
type marked interface{ iteratesBounded() }

// Marked reports whether r embeds a Marker.
func Marked(r any) bool {
	_, ok := r.(marked)
	return ok
}

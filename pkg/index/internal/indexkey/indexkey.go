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

// Package indexkey holds the key-namespace constants and byte helpers shared
// by the secondary-index implementations in pkg/index and its backend
// subpackages, so each of them writes the same "idx:" namespace.
package indexkey

// Prefix is the index key namespace prefix.
const Prefix = "idx:"

// Separator separates components within an index key.
const Separator = ":"

// Successor returns a copy of b with its value incremented by one, for use
// as an exclusive upper bound in range scans. If all bytes are 0xFF, it
// returns a slice with an appended 0x00 byte so the upper bound stays valid.
func Successor(b []byte) []byte {
	result := make([]byte, len(b))
	copy(result, b)
	for i := len(result) - 1; i >= 0; i-- {
		if result[i] < 0xFF {
			result[i]++
			return result[:i+1]
		}
	}
	// All bytes are 0xFF; append a zero byte to create a valid upper bound.
	return append(result, 0x00)
}

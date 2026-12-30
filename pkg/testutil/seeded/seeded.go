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

// Package seeded makes test data that looks random and is the same on every
// run: a ChaCha8 stream keyed by the test's seed.
package seeded

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
)

// Stream is one seed's sequence of values. It is not safe for concurrent use.
type Stream struct{ src *rand.ChaCha8 }

// New returns the stream of seed.
func New(seed uint64) *Stream {
	var key [32]byte
	binary.LittleEndian.PutUint64(key[:], seed)
	return &Stream{src: rand.NewChaCha8(key)}
}

// unit returns a value in (0, 1].
func (s *Stream) unit() float64 { return float64(s.src.Uint64()>>11+1) / (1 << 53) }

// Vector returns dim normally distributed values.
func (s *Stream) Vector(dim int) []float32 {
	vec := make([]float32, dim)
	for i := range vec {
		vec[i] = float32(math.Sqrt(-2*math.Log(s.unit())) * math.Cos(2*math.Pi*s.unit()))
	}
	return vec
}

// Order returns 0 to n-1 in the stream's order.
func (s *Stream) Order(n int) []int {
	order := make([]int, n)
	for i := range order {
		j := int(s.src.Uint64() % uint64(i+1))
		order[i], order[j] = order[j], i
	}
	return order
}

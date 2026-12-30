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

package seeded

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStream_RepeatsBySeed(t *testing.T) {
	require.Equal(t, New(7).Vector(64), New(7).Vector(64))
	require.NotEqual(t, New(7).Vector(64), New(8).Vector(64))
	require.Equal(t, New(7).Order(64), New(7).Order(64))
	require.NotEqual(t, New(7).Order(64), New(8).Order(64))
}

func TestStream_VectorIsNormal(t *testing.T) {
	const n = 1 << 16
	var sum, squares float64
	for _, v := range New(1).Vector(n) {
		sum += float64(v)
		squares += float64(v) * float64(v)
	}
	require.InDelta(t, 0, sum/n, 0.02)
	require.InDelta(t, 1, squares/n, 0.03)
}

func TestStream_OrderHoldsEachNumberOnce(t *testing.T) {
	order := New(1).Order(200)
	require.False(t, slices.IsSorted(order))
	slices.Sort(order)
	for i, v := range order {
		require.Equal(t, i, v)
	}
	require.Empty(t, New(1).Order(0))
}

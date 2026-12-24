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

package runmodes

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

// countTarget is a Target that answers only Mode: RunCell names the mode
// in its errors and the counting workload touches nothing else.
type countTarget struct {
	Target
}

func (countTarget) Mode() string { return ModeStandalone }

// TestRunCellRunsExactlyOps proves the clients share exactly cfg.Ops
// operations, each (client, index) pair once, however Ops divides.
func TestRunCellRunsExactlyOps(t *testing.T) {
	for _, tc := range []struct{ ops, clients int }{
		{1, 64}, {200, 64}, {10, 3}, {6, 3}, {5, 1},
	} {
		t.Run(fmt.Sprintf("ops=%d/clients=%d", tc.ops, tc.clients), func(t *testing.T) {
			var (
				calls atomic.Int64
				mu    sync.Mutex
				pairs = map[[2]int]int{}
			)
			w := Workload{Name: "count", Op: func(_ context.Context, _ Target, _ Config, c, i int) error {
				calls.Add(1)
				mu.Lock()
				pairs[[2]int{c, i}]++
				mu.Unlock()
				return nil
			}}
			cell, err := RunCell(context.Background(), countTarget{}, w, tc.clients, Config{Ops: tc.ops})
			if err != nil {
				t.Fatalf("RunCell: %v", err)
			}
			if got := calls.Load(); got != int64(tc.ops) {
				t.Fatalf("Op called %d times, want %d", got, tc.ops)
			}
			if cell.Ops != tc.ops {
				t.Fatalf("Cell.Ops = %d, want %d", cell.Ops, tc.ops)
			}
			if len(pairs) != tc.ops {
				t.Fatalf("%d distinct (client, index) pairs, want %d", len(pairs), tc.ops)
			}
			for p, n := range pairs {
				if n != 1 {
					t.Fatalf("(client %d, index %d) ran %d times, want 1", p[0], p[1], n)
				}
			}
		})
	}
}

// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package useridgen

import (
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
)

// TestFor_SameSeedSameGenerator pins go-qrdb#2608: two callers with the same
// replica id share one generator, so their ids come from one sequence and
// never repeat.
func TestFor_SameSeedSameGenerator(t *testing.T) {
	a, err := For(7)
	if err != nil {
		t.Fatalf("For(7): %v", err)
	}
	b, err := For(7)
	if err != nil {
		t.Fatalf("For(7) again: %v", err)
	}
	if a != b {
		t.Fatalf("For(7) returned two generators (%p, %p); want one", a, b)
	}

	const perCaller = 2000
	seen := make(map[uint64]bool, 2*perCaller)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, gen := range []dao.IDGenerator{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perCaller; i++ {
				id := gen.NextID(nil)
				mu.Lock()
				if seen[id] {
					mu.Unlock()
					t.Errorf("id %d issued twice", id)
					return
				}
				seen[id] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}

// TestFor_ZeroMapsToNodeOne covers the standalone convention: replica id zero
// and replica id one name the same Snowflake node, so the same generator.
func TestFor_ZeroMapsToNodeOne(t *testing.T) {
	zero, err := For(0)
	if err != nil {
		t.Fatalf("For(0): %v", err)
	}
	one, err := For(1)
	if err != nil {
		t.Fatalf("For(1): %v", err)
	}
	if zero != one {
		t.Fatal("For(0) and For(1) returned different generators; want node 1's one")
	}
}

// TestFor_DistinctSeedsDistinctGenerators keeps replicas apart.
func TestFor_DistinctSeedsDistinctGenerators(t *testing.T) {
	a, err := For(2)
	if err != nil {
		t.Fatalf("For(2): %v", err)
	}
	b, err := For(3)
	if err != nil {
		t.Fatalf("For(3): %v", err)
	}
	if a == b {
		t.Fatal("For(2) and For(3) returned one generator")
	}
}

// TestFor_OversizedReplicaIDRefused refuses a replica id outside the
// Snowflake node range.
func TestFor_OversizedReplicaIDRefused(t *testing.T) {
	if gen, err := For(1024); err == nil {
		t.Fatalf("For(1024) = %v, want a node-range error", gen)
	}
}

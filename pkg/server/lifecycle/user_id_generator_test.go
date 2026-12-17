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

package lifecycle

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
)

// TestNodeUserIDGenerator_UsesTheComposersGenerator pins go-qrdb#2608: a
// composer that builds user stores of its own passes its generator in, and
// BuildServices' user stores draw from that one rather than a second
// generator with the same node seed, whose sequence would repeat the first
// one's ids within a millisecond.
func TestNodeUserIDGenerator_UsesTheComposersGenerator(t *testing.T) {
	shared, err := dao.NewSnowflakeGenerator(1)
	if err != nil {
		t.Fatalf("NewSnowflakeGenerator: %v", err)
	}
	got, err := nodeUserIDGenerator(Infra{ReplicaID: 1, UserIDGenerator: shared})
	if err != nil {
		t.Fatalf("nodeUserIDGenerator: %v", err)
	}
	if got != dao.IDGenerator(shared) {
		t.Fatalf("nodeUserIDGenerator = %p, want the composer's generator %p", got, shared)
	}
}

// TestNodeUserIDGenerator_BuildsOneWhenNoneIsPassed covers the composer whose
// only user stores are BuildServices': a generator seeded with the replica id
// (zero maps to node 1), and an out-of-range replica id refused.
func TestNodeUserIDGenerator_BuildsOneWhenNoneIsPassed(t *testing.T) {
	gen, err := nodeUserIDGenerator(Infra{})
	if err != nil {
		t.Fatalf("nodeUserIDGenerator(replica 0): %v", err)
	}
	if gen == nil {
		t.Fatal("nodeUserIDGenerator(replica 0) returned no generator")
	}
	if _, err := nodeUserIDGenerator(Infra{ReplicaID: 1024}); err == nil {
		t.Fatal("nodeUserIDGenerator(replica 1024) built a generator outside the Snowflake node range")
	}
}

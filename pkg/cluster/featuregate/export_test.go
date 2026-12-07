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

package featuregate

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// Test hooks for featuregate_test, whose real-store tests import packages
// that import this one.

// StartThreeNodeTestGate starts the gate of member self of the
// three-member system shard the internal tests use, over kv, with its
// activation ledger under dir. The other two members advertise every
// feature this binary supports.
func StartThreeNodeTestGate(t *testing.T, self uint64, dir string, kv ActivationKV) *Gate {
	t.Helper()
	store := newLeaseStore()
	for id := uint64(1); id <= 3; id++ {
		if id != self {
			store.advertise(t, id, fmt.Sprintf("n%d:7000", id), SupportedNames()...)
		}
	}
	g := NewThreeNodeTestGate(t, self, dir)
	if err := g.Start(context.Background(), kv, store); err != nil {
		t.Fatal(err)
	}
	return g
}

// NewThreeNodeTestGate is the gate of member self of that system shard,
// not started.
func NewThreeNodeTestGate(t *testing.T, self uint64, dir string) *Gate {
	t.Helper()
	g, err := New(Config{Self: Self{ReplicaID: self, Address: fmt.Sprintf("n%d:7000", self)},
		SystemShardID: systemShard, Members: threeNodes(), RefreshInterval: time.Hour, LedgerDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Close() })
	return g
}

// ActivateOnce runs one activation pass, as a refresh does.
func (g *Gate) ActivateOnce(ctx context.Context, kv ActivationKV) { g.activate(ctx, kv) }

// DecideActivated proposes the activated decision for f as the gate's
// member and returns the decision that stands and whether this call's
// write is it.
func (g *Gate) DecideActivated(ctx context.Context, kv ActivationKV, f feature.Feature) (DecisionRecord, bool, error) {
	return g.decideActivated(ctx, kv, f)
}

// RecordedKey is the key under which member id announces that it holds f
// prepared.
func RecordedKey(f feature.Feature, id uint64) string { return recordedKey(f, id) }

// DecisionKey is the decision record key of f.
func DecisionKey(f feature.Feature) string { return decisionKey(f) }

// AsBinaryWithout makes this binary, for the rest of the test, an N binary
// that does not implement f.
func AsBinaryWithout(t *testing.T, f feature.Feature) { withoutSupported(t, f) }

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

package featuregate

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/joinattest"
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

// NewAttestingTestGate is a gate started for release admission on that system
// shard, which asks v about every replica it admits and takes evidence no
// older than maxAge.
func NewAttestingTestGate(t *testing.T, v joinattest.Verifier, maxAge time.Duration) *Gate {
	t.Helper()
	g, _, _ := startAdmissionGate(t)
	attest, err := joinattest.New(v, maxAge)
	if err != nil {
		t.Fatal(err)
	}
	g.attest = attest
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

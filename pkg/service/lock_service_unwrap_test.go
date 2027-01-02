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

package service

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// decoratedTx is a TransactionServicer decorator, the shape of a tenant's
// quota or a database's namespace wrapper: it unwraps to the service it
// decorates.
type decoratedTx struct {
	TransactionServicer
}

func (d *decoratedTx) Unwrap() TransactionServicer { return d.TransactionServicer }

var _ TransactionUnwrapper = (*decoratedTx)(nil)

// opaqueTx is a TransactionServicer that decorates without unwrapping.
type opaqueTx struct {
	TransactionServicer
}

// TestBaseTransactionService checks the lock token gate's host and shard are
// found under any chain of decorators, and that nothing else is mistaken for
// them.
func TestBaseTransactionService(t *testing.T) {
	base := NewTransactionService(&mockHost{}, 7).(*TransactionService)
	t.Run("the service itself", func(t *testing.T) {
		got, ok := baseTransactionService(base)
		if !ok || got != base {
			t.Fatalf("baseTransactionService = %p, %v, want %p, true", got, ok, base)
		}
	})
	t.Run("under two decorators", func(t *testing.T) {
		got, ok := baseTransactionService(&decoratedTx{&decoratedTx{base}})
		if !ok || got != base {
			t.Fatalf("baseTransactionService = %p, %v, want %p, true", got, ok, base)
		}
	})
	t.Run("a decorator that does not unwrap", func(t *testing.T) {
		if got, ok := baseTransactionService(&decoratedTx{&opaqueTx{base}}); ok {
			t.Fatalf("baseTransactionService = %p, true, want false", got)
		}
	})
	t.Run("a decorator over nothing", func(t *testing.T) {
		if got, ok := baseTransactionService(&decoratedTx{}); ok {
			t.Fatalf("baseTransactionService = %p, true, want false", got)
		}
	})
	t.Run("a nil service", func(t *testing.T) {
		if got, ok := baseTransactionService((*TransactionService)(nil)); ok {
			t.Fatalf("baseTransactionService = %p, true, want false", got)
		}
		if got, ok := baseTransactionService(nil); ok {
			t.Fatalf("baseTransactionService = %p, true, want false", got)
		}
	})
}

// etcdTxnHost answers whether the cluster has activated etcd-txn.
type etcdTxnHost struct {
	*mockHost
	active bool
}

func (h etcdTxnHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.EtcdTxn || h.active
}

// TestEtcdTxnActive checks the feature is read from the host of the service
// under any chain of decorators, and is active where nothing gates it.
func TestEtcdTxnActive(t *testing.T) {
	over := func(host Host) TransactionServicer {
		return &decoratedTx{&decoratedTx{NewTransactionService(host, 7)}}
	}
	for name, tc := range map[string]struct {
		svc  TransactionServicer
		want bool
	}{
		"active":                          {over(etcdTxnHost{&mockHost{}, true}), true},
		"inactive":                        {over(etcdTxnHost{&mockHost{}, false}), false},
		"a host without features":         {over(&mockHost{}), true},
		"no transaction service to reach": {&opaqueTx{}, true},
	} {
		if got := EtcdTxnActive(tc.svc); got != tc.want {
			t.Errorf("%s: EtcdTxnActive = %v, want %v", name, got, tc.want)
		}
	}
}

// TestBaseTransactionService_DecoratedGateKeepsTokenField checks a lock
// served through a decorated transaction service reads its own shard's gate:
// while featuregate.LockCreateRevisionToken is inactive there, the record
// keeps its fencing_token field for a replica that still reads it.
func TestBaseTransactionService_DecoratedGateKeepsTokenField(t *testing.T) {
	host := &gatedHost{mockHost: &mockHost{}, enabled: map[uint64]bool{7: false}}
	tx, ok := baseTransactionService(&decoratedTx{NewTransactionService(host, 7)})
	if !ok {
		t.Fatal("baseTransactionService found no TransactionService under the decorator")
	}
	if lockTokenFieldRetired(tx.host, tx.shardID) {
		t.Fatal("inactive gate behind a decorator retired the field, want it kept")
	}
	host.enabled[7] = true
	if !lockTokenFieldRetired(tx.host, tx.shardID) {
		t.Fatal("active gate behind a decorator kept the field, want it retired")
	}
}

// TestLockTokenFieldRetired checks the lock record's fencing_token field is
// retired only once every replica of the group reads the token from the
// create revision: a host that gates nothing retires it at once, and a gated
// host retires it only when featuregate.LockCreateRevisionToken is active for
// the lock's own shard.
func TestLockTokenFieldRetired(t *testing.T) {
	t.Run("a host that gates nothing retires the field", func(t *testing.T) {
		if !lockTokenFieldRetired(&mockHost{}, 1) {
			t.Fatal("ungated host = false, want true")
		}
	})
	t.Run("an inactive gate keeps the field", func(t *testing.T) {
		host := &gatedHost{mockHost: &mockHost{}, enabled: map[uint64]bool{1: false}}
		if lockTokenFieldRetired(host, 1) {
			t.Fatal("inactive gate = true, want false")
		}
		if len(host.asked) != 1 || host.asked[0] != featuregate.LockCreateRevisionToken {
			t.Fatalf("the gate was asked %v, want [%s]", host.asked, featuregate.LockCreateRevisionToken)
		}
	})
	t.Run("an active gate retires the field for its own shard only", func(t *testing.T) {
		host := &gatedHost{mockHost: &mockHost{}, enabled: map[uint64]bool{1: true}}
		if !lockTokenFieldRetired(host, 1) {
			t.Fatal("active gate = false, want true")
		}
		if lockTokenFieldRetired(host, 2) {
			t.Fatal("a shard whose gate is not active = true, want false")
		}
		if len(host.asked) != 2 || host.asked[0] != featuregate.LockCreateRevisionToken {
			t.Fatalf("the gate was asked %v, want %s twice", host.asked, featuregate.LockCreateRevisionToken)
		}
	})
}

// A lock write is retried after a not-leader refusal or an unknown outcome,
// never after a failure proven final.
func TestLockWriteRetryable(t *testing.T) {
	cases := map[string]struct {
		err  error
		want bool
	}{
		"not leader":      {&NotLeaderError{ShardID: 1, LeaderID: 2}, true},
		"outcome unknown": {&ProposeError{Err: context.DeadlineExceeded}, true},
		"encode refused":  {&EncodeRequestError{Err: context.Canceled}, false},
		"unmarked":        {context.Canceled, false},
		"nil":             {nil, false},
	}
	for name, tc := range cases {
		if got := lockWriteRetryable(tc.err); got != tc.want {
			t.Errorf("%s: lockWriteRetryable = %v, want %v", name, got, tc.want)
		}
	}
}

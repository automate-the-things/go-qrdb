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

package volume

import (
	"context"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/lock"
)

// DefaultCatalogCallTimeout bounds each replicated KV or transaction call
// the catalog makes. Each call is one raft round trip: a linearizable read
// or a proposal. go-quicraft ends a forwarded ReadIndex or proposal whose
// request or reply is lost in transit (a leader that stops while the call
// is in flight) only by its context. The move worker calls the catalog
// under the node's run context, which has no deadline. Without this bound,
// one lost round trip would stop that node's moves until the process
// exits. It is twice the REST volume-pool request budget
// (volumePoolRequestTimeout, 5s), which covers several catalog calls. A
// caller's earlier deadline still applies.
const DefaultCatalogCallTimeout = 10 * time.Second

// WithCatalogCallTimeout overrides DefaultCatalogCallTimeout. A
// non-positive value is ignored.
func WithCatalogCallTimeout(d time.Duration) CatalogOption {
	return func(c *Catalog) {
		if d > 0 {
			c.callTimeout = d
		}
	}
}

// boundedKV gives every call to the wrapped KVServicer a deadline at most
// timeout away.
type boundedKV struct {
	inner   KVServicer
	timeout time.Duration
}

func (k boundedKV) Get(ctx context.Context, key string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, k.timeout)
	defer cancel()
	return k.inner.Get(ctx, key)
}

func (k boundedKV) Put(ctx context.Context, key string, value []byte) error {
	ctx, cancel := context.WithTimeout(ctx, k.timeout)
	defer cancel()
	return k.inner.Put(ctx, key, value)
}

func (k boundedKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, k.timeout)
	defer cancel()
	return k.inner.PutIfAbsent(ctx, key, value)
}

func (k boundedKV) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, k.timeout)
	defer cancel()
	return k.inner.CompareAndSwap(ctx, key, expected, next)
}

func (k boundedKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, k.timeout)
	defer cancel()
	return k.inner.CompareAndDelete(ctx, key, expected)
}

func (k boundedKV) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, k.timeout)
	defer cancel()
	return k.inner.Scan(ctx, prefix)
}

// boundedTx gives every transaction on the wrapped TransactionServicer a
// deadline at most timeout away.
type boundedTx struct {
	inner   TransactionServicer
	timeout time.Duration
}

func (t boundedTx) Execute(ctx context.Context, compares []lock.Compare, successOps, failureOps []lock.Op) (*lock.TransactionResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()
	return t.inner.Execute(ctx, compares, successOps, failureOps)
}

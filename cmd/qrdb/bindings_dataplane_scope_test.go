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

package main

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A database workspace hands one scoped client to every data tab, so the
// transaction, batch, watch and lock bindings are scoped exactly as the KV,
// MVCC and lease bindings are: a named database reaches the Go SDK's
// DatabaseScoped, so a connection that cannot scope to it refuses the call
// instead of reading or writing a same-named key in the default database.
func TestDataPlaneBindings_ScopeToTheSelectedDatabase(t *testing.T) {
	conn, _ := newTestConnWithMVCC(t)
	tx := NewTransactionBinding(testLogger(t), conn)
	batch := NewBatchBinding(testLogger(t), conn)
	watch := NewWatchBinding(testLogger(t), conn)
	lock := NewLockBinding(testLogger(t), conn)

	put := []WailsOp{{Type: 0, Key: "k", Value: "v"}}
	acquire := &transport.LockAcquireRequest{Key: "k", HolderID: "h", TTL: 1}

	var unsupported *transport.DatabaseScopeUnsupportedError
	calls := map[string]func() error{
		"Transaction.Execute": func() error {
			_, err := tx.Execute("orders", &transport.TransactionRequest{})
			return err
		},
		"Batch.Execute": func() error { _, err := batch.Execute("orders", put); return err },
		"Batch.ImportFile": func() error {
			_, err := batch.ImportFile("orders", "/nonexistent/data.csv", WailsImportOptions{})
			return err
		},
		"Watch.Watch": func() error {
			_, err := watch.Watch("orders", "k", transport.WatchOptions{})
			return err
		},
		"Watch.WatchPrefix": func() error {
			_, err := watch.WatchPrefix("orders", "", transport.WatchOptions{})
			return err
		},
		"Lock.Acquire": func() error { _, err := lock.Acquire("orders", acquire); return err },
		"Lock.TryLock": func() error { _, err := lock.TryLock("orders", acquire); return err },
		"Lock.Release": func() error {
			return lock.Release("orders", &transport.LockReleaseRequest{Key: "k", FencingToken: 1})
		},
		"Lock.Extend": func() error {
			_, err := lock.Extend("orders", &transport.LockExtendRequest{Key: "k", FencingToken: 1})
			return err
		},
		"Lock.Status": func() error { _, err := lock.Status("orders", "k"); return err },
		"Lock.List":   func() error { _, err := lock.List("orders", ""); return err },
	}
	for name, call := range calls {
		if err := call(); !errors.As(err, &unsupported) {
			t.Errorf("%s(orders): want *transport.DatabaseScopeUnsupportedError, got %T: %v", name, err, err)
		}
	}
}

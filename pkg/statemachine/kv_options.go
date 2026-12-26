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

package statemachine

import (
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
)

// KVOption configures a KVStateMachine at construction time using the
// functional options pattern.
type KVOption func(*KVStateMachine)

// WithKVWatchManager attaches a WatchManager that receives key-change
// notifications for every successful write or delete.
func WithKVWatchManager(wm WatchManager) KVOption {
	return func(k *KVStateMachine) {
		k.watchManager = wm
	}
}

// WithKVLogger sets the structured logger for the state machine.
func WithKVLogger(logger *slog.Logger) KVOption {
	return func(k *KVStateMachine) {
		k.logger = logger
	}
}

// WithKVIndexManager attaches an IndexManager that handles secondary
// index create, drop, query, scan, and list operations.
func WithKVIndexManager(im IndexManager) KVOption {
	return func(k *KVStateMachine) {
		k.indexManager = im
	}
}

// WithKVLessor makes lr the lessor the state machine keeps its leases in.
// The composition root passes the lessor its leader-side expiry sweeper
// (lease.Lessor.RunExpiry) watches, so an expired lease is revoked and its
// keys deleted. Without it the state machine has a lessor of its own.
//
// A Lessor serves exactly one replica: the state machine restores it from its
// own lease table, which would erase a second replica's leases. A nil lr is
// ignored.
func WithKVLessor(lr *lease.Lessor) KVOption {
	return func(k *KVStateMachine) {
		if lr != nil {
			k.lessor = lr
		}
	}
}

// WithKVTimeSeriesStore attaches a TimeSeriesStore that handles
// time-series write, delete, retention, and query operations. When not
// set, time-series operations return ServiceNotConfiguredError.
func WithKVTimeSeriesStore(ts TimeSeriesStore) KVOption {
	return func(k *KVStateMachine) {
		k.tsStore = ts
	}
}

// WithKVMVCCStore attaches an MVCCStore that handles MVCC put, delete,
// range, compact, and transaction operations. When not set, MVCC
// operations return ServiceNotConfiguredError.
func WithKVMVCCStore(ms MVCCStore) KVOption {
	return func(k *KVStateMachine) {
		k.mvccStore = ms
	}
}

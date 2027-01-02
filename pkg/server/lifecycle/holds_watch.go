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

package lifecycle

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/internal/holds"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
)

// followHolds is what holds.NewService returns beside the service.
type followHolds = func(ctx context.Context, w holds.WatchPrefixer, onRecovered func(func()) (stop func())) (done <-chan struct{}, err error)

// newHolds returns the node's hold service: over the node's system store, with
// the audit trail and the failure posture of the node, and with the registry
// the embedder gave or an empty one. Its listeners end when n stops.
func newHolds(n *Node, infra Infra) (*holds.Service, followHolds, error) {
	registry := infra.HoldRegistry
	if registry == nil {
		registry = holds.NewRegistry()
	}
	records, err := holds.NewStore(newKVStoreAdapter(n.KV, n.Index))
	if err != nil {
		return nil, nil, err
	}
	return holds.NewService(n.work.context(), registry, records, n.KV, infra.AuditLogger, infra.AuditFailurePolicy)
}

// startHoldsWatch makes the node's hold service follow the hold records as
// they are applied here (holds.NewService), until ctx is canceled or n stops.
// Both followers are n's own work from before either opens its watch, so Stop
// ends them, also while they start, and waits for them before it closes the
// storage they read. A node without a hold service or a watch service starts
// nothing, and neither does one that has stopped.
func startHoldsWatch(ctx context.Context, n *Node) error {
	if n == nil || n.followHolds == nil || n.Watch == nil {
		return nil
	}
	started := make(chan error, 1)
	follow := func(work context.Context) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		defer context.AfterFunc(work, cancel)()
		done, err := n.followHolds(ctx, n.Watch, store.OnSnapshotRecovered)
		started <- err
		<-done
	}
	if !n.work.start(follow) {
		return nil
	}
	return <-started
}

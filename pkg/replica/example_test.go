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

package replica_test

import (
	"context"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/replica"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// startReplica is the call docs/async-replica/README.md shows: NewShipper
// takes the context first and returns an error the caller handles before Run,
// and clients use the shipper's own Replica view, the one Promote makes
// writable. It is compiled with the tests, so the guide's call keeps matching
// the API.
func startReplica(ctx context.Context, hub *watch.Hub, history watch.HistoryReplayer, replicaStore kvstore.KVStore, runErr chan<- error) (*replica.Replica, error) {
	sh, err := replica.NewShipper(ctx, replica.Config{
		Source:       replica.HubSource{Hub: hub, History: history, Prefix: "/db/"},
		Store:        replicaStore,
		SourcePrefix: "/db/",
		TargetPrefix: "/db/",
		MaxLag:       5 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	go func() { runErr <- sh.Run(ctx) }()
	return sh.Replica(), nil
}

// ExampleNewShipper starts a shipper as the guide shows.
func ExampleNewShipper() {
	_ = startReplica
}

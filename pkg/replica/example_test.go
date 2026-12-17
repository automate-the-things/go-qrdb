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
